// SPDX-License-Identifier: MIT OR Apache-2.0
//! One served stream: messages read in order, authorized against the open
//! topic, retained until the whole request is read, then one bounded reply.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;

use crate::net::frame::MAX_SYNC_DATA_OPS_PER_MESSAGE as MAX_DATA_OPS;
use crate::node::Ahead;
use crate::sync::{SyncData, SyncMessage};
use crate::{PeerId, Storage};

use crate::net::iroh::budget::{ByteBudget, Charge, OwnedClass, Pool};
use crate::net::iroh::exchange::stream_fits;
use crate::net::iroh::{
    IROKLE_SYNC_ALPN, SharedNet, StreamLimits, invalid_data, may_open_topic, message_topic_id,
    peer_from_endpoint,
};

/// The per-topic failure to report for `message`, or None when a failure must end the stream.
fn failure_scope(message: &SyncMessage) -> Option<crate::sync::SyncFailure> {
    let (topic_id, code) = match message {
        SyncMessage::Open(open) => (open.topic_id, crate::sync::SyncFailureCode::Open),
        SyncMessage::Fingerprint(fingerprint) => (
            fingerprint.topic_id,
            crate::sync::SyncFailureCode::Fingerprint,
        ),
        SyncMessage::Summary(summary) => (summary.topic_id, crate::sync::SyncFailureCode::Summary),
        SyncMessage::Request(request) => (request.topic_id, crate::sync::SyncFailureCode::Request),
        SyncMessage::Data(data) => (data.topic_id, crate::sync::SyncFailureCode::Data),
        SyncMessage::Ack(_)
        | SyncMessage::Failure(_)
        | SyncMessage::Page(_)
        | SyncMessage::Receipt(_) => return None,
    };
    Some(crate::sync::SyncFailure { topic_id, code })
}

/// The data in `messages` that a session of `peer` would receive. It ends where the session
/// could fail the whole stream, so nothing behind such a message is taken.
pub(super) fn receivable_data(peer: PeerId, messages: &[SyncMessage]) -> Vec<&SyncData> {
    let mut opened = None;
    let mut received = Vec::new();
    for message in messages {
        match message {
            SyncMessage::Open(open)
                if open.protocol.as_bytes() == IROKLE_SYNC_ALPN && open.peer_id == peer =>
            {
                opened = Some(open.topic_id);
            }
            SyncMessage::Open(_) | SyncMessage::Page(_) | SyncMessage::Receipt(_) => break,
            message if message_topic_id(message) != opened => break,
            SyncMessage::Data(data) if data.ops.len() > MAX_DATA_OPS => break,
            SyncMessage::Data(data) => received.push(data),
            _ => {}
        }
    }
    received
}

pub(super) struct SyncSession {
    authenticated_peer_id: PeerId,
    remote_peer_id: Option<PeerId>,
    open_topic_id: Option<crate::TopicId>,
    open_allowed: bool,
    /// The open topic whose summary is still owed. The answer to its fingerprint replaces it.
    opened: Option<crate::TopicId>,
    acks: Vec<crate::sync::SyncAck>,
    /// What the peer proved by equal fingerprints, stored in one commit at the end.
    evidence: Vec<crate::storage::PeerAck>,
    controls: Vec<SyncMessage>,
    /// One ack per topic that received data, covering every message of it.
    replies: BTreeMap<crate::TopicId, crate::sync::SyncAck>,
    /// Newest staging receipt per topic that has no ack in this stream.
    receipts: BTreeMap<crate::TopicId, crate::sync::SyncReceipt>,
    /// Requests to serve once the whole stream is read, latest per topic.
    pub(super) requests: BTreeMap<crate::TopicId, crate::sync::SyncRequest>,
    summaries: BTreeMap<crate::TopicId, crate::sync::SyncSummary>,
    /// Bytes every message kept above may hold, never decreased.
    retained: usize,
    pub(super) charge: Option<Charge>,
    /// What was admitted of the stream before its first message was handled.
    pub(super) ahead: Ahead,
}

impl SyncSession {
    pub(super) fn new(peer: iroh::EndpointId) -> Self {
        Self {
            authenticated_peer_id: peer_from_endpoint(peer),
            remote_peer_id: None,
            open_topic_id: None,
            open_allowed: false,
            opened: None,
            acks: Vec::new(),
            evidence: Vec::new(),
            controls: Vec::new(),
            replies: BTreeMap::new(),
            receipts: BTreeMap::new(),
            requests: BTreeMap::new(),
            summaries: BTreeMap::new(),
            retained: 0,
            charge: None,
            ahead: Ahead::default(),
        }
    }

    fn retain(&mut self, message: &SyncMessage) -> io::Result<()> {
        let held = crate::net::decoded_message_bound(message)?;
        self.retained = self.retained.saturating_add(held);
        Ok(())
    }

    /// Charge what the session retains. Growth never waits, since the stream
    /// already holds session bytes; a full pool fails the stream instead.
    pub(super) fn hold(&mut self, budget: &Arc<ByteBudget>) -> io::Result<()> {
        let held = self.charge.as_ref().map_or(0, Charge::bytes);
        if self.retained <= held {
            return Ok(());
        }
        let added = budget.try_take(Pool::Session, self.retained - held, OwnedClass::Session)?;
        match &mut self.charge {
            Some(charge) => charge.merge(added),
            None => self.charge = Some(added),
        }
        Ok(())
    }

    /// Bytes the pages of every request may hold, at most their credits.
    pub(super) fn pages_bound(&self, limits: StreamLimits) -> usize {
        self.requests.values().fold(0, |bytes: usize, request| {
            let budget = crate::sync::PageBudget::from_credit(request.credit);
            let page = ByteBudget::page_bound(budget.bytes.min(limits.bytes), budget.ops);
            bytes.saturating_add(page)
        })
    }

    pub(super) fn handle<S: Storage>(
        &mut self,
        net: &SharedNet<S>,
        message: SyncMessage,
    ) -> io::Result<()> {
        if let SyncMessage::Open(open) = &message {
            self.answer_open(net)?;
            if open.protocol.as_bytes() != IROKLE_SYNC_ALPN {
                return Err(invalid_data("unsupported sync protocol"));
            }
            if open.peer_id != self.authenticated_peer_id {
                return Err(invalid_data(
                    "sync open peer_id does not match iroh endpoint id",
                ));
            }
            self.remote_peer_id = Some(open.peer_id);
            self.open_topic_id = Some(open.topic_id);
            self.open_allowed = false;
            let allowed = match net.node.storage().topic_state(&open.topic_id) {
                Ok(state) => state.is_none_or(|state| may_open_topic(&state, open.peer_id)),
                Err(error) => {
                    tracing::warn!(topic_id = %open.topic_id, %error, "failed to authorize sync topic");
                    false
                }
            };
            // Deny silently, like the non-member path in handle_message, rather
            // than replying with a failure code.
            self.open_allowed = allowed;
            self.opened = allowed.then_some(open.topic_id);
            return Ok(());
        } else {
            if self.remote_peer_id.is_none() {
                return Err(invalid_data(
                    "sync message requires a preceding SyncOpen with peer_id",
                ));
            }
            if let Some(topic_id) = message_topic_id(&message)
                && self.open_topic_id != Some(topic_id)
            {
                return Err(invalid_data(
                    "sync message topic does not match SyncOpen topic",
                ));
            }
        }

        if !self.open_allowed {
            let failure = SyncMessage::Failure(crate::sync::SyncFailure {
                topic_id: message_topic_id(&message)
                    .ok_or_else(|| invalid_data("sync message requires a topic"))?,
                code: crate::sync::SyncFailureCode::Open,
            });
            self.retain(&failure)?;
            self.controls.push(failure);
            return Ok(());
        }
        if matches!(
            message,
            SyncMessage::Ack(_) | SyncMessage::Request(_) | SyncMessage::Summary(_)
        ) {
            self.retain(&message)?;
        }

        match message {
            SyncMessage::Data(data) if data.ops.len() > MAX_DATA_OPS => {
                Err(invalid_data("sync data has too many operations"))
            }
            SyncMessage::Ack(ack) => {
                self.acks.push(ack);
                Ok(())
            }
            SyncMessage::Request(request) => {
                self.requests.insert(request.topic_id, request);
                Ok(())
            }
            SyncMessage::Page(_) | SyncMessage::Receipt(_) => Err(invalid_data(
                "sync page and receipt are response-only messages",
            )),
            message => {
                // A data-plane failure fails only its topic, explicitly, so the
                // other topics batched into the stream keep their replies.
                // Framing and authentication failures above stay fatal.
                let failure = failure_scope(&message);
                let replies = match message {
                    SyncMessage::Summary(summary) => {
                        let replies = net.summary_reply(self.authenticated_peer_id, &summary).map(
                            |(replies, evidence)| {
                                self.evidence.extend(evidence);
                                replies
                            },
                        );
                        self.summaries.insert(summary.topic_id, summary);
                        replies
                    }
                    SyncMessage::Fingerprint(fingerprint) => net
                        .compare_fingerprint(self.authenticated_peer_id, &fingerprint)
                        .map(|(replies, evidence)| {
                            self.evidence.extend(evidence);
                            // A topic not held here has no fingerprint, so its open is answered.
                            if !replies.is_empty() {
                                self.opened = None;
                            }
                            // An equal fingerprint says all that an ack would.
                            if matches!(replies[..], [SyncMessage::Fingerprint(_)]) {
                                self.replies.remove(&fingerprint.topic_id);
                            }
                            replies
                        }),
                    message => net.handle_message(message, self.remote_peer_id, &self.ahead),
                };
                self.keep_replies(net, replies, failure)
            }
        }
    }

    /// Answers the open topic with its summary, unless a fingerprint was answered instead. It comes
    /// after the messages of the topic, so it speaks for what they changed.
    fn answer_open<S: Storage>(&mut self, net: &SharedNet<S>) -> io::Result<()> {
        let Some(topic_id) = self.opened.take() else {
            return Ok(());
        };
        let failure = crate::sync::SyncFailure {
            topic_id,
            code: crate::sync::SyncFailureCode::Open,
        };
        let replies = net.open_reply(self.authenticated_peer_id, topic_id);
        self.keep_replies(net, replies, Some(failure))
    }

    /// Queues the replies to one message, or the failure of its topic.
    fn keep_replies<S: Storage>(
        &mut self,
        net: &SharedNet<S>,
        replies: io::Result<Vec<SyncMessage>>,
        failure: Option<crate::sync::SyncFailure>,
    ) -> io::Result<()> {
        match replies {
            Ok(responses) => responses
                .into_iter()
                .try_for_each(|response| self.keep_reply(net, response)),
            Err(error) => {
                let failure = failure.ok_or(error)?;
                tracing::warn!(topic_id = %failure.topic_id, "failing one sync topic");
                let failure = SyncMessage::Failure(failure);
                self.retain(&failure)?;
                self.controls.push(failure);
                Ok(())
            }
        }
    }

    /// Queue one reply, folding acks and receipts of a topic into the newest.
    fn keep_reply<S: Storage>(&mut self, net: &SharedNet<S>, reply: SyncMessage) -> io::Result<()> {
        self.retain(&reply)?;
        let mut ack = match reply {
            SyncMessage::Ack(ack) => ack,
            SyncMessage::Receipt(receipt) => {
                self.receipts.insert(receipt.topic_id, receipt);
                return Ok(());
            }
            reply => {
                self.controls.push(reply);
                return Ok(());
            }
        };
        // Promotion supersedes the staging this stream reported before.
        self.receipts.remove(&ack.topic_id);
        if let Some(earlier) = self.replies.remove(&ack.topic_id)
            && earlier.genesis == ack.genesis
            && earlier.peer_id == ack.peer_id
        {
            ack.accepted.extend(earlier.accepted);
            ack.sign(net.node.signer()).map_err(invalid_data)?;
        }
        self.replies.insert(ack.topic_id, ack);
        Ok(())
    }

    /// Apply ACKs independently, then share the remaining stream budget among requests.
    /// Each page result keeps all missing ids and positions; its size is reserved before
    /// data fills the rest of the share. Return the replies and the pages' retained-byte bound.
    pub(super) fn finish<S: Storage>(
        &mut self,
        net: &SharedNet<S>,
        granted: usize,
    ) -> io::Result<(Vec<SyncMessage>, usize)> {
        self.finish_slice(net, granted, net.limits, false)
    }

    pub(super) fn finish_slice<S: Storage>(
        &mut self,
        net: &SharedNet<S>,
        granted: usize,
        limits: StreamLimits,
        served: bool,
    ) -> io::Result<(Vec<SyncMessage>, usize)> {
        self.answer_open(net)?;
        let failures = self.apply_acks(net)?;
        let mut responses = std::mem::take(&mut self.controls);
        responses.extend(failures);
        responses.extend(
            std::mem::take(&mut self.replies)
                .into_values()
                .map(SyncMessage::Ack),
        );
        responses.extend(
            std::mem::take(&mut self.receipts)
                .into_values()
                .map(SyncMessage::Receipt),
        );
        let requests = std::mem::take(&mut self.requests);
        let Some(peer_id) = self.remote_peer_id else {
            return Ok((responses, 0));
        };
        let empty_page = crate::sync::SyncPage {
            topic_id: crate::TopicId::default(),
            more: false,
            missing: BTreeSet::new(),
            positions: BTreeSet::new(),
            continued: false,
        };
        let empty_len =
            postcard::experimental::serialized_size(&empty_page).map_err(invalid_data)?;
        let page_len = crate::net::framed_message_len(&SyncMessage::Page(empty_page))?;
        let mut bytes = requests.len() * page_len;
        for response in &responses {
            bytes += crate::net::framed_message_len(response)?;
        }
        let mut messages = responses.len() + requests.len();
        if bytes > limits.bytes || messages > limits.messages {
            return Err(invalid_data("sync reply controls exceed the stream budget"));
        }
        // Data is sized in framed wire bytes against what the controls and one
        // page result per request left. A request whose next op does not fit
        // its share is served again from what every other request left over.
        let mut left = requests.len();
        let mut held = 0_usize;
        let mut queue = requests.into_iter().collect::<Vec<_>>();
        let mut deferred = Vec::new();
        for pass in [false, true] {
            if pass {
                left = deferred.len();
                queue = std::mem::take(&mut deferred);
            }
            let mut pending = std::mem::take(&mut queue).into_iter();
            while let Some((topic_id, request)) = pending.next() {
                let share_bytes = (limits.bytes - bytes) / left;
                let share_messages = (limits.messages - messages) / left;
                left -= 1;
                let mut budget = crate::sync::PageBudget::from_credit(request.credit);
                budget.bytes = budget.bytes.min(share_bytes);
                budget.ops = budget.ops.min(share_messages.saturating_mul(MAX_DATA_OPS));
                // What is left of the output grant bounds decoded pages too.
                let grant_left = granted.saturating_sub(held);
                budget.ops = budget.ops.min(grant_left / (2 * size_of::<crate::Op>()));
                let ops_bytes = ByteBudget::page_bound(0, budget.ops);
                budget.bytes = budget.bytes.min(
                    grant_left.saturating_sub(ops_bytes) / crate::net::iroh::budget::DECODED_FACTOR,
                );
                let plan = |planner: &crate::sync::SyncEngine<S>| {
                    let mut page = match self.summaries.get(&topic_id) {
                        Some(summary) => planner.response_with(peer_id, &request, budget, summary),
                        None => planner.response_page(peer_id, &request, budget),
                    }?;
                    let result = crate::sync::SyncPage {
                        topic_id,
                        more: page.more,
                        missing: std::mem::take(&mut page.missing),
                        positions: std::mem::take(&mut page.positions),
                        continued: page.continued,
                    };
                    // The Page variant and frame prefix are fixed; only its body grows.
                    let extra = postcard::experimental::serialized_size(&result)? - empty_len;
                    if extra > share_bytes {
                        planner.release_plan(peer_id, topic_id);
                        // Protocol 5 names the failed stage, so the remote cannot identify capacity.
                        return Err(crate::Error::SyncCapacity(
                            "complete page control exceeds its stream share; reduce the topic batch".into(),
                        ));
                    }
                    Ok((page, result, extra))
                };
                let planned = if served {
                    net.goals
                        .with_plan((peer_id, topic_id), net.node.sync_engine(), plan)
                } else {
                    plan(net.node.sync_engine())
                };
                let (page, mut result, extra) = match planned {
                    Ok(page) => page,
                    Err(error) => {
                        tracing::warn!(%topic_id, %error, "failing one sync request");
                        let failure = SyncMessage::Failure(crate::sync::SyncFailure {
                            topic_id,
                            code: crate::sync::SyncFailureCode::Request,
                        });
                        let size = crate::net::framed_message_len(&failure)?;
                        held = held.saturating_add(ByteBudget::page_bound(size, 0));
                        responses.push(failure);
                        continue;
                    }
                };
                #[cfg(test)]
                net.node.storage().sync_boundary(
                    topic_id,
                    if result.continued {
                        "continuation"
                    } else if page.ops.is_empty() {
                        "positions"
                    } else {
                        "plan"
                    },
                );
                if served
                    && result.continued
                    && result.positions.is_empty()
                    && result.missing.is_empty()
                {
                    self.requests.insert(topic_id, request);
                    self.requests.extend(pending);
                    self.requests.extend(deferred);
                    return Ok((responses, held));
                }
                if served {
                    result.continued = false;
                }
                let data = crate::net::sync_data_page(
                    topic_id,
                    page.ops,
                    share_messages,
                    share_bytes - extra,
                )?;
                result.more |= data.cut;
                if !pass
                    && data.messages.is_empty()
                    && result.more
                    && result.missing.is_empty()
                    && result.positions.is_empty()
                    && !result.continued
                {
                    deferred.push((topic_id, request));
                    continue;
                }
                bytes += data.bytes;
                messages += data.messages.len();
                let ops = data.messages.iter().fold(0, |ops, message| match message {
                    SyncMessage::Data(data) => ops + data.ops.len(),
                    _ => ops,
                });
                held = held.saturating_add(ByteBudget::page_bound(data.bytes, ops));
                responses.extend(data.messages);
                bytes += extra;
                held = held.saturating_add(ByteBudget::page_bound(page_len + extra, 0));
                responses.push(SyncMessage::Page(result));
            }
        }
        stream_fits(&responses, limits)?;
        Ok((responses, held))
    }

    /// Stores what equal fingerprints proved. A topic whose proof is refused fails, and its
    /// equal answer is taken back.
    fn store_evidence<S: Storage>(&mut self, net: &SharedNet<S>) -> io::Result<()> {
        let evidence = std::mem::take(&mut self.evidence);
        let topics = evidence.iter().map(|proof| proof.topic_id);
        let topics = topics.collect::<Vec<_>>();
        for (topic_id, stored) in topics.into_iter().zip(net.node.store_evidence(evidence)) {
            let Err(error) = stored else {
                net.reconsider_target(self.authenticated_peer_id, topic_id);
                continue;
            };
            tracing::warn!(%topic_id, %error, "failing one sync topic");
            let failure = SyncMessage::Failure(crate::sync::SyncFailure {
                topic_id,
                code: crate::sync::SyncFailureCode::Fingerprint,
            });
            self.retain(&failure)?;
            self.controls.retain(|reply| {
                !matches!(reply, SyncMessage::Fingerprint(sent) if sent.topic_id == topic_id)
            });
            self.controls.push(failure);
        }
        Ok(())
    }

    /// One rejected ack, a stale clock after a reset or one bound to another
    /// peer, must not discard the others. Each rejection names its own topic.
    fn apply_acks<S: Storage>(&mut self, net: &SharedNet<S>) -> io::Result<Vec<SyncMessage>> {
        self.store_evidence(net)?;
        let acks = std::mem::take(&mut self.acks);
        if acks.is_empty() {
            return Ok(Vec::new());
        }
        let peer_id = self
            .remote_peer_id
            .ok_or_else(|| invalid_data("sync ack requires a preceding SyncOpen with peer_id"))?;
        let mut responses = Vec::new();
        let mut bound = Vec::new();
        for ack in acks {
            if ack.peer_id == peer_id {
                bound.push(ack);
                continue;
            }
            let topic_id = ack.topic_id;
            tracing::warn!(%topic_id, "dropping sync ack bound to another peer");
            responses.push(SyncMessage::Failure(crate::sync::SyncFailure {
                topic_id,
                code: crate::sync::SyncFailureCode::Ack,
            }));
        }
        #[cfg(test)]
        for ack in &bound {
            net.node.storage().sync_boundary(ack.topic_id, "ack");
        }
        for (ack, result) in bound.iter().zip(net.node.apply_sync_acks(&bound)) {
            match result {
                Ok(()) => {
                    net.receipt_log().clear(&(peer_id, ack.topic_id));
                    net.reconsider_target(peer_id, ack.topic_id);
                }
                Err(error) => {
                    let topic_id = ack.topic_id;
                    tracing::warn!(%topic_id, %error, "skipping rejected sync ack");
                    responses.push(SyncMessage::Failure(crate::sync::SyncFailure {
                        topic_id,
                        code: crate::sync::SyncFailureCode::Ack,
                    }));
                }
            }
        }
        Ok(responses)
    }
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;

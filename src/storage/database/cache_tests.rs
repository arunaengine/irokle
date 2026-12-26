// SPDX-License-Identifier: MIT OR Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::storage::TopicState;
use crate::storage::database::cache::*;
use crate::{ActorClock, OpId, PeerId, ReplicationPolicy, TopicId};

fn topic(index: u32) -> TopicId {
    TopicId::hash(index.to_le_bytes())
}

/// Rows of `topic_id` told apart by `epoch`, with `members` members.
fn rows(topic_id: TopicId, epoch: u64, members: u32) -> Arc<TopicRows> {
    let members = 0..members;
    Arc::new(TopicRows {
        state: TopicState {
            topic_id,
            event_type_id: "test.note".into(),
            genesis: OpId::hash(b"genesis"),
            heads: BTreeSet::new(),
            members: members
                .map(|index| PeerId::hash(index.to_le_bytes()))
                .collect(),
            replication_policy: ReplicationPolicy::all(),
            membership_controls: BTreeMap::new(),
            replication_policy_control: None,
        },
        clock: ActorClock::new(),
        tips: BTreeMap::new(),
        fingerprint: [0; 32],
        epoch,
        generation: 0,
        seen: BTreeMap::new(),
    })
}

/// A commit that writes the rows of `topic_id`, with its heads if `heads`.
fn touching(topic_id: TopicId, heads: bool) -> Touched {
    Touched {
        rows: [(topic_id, heads)].into(),
        ..Touched::default()
    }
}

fn leaving(rows: &Arc<TopicRows>) -> Kept {
    Kept {
        rows: [(rows.state.topic_id, Arc::clone(rows))].into(),
        pool: None,
    }
}

fn held(cache: &TopicCache, topic_id: &TopicId, stamp: u64) -> Option<u64> {
    match cache.rows(topic_id, stamp) {
        Found::Rows(rows) => Some(rows.epoch),
        Found::Large | Found::Missing => None,
    }
}

fn cache() -> Arc<TopicCache> {
    Arc::new(TopicCache::new("records"))
}

/// Rows read before or while a commit runs are neither kept nor given to an older snapshot.
#[test]
fn commit_voids_readers() {
    let (cache, topic) = (cache(), topic(1));
    let early = cache.mark();
    let marks = cache.begin(touching(topic, true));
    let during = cache.mark();
    cache.keep_rows(&topic, early, &rows(topic, 1, 1));
    cache.keep_rows(&topic, during, &rows(topic, 1, 1));
    assert_eq!(held(&cache, &topic, cache.mark()), None);
    marks.applied(leaving(&rows(topic, 2, 1)));
    for stamp in [early, during] {
        cache.keep_rows(&topic, stamp, &rows(topic, 1, 1));
        assert_eq!(held(&cache, &topic, stamp), None, "an older snapshot");
    }
    assert_eq!(held(&cache, &topic, cache.mark()), Some(2));
}

/// Of two commits that overlap neither knows what the other left, so nothing is held after them.
#[test]
fn overlapping_commits_forget() {
    let (cache, topic) = (cache(), topic(1));
    let first = cache.begin(touching(topic, false));
    let second = cache.begin(touching(topic, false));
    second.applied(leaving(&rows(topic, 2, 1)));
    first.applied(leaving(&rows(topic, 1, 1)));
    let stamp = cache.mark();
    assert_eq!(held(&cache, &topic, stamp), None);
    cache.keep_rows(&topic, stamp, &rows(topic, 3, 1));
    assert_eq!(held(&cache, &topic, stamp), Some(3));
}

/// A refused commit leaves the rows to the next reader. One without an outcome keeps them out
/// until a later commit has written the heads that it read.
#[test]
fn unknown_outcome_blocks() {
    let (cache, topic) = (cache(), topic(1));
    let refill = |epoch| {
        let stamp = cache.mark();
        cache.keep_rows(&topic, stamp, &rows(topic, epoch, 1));
        held(&cache, &topic, stamp)
    };
    cache.begin(touching(topic, true)).refused();
    assert_eq!(refill(1), Some(1));

    // This one began before the drop, so its heads may be the ones the dropped change read.
    let before = cache.begin(touching(topic, true));
    drop(cache.begin(touching(topic, true)));
    before.applied(leaving(&rows(topic, 2, 1)));
    assert_eq!(refill(2), None);
    cache.begin(touching(topic, false)).applied(Kept::default());
    assert_eq!(refill(3), None, "a commit without the heads");
    let after = cache.begin(touching(topic, true));
    after.applied(leaving(&rows(topic, 4, 1)));
    assert_eq!(refill(4), Some(4));
}

/// A dropped change may have been committed. A snapshot from before that cannot bring back the rows
/// of its other topics once a commit of one topic has ended it.
#[test]
fn ended_drop_restamps() {
    let (cache, shared, other) = (cache(), topic(1), topic(2));
    let mut touched = touching(shared, true);
    touched.rows.insert(other, true);
    let dropped = cache.begin(touched);
    let early = cache.mark();
    drop(dropped);
    let later = cache.begin(touching(shared, true));
    later.applied(leaving(&rows(shared, 2, 1)));
    cache.keep_rows(&other, early, &rows(other, 1, 1));
    let stamp = cache.mark();
    assert_eq!(held(&cache, &other, stamp), None, "an older snapshot");
    cache.keep_rows(&other, stamp, &rows(other, 2, 1));
    assert_eq!(held(&cache, &other, stamp), Some(2));
}

/// A dropped change is over once a later snapshot shows its op, another one in its place or a
/// newer epoch. A snapshot from before the drop, or an old branch that was longer, proves nothing.
#[test]
fn dropped_change_proven() {
    let actor = crate::ActorId::hash(b"actor");
    let at = |epoch, tip| {
        let mut rows = TopicRows::clone(&rows(topic(1), epoch, 1));
        rows.tips = [(actor, (tip, OpId::hash(b"tip")))].into();
        Arc::new(rows)
    };
    for (epoch, tip, proven) in [
        (5, 7, false),
        (5, 8, true),
        (5, 9, true),
        (4, 9, false),
        (6, 1, true),
    ] {
        let (cache, topic) = (cache(), topic(1));
        let early = cache.mark();
        let mut touched = touching(topic, true);
        touched.ends = [(topic, (5, actor, 8))].into();
        drop(cache.begin(touched));
        cache.recover(&topic, early, &at(epoch, tip));
        let refill = || {
            let stamp = cache.mark();
            cache.keep_rows(&topic, stamp, &at(epoch, tip));
            held(&cache, &topic, stamp)
        };
        assert_eq!(refill(), None, "an older snapshot decided");
        let stamp = cache.mark();
        cache.recover(&topic, stamp, &at(epoch, tip));
        cache.keep_rows(&topic, stamp, &at(epoch, tip));
        assert_eq!(
            held(&cache, &topic, cache.mark()),
            None,
            "kept rows of an old snapshot"
        );
        assert_eq!(refill().is_some(), proven, "epoch {epoch}, tip {tip}");
    }
}

/// The oldest topics make room, and a snapshot from before their removal cannot bring back rows
/// that a commit has changed since.
#[test]
fn removed_topics_guarded() {
    let cache = cache();
    let old = topic(0);
    let early = cache.mark();
    let marks = cache.begin(touching(old, true));
    marks.applied(leaving(&rows(old, 1, 1)));
    let stamp = cache.mark();
    for index in 1..=MAX_TOPICS as u32 {
        cache.keep_rows(&topic(index), stamp, &rows(topic(index), 1, 1));
    }
    assert!(cache.lock().topics.len() <= MAX_TOPICS);
    assert_eq!(held(&cache, &old, stamp), None, "the oldest topic stayed");
    cache.keep_rows(&old, early, &rows(old, 0, 1));
    assert_eq!(held(&cache, &old, cache.mark()), None);
    cache.keep_rows(&old, stamp, &rows(old, 1, 1));
    assert_eq!(held(&cache, &old, stamp), Some(1));
}

/// Bytes stay within their limit, and a topic above its own limit is not held at all.
#[test]
fn bytes_stay_bounded() {
    let cache = cache();
    let stamp = cache.mark();
    let wide = rows(topic(0), 1, 8_000);
    for index in 0..200 {
        cache.keep_rows(&topic(index), stamp, &wide);
        assert!(cache.bytes() <= MAX_BYTES);
    }
    assert!(cache.bytes() > MAX_BYTES / 2);
    let large = topic(1000);
    cache.keep_rows(&large, stamp, &rows(large, 1, 20_000));
    for _ in 0..LARGE_READS {
        assert!(matches!(cache.rows(&large, stamp), Found::Large));
    }
    assert!(matches!(cache.rows(&large, stamp), Found::Missing));
    cache.clear();
    assert_eq!(cache.bytes(), 0);
    assert_eq!(held(&cache, &topic(199), cache.mark()), None);
}

/// Without a bound on dropped changes the cache would grow, so past it nothing is held.
#[test]
fn dropped_changes_bounded() {
    let cache = cache();
    for index in 0..=MAX_DROPPED as u32 {
        drop(cache.begin(touching(topic(index), true)));
    }
    let (stamp, other) = (cache.mark(), topic(u32::MAX));
    cache.keep_rows(&other, stamp, &rows(other, 1, 1));
    cache.keep_pool(stamp, 0);
    assert_eq!(held(&cache, &other, stamp), None);
    assert_eq!(cache.pool(stamp), None);
}

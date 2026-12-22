// SPDX-License-Identifier: MIT OR Apache-2.0
//! Lets callers that wait for the disk at the same time share one commit.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

use crate::{Error, Result};

/// Members and bytes one commit takes at most; a larger member commits alone.
const GROUP_MEMBERS: usize = 64;
const GROUP_BYTES: u64 = 8 * 1024 * 1024;

/// Callers in the order they came. The first one commits for those that wait behind it, then
/// the next one leads. Nobody waits for more callers to come, and nothing runs on its own.
pub(super) struct CommitGroup<T> {
    state: Mutex<GroupState<T>>,
    ended: Condvar,
}

struct GroupState<T> {
    next: u64,
    running: bool,
    waiting: VecDeque<Member<T>>,
    /// Answers for members whose leader has finished, by ticket.
    answers: BTreeMap<u64, Result<()>>,
}

struct Member<T> {
    ticket: u64,
    bytes: u64,
    writes: T,
}

impl<T> Default for CommitGroup<T> {
    fn default() -> Self {
        Self {
            state: Mutex::new(GroupState {
                next: 0,
                running: false,
                waiting: VecDeque::new(),
                answers: BTreeMap::new(),
            }),
            ended: Condvar::new(),
        }
    }
}

impl<T> CommitGroup<T> {
    /// Returns once `writes` of `bytes` payload are committed or refused, by the caller ahead
    /// or by `commit`, which answers each of the writes it is given in their order.
    pub(super) fn run(
        &self,
        writes: T,
        bytes: u64,
        commit: impl FnOnce(&[T]) -> Vec<Result<()>>,
    ) -> Result<()> {
        let mut state = self.lock();
        let ticket = state.next;
        state.next += 1;
        state.waiting.push_back(Member {
            ticket,
            bytes,
            writes,
        });
        loop {
            if let Some(answer) = state.answers.remove(&ticket) {
                return answer;
            }
            let first = state.waiting.front().map(|member| member.ticket);
            if !state.running && first == Some(ticket) {
                break;
            }
            state = (self.ended.wait(state)).unwrap_or_else(PoisonError::into_inner);
        }
        state.running = true;
        let (tickets, writes): (Vec<_>, Vec<_>) = state.take_members().into_iter().unzip();
        drop(state);
        let mut lead = Lead {
            group: self,
            tickets,
            answers: Vec::new(),
        };
        let mut answers = commit(&writes).into_iter();
        let own = answers.next().unwrap_or_else(|| Err(unfinished()));
        lead.answers = answers.collect();
        drop(lead);
        own
    }

    /// Callers that wait for another one's commit now.
    #[cfg(test)]
    pub(super) fn waiting(&self) -> usize {
        self.lock().waiting.len()
    }

    fn lock(&self) -> MutexGuard<'_, GroupState<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T> GroupState<T> {
    /// Removes the members of the next commit from the front, at least one.
    fn take_members(&mut self) -> Vec<(u64, T)> {
        let mut bytes = 0_u64;
        let fitting = self
            .waiting
            .iter()
            .take(GROUP_MEMBERS)
            .take_while(|member| {
                bytes = bytes.saturating_add(member.bytes);
                bytes <= GROUP_BYTES
            });
        let count = fitting.count().max(1);
        let members = self.waiting.drain(..count);
        members
            .map(|member| (member.ticket, member.writes))
            .collect()
    }
}

/// Hands out the answers and the lead also when the commit panics, so nobody waits forever.
struct Lead<'a, T> {
    group: &'a CommitGroup<T>,
    /// The members of the commit, the leader first.
    tickets: Vec<u64>,
    /// Answers of the members behind the leader, which returns its own.
    answers: Vec<Result<()>>,
}

impl<T> Drop for Lead<'_, T> {
    fn drop(&mut self) {
        let mut answers = std::mem::take(&mut self.answers).into_iter();
        let mut state = self.group.lock();
        state.running = false;
        for ticket in self.tickets.iter().skip(1) {
            let answer = answers.next().unwrap_or_else(|| Err(unfinished()));
            state.answers.insert(*ticket, answer);
        }
        drop(state);
        self.group.ended.notify_all();
    }
}

fn unfinished() -> Error {
    Error::Storage("the commit this write had joined did not finish".into())
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, mpsc};
    use std::time::{Duration, Instant};

    use super::{CommitGroup, GROUP_BYTES, GROUP_MEMBERS};
    use crate::{Error, Result};

    /// Holds the lead while `callers` queue up in order, then returns what each later commit
    /// was given and what each caller was answered.
    fn queued(
        callers: Vec<u64>,
        commit: impl Fn(&[usize]) -> Vec<Result<()>> + Send + Sync,
    ) -> (Vec<Vec<usize>>, Vec<std::thread::Result<Result<()>>>) {
        let group = CommitGroup::default();
        let commits = Mutex::new(Vec::new());
        let (entered_tx, entered) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let answers = std::thread::scope(|scope| {
            let (group, commits, commit) = (&group, &commits, &commit);
            scope.spawn(move || {
                let first = group.run(usize::MAX, 0, |_| {
                    entered_tx.send(()).unwrap();
                    released.recv().unwrap();
                    vec![Ok(())]
                });
                first.unwrap();
            });
            entered.recv().unwrap();
            let mut waiting = Vec::new();
            for (index, bytes) in callers.into_iter().enumerate() {
                waiting.push(scope.spawn(move || {
                    group.run(index, bytes, |members| {
                        commits.lock().unwrap().push(members.to_vec());
                        commit(members)
                    })
                }));
                let deadline = Instant::now() + Duration::from_secs(60);
                while group.waiting() <= index {
                    assert!(Instant::now() < deadline, "caller {index} never waited");
                    std::thread::yield_now();
                }
            }
            release.send(()).unwrap();
            waiting.into_iter().map(|caller| caller.join()).collect()
        });
        assert!(group.lock().answers.is_empty(), "an answer was left behind");
        assert!(!group.lock().running);
        (commits.into_inner().unwrap(), answers)
    }

    fn all_stored(members: &[usize]) -> Vec<Result<()>> {
        members.iter().map(|_| Ok(())).collect()
    }

    /// Everyone who waited joins the next commit, in the order they came, up to its limits.
    #[test]
    fn groups_keep_order() {
        let (commits, answers) = queued(vec![1; GROUP_MEMBERS + 3], all_stored);
        assert_eq!(
            commits,
            [
                (0..GROUP_MEMBERS).collect::<Vec<_>>(),
                (GROUP_MEMBERS..GROUP_MEMBERS + 3).collect()
            ]
        );
        assert!(answers.into_iter().all(|answer| answer.unwrap().is_ok()));

        let half = GROUP_BYTES / 2;
        let (commits, _) = queued(vec![half, half, 1, GROUP_BYTES + 1, 1], all_stored);
        assert_eq!(commits, [vec![0, 1], vec![2], vec![3], vec![4]]);
    }

    /// Each caller gets the answer of its own writes.
    #[test]
    fn answers_reach_owners() {
        let (_, answers) = queued(vec![1; 4], |members| {
            let odd = |member: &usize| match member % 2 {
                0 => Ok(()),
                _ => Err(Error::Decode(member.to_string())),
            };
            members.iter().map(odd).collect()
        });
        for (index, answer) in answers.into_iter().enumerate() {
            match answer.unwrap() {
                Ok(()) => assert_eq!(index % 2, 0),
                Err(Error::Decode(member)) => assert_eq!(member, index.to_string()),
                Err(error) => panic!("{error}"),
            }
        }
    }

    /// A leader that panics fails the members it took, and the next caller leads as usual.
    #[test]
    fn panic_frees_waiters() {
        let count = GROUP_MEMBERS + 1;
        let (commits, answers) = queued(vec![1; count], |members| {
            assert!(!members.contains(&0), "the first leader fails");
            all_stored(members)
        });
        assert_eq!(commits.len(), 2);
        let mut answers = answers.into_iter();
        assert!(answers.next().unwrap().is_err(), "the panic was swallowed");
        for answer in answers.by_ref().take(GROUP_MEMBERS - 1) {
            assert!(matches!(answer.unwrap(), Err(Error::Storage(_))));
        }
        assert!(answers.next().unwrap().unwrap().is_ok());
    }

    /// A caller that finds nobody commits at once and alone.
    #[test]
    fn lone_caller_leads() {
        let group = CommitGroup::default();
        for round in 0..3 {
            let answer = group.run(round, GROUP_BYTES * 2, |members| {
                assert_eq!(members, [round]);
                vec![Ok(())]
            });
            answer.unwrap();
        }
    }
}

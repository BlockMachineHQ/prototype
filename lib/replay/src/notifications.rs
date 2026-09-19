//! Native pool senders outlive individual slots. A successful native execution
//! AND verification join fences that attempt's sends; the collector then drains
//! the queue before returning the attempt's capture. BankComplete/Freeze are
//! not fences.
//!
//! Captures are keyed by slot: at most one attempt per slot may be active at a
//! time, so slot correlation is exact even while several attempts on distinct
//! slots interleave on the shared native senders. A message whose slot has no
//! active capture (unknown, or fenced on an already-settled attempt) is stray
//! and refuses every later fence and the clean close. Collectors keep draining
//! on capture refusal and native unwind. The driver drops native replay/pool
//! ownership before these collectors so bounded native sends cannot strand
//! scheduler teardown. No scheduler sender escapes the driver.

use std::collections::HashMap;

use super::{DriverError, StatusDrain, VoteDrain};
use crossbeam_channel::{Receiver, Sender, bounded};
use solana_ledger::blockstore_processor::{TransactionStatusMessage, TransactionStatusSender};
use solana_runtime::vote_sender_types::{ReplayVoteMessage, ReplayVoteSender};

enum Command<D> {
    Begin(u64, D, Sender<Result<(), ()>>),
    Fence(u64, Sender<Result<D, ()>>),
    Close(Sender<Result<(), ()>>),
}

struct Collector<D> {
    control: Option<Sender<Command<D>>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl<D: Send + 'static> Collector<D> {
    fn new<M: Send + 'static>(
        name: &str,
        messages: Receiver<M>,
        slot_of: impl Fn(&M) -> u64 + Send + 'static,
        push: impl Fn(&mut D, M) + Send + 'static,
    ) -> Result<Self, DriverError> {
        let (control, commands) = bounded(1);
        let thread = std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                let mut active: HashMap<u64, D> = HashMap::new();
                let mut stray = false;
                // Route one queued message to its slot's capture, or mark stray.
                // Every drain point (Begin/Fence/Close) and the live receive arm
                // share this demux so interleaved attempts never cross.
                let route = |active: &mut HashMap<u64, D>, stray: &mut bool, message: M| {
                    let slot = slot_of(&message);
                    match active.get_mut(&slot) {
                        Some(drain) => push(drain, message),
                        None => *stray = true,
                    }
                };
                let demux = |active: &mut HashMap<u64, D>, stray: &mut bool| {
                    while let Ok(message) = messages.try_recv() {
                        route(active, stray, message);
                    }
                };
                loop {
                    crossbeam_channel::select! {
                        recv(messages) -> message => match message {
                            Ok(message) => route(&mut active, &mut stray, message),
                            Err(_) => break,
                        },
                        recv(commands) -> command => match command {
                            Ok(Command::Begin(slot, drain, reply)) => {
                                // Demux everything queued before registering the new
                                // attempt: its producers start only after Begin
                                // returns, so any queued message for this slot (or
                                // an unknown one) is a protocol violation.
                                demux(&mut active, &mut stray);
                                if stray || active.contains_key(&slot) {
                                    let _ = reply.send(Err(()));
                                } else {
                                    active.insert(slot, drain);
                                    let _ = reply.send(Ok(()));
                                }
                            }
                            Ok(Command::Fence(slot, reply)) => {
                                // The coordinator has joined this attempt's native
                                // producers. All of its preceding sends are now
                                // either consumed or queued; messages belonging to
                                // other active attempts stay in their captures.
                                demux(&mut active, &mut stray);
                                let capture = active.remove(&slot);
                                let _ = reply.send(if stray {
                                    Err(())
                                } else {
                                    capture.ok_or(())
                                });
                            }
                            Ok(Command::Close(reply)) => {
                                // Native pool teardown has joined all producers.
                                // Even a late idle message must prevent persistence.
                                demux(&mut active, &mut stray);
                                let _ = reply.send(
                                    if stray || !active.is_empty() { Err(()) } else { Ok(()) },
                                );
                                break;
                            }
                            Err(_) => break,
                        },
                    }
                }
            })
            .map_err(|_| DriverError::Notifications)?;
        Ok(Self {
            control: Some(control),
            thread: Some(thread),
        })
    }

    fn begin(&self, slot: u64, drain: D) -> Result<(), DriverError> {
        let (reply, done) = bounded(1);
        self.control
            .as_ref()
            .ok_or(DriverError::Notifications)?
            .send(Command::Begin(slot, drain, reply))
            .map_err(|_| DriverError::Notifications)?;
        done.recv()
            .map_err(|_| DriverError::Notifications)?
            .map_err(|_| DriverError::Notifications)
    }

    fn fence(&self, slot: u64) -> Result<D, DriverError> {
        let (reply, done) = bounded(1);
        self.control
            .as_ref()
            .ok_or(DriverError::Notifications)?
            .send(Command::Fence(slot, reply))
            .map_err(|_| DriverError::Notifications)?;
        done.recv()
            .map_err(|_| DriverError::Notifications)?
            .map_err(|_| DriverError::Notifications)
    }

    fn close(&mut self) -> Result<(), DriverError> {
        let (reply, done) = bounded(1);
        let result = self
            .control
            .as_ref()
            .ok_or(DriverError::Notifications)
            .and_then(|control| {
                control
                    .send(Command::Close(reply))
                    .map_err(|_| DriverError::Notifications)
            })
            .and_then(|()| done.recv().map_err(|_| DriverError::Notifications))
            .and_then(|result| result.map_err(|_| DriverError::Notifications));
        let joined = self.join();
        result.and(joined)
    }
}

impl<D> Collector<D> {
    fn join(&mut self) -> Result<(), DriverError> {
        self.control.take();
        self.thread
            .take()
            .map(|thread| thread.join())
            .transpose()
            .map(|_| ())
            .map_err(|_| DriverError::Notifications)
    }
}

impl<D> Drop for Collector<D> {
    fn drop(&mut self) {
        if self.join().is_err() {
            tracing::error!("native notification collector panicked during cleanup");
        }
    }
}

pub(super) struct Notifications {
    votes: Option<ReplayVoteSender>,
    statuses: Option<TransactionStatusSender>,
    vote_collector: Collector<VoteDrain>,
    status_collector: Collector<StatusDrain>,
}

impl Notifications {
    pub(super) fn new(channel: usize, cap: usize) -> Result<Self, DriverError> {
        let (votes, vote_receiver) = bounded::<ReplayVoteMessage>(channel);
        let (statuses, status_receiver) = bounded::<TransactionStatusMessage>(channel);
        let vote_collector = Collector::new(
            "bmReplayVoteCapture",
            vote_receiver,
            |message: &ReplayVoteMessage| match message {
                ReplayVoteMessage::Executed { replay_slot, .. }
                | ReplayVoteMessage::Verified { replay_slot, .. }
                | ReplayVoteMessage::InvalidBank { replay_slot, .. }
                | ReplayVoteMessage::BankComplete { replay_slot, .. } => *replay_slot,
                // No slot evidence; VoteDrain refuses this variant, and an
                // unroutable message must fail closed globally.
                ReplayVoteMessage::VerifiedExecuted(_) => u64::MAX,
            },
            move |drain: &mut VoteDrain, message| drain.push(message, cap),
        )?;
        let status_collector = Collector::new(
            "bmReplayStatusCapture",
            status_receiver,
            |message: &TransactionStatusMessage| match message {
                TransactionStatusMessage::Batch((batch, _)) => batch.slot,
                TransactionStatusMessage::Freeze(bank) => bank.slot(),
            },
            move |drain: &mut StatusDrain, message| drain.push(message),
        )?;
        Ok(Self {
            votes: Some(votes),
            statuses: Some(TransactionStatusSender {
                sender: statuses,
                dependency_tracker: None,
            }),
            vote_collector,
            status_collector,
        })
    }

    pub(super) fn votes(&self) -> &ReplayVoteSender {
        self.votes.as_ref().unwrap()
    }
    pub(super) fn statuses(&self) -> &TransactionStatusSender {
        self.statuses.as_ref().unwrap()
    }

    pub(super) fn begin(&self, slot: u64) -> Result<(), DriverError> {
        self.vote_collector.begin(slot, VoteDrain::default())?;
        self.status_collector
            .begin(slot, StatusDrain::new(slot))
            .inspect_err(|_| {
                // Keep both collectors' views of the attempt aligned: a failed
                // status Begin must not leave an unfenced vote capture behind.
                let _ = self.vote_collector.fence(slot);
            })
    }

    /// Only call after the attempt's Replay execution returned (execution and
    /// verification joined) or the attempt was invalidated before executing.
    pub(super) fn fence(&self, slot: u64) -> Result<(VoteDrain, StatusDrain), DriverError> {
        let votes = self.vote_collector.fence(slot);
        let statuses = self.status_collector.fence(slot);
        Ok((votes?, statuses?))
    }

    /// Replay's consuming handoff must release the pool before this call.
    pub(super) fn shutdown(mut self) -> Result<(), DriverError> {
        let votes = self.vote_collector.close();
        let statuses = self.status_collector.close();
        self.votes.take();
        self.statuses.take();
        votes.and(statuses)
    }
}

impl Drop for Notifications {
    fn drop(&mut self) {
        self.votes.take();
        self.statuses.take();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistent_senders_fence_all_joined_producers_and_reset_each_attempt() {
        let (sender, receiver) = bounded(1);
        let mut collector = Collector::new(
            "nativeFenceTest",
            receiver,
            |value: &u64| value / 16,
            |values: &mut Vec<u64>, value| values.push(value),
        )
        .unwrap();
        for attempt in 0..16 {
            collector.begin(attempt, Vec::new()).unwrap();
            std::thread::scope(|scope| {
                for producer in 0..2 {
                    let sender = &sender;
                    scope.spawn(move || {
                        for index in 0..8 {
                            sender.send(attempt * 16 + producer * 8 + index).unwrap();
                        }
                    });
                }
            });
            // Sender intentionally remains live; disconnection is not a fence.
            let mut values = collector.fence(attempt).unwrap();
            values.sort_unstable();
            assert_eq!(
                values,
                (attempt * 16..(attempt + 1) * 16).collect::<Vec<_>>()
            );
        }
        collector.close().unwrap();
    }

    #[test]
    fn interleaved_attempts_capture_their_own_slots_only() {
        let (sender, receiver) = bounded(16);
        let mut collector = Collector::new(
            "nativeInterleavedTest",
            receiver,
            |value: &u64| value / 10,
            |values: &mut Vec<u64>, value| values.push(value),
        )
        .unwrap();
        collector.begin(1, Vec::new()).unwrap();
        collector.begin(2, Vec::new()).unwrap();
        for value in [11u64, 21, 12, 22, 13, 23] {
            sender.send(value).unwrap();
        }
        let mut first = collector.fence(1).unwrap();
        first.sort_unstable();
        assert_eq!(first, vec![11, 12, 13]);
        let mut second = collector.fence(2).unwrap();
        second.sort_unstable();
        assert_eq!(second, vec![21, 22, 23]);
        collector.close().unwrap();
    }

    #[test]
    fn late_idle_messages_refuse_next_attempt_and_clean_close() {
        for restart in [false, true] {
            let (sender, receiver) = bounded(1);
            let mut collector = Collector::new(
                "nativeLateTest",
                receiver,
                |_: &()| 0,
                |count: &mut usize, _: ()| *count += 1,
            )
            .unwrap();
            collector.begin(0, 0).unwrap();
            assert_eq!(collector.fence(0).unwrap(), 0);
            sender.send(()).unwrap();
            if restart {
                assert!(collector.begin(0, 0).is_err());
            }
            assert!(collector.close().is_err());
        }
    }

    #[test]
    fn unfenced_capture_cannot_close_cleanly() {
        let (_sender, receiver) = bounded::<()>(1);
        let mut collector = Collector::new(
            "nativeUnfencedTest",
            receiver,
            |_: &()| 0,
            |_: &mut (), _: ()| {},
        )
        .unwrap();
        collector.begin(0, ()).unwrap();
        collector.close().unwrap_err();
    }
}

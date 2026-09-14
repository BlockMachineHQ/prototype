//! Native pool senders outlive individual slots. A successful native execution
//! AND verification join fences all sends; the collector then drains the queue
//! before returning that attempt's capture. BankComplete/Freeze are not fences.
//!
//! Collectors keep draining on capture refusal and native unwind. The driver
//! drops native replay/pool ownership before these collectors so bounded native
//! sends cannot strand scheduler teardown. No scheduler sender escapes the driver.

use super::{NativeDriverError, StatusDrain, VoteDrain};
use crossbeam_channel::{Receiver, Sender, bounded};
use solana_ledger::blockstore_processor::{TransactionStatusMessage, TransactionStatusSender};
use solana_runtime::vote_sender_types::{ReplayVoteMessage, ReplayVoteSender};

enum Command<D> {
    Begin(D, Sender<Result<(), ()>>),
    Fence(Sender<Result<D, ()>>),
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
        push: impl Fn(&mut D, M) + Send + 'static,
    ) -> Result<Self, NativeDriverError> {
        let (control, commands) = bounded(1);
        let thread = std::thread::Builder::new().name(name.into()).spawn(move || {
            let mut active = None;
            let mut stray = false;
            loop {
                crossbeam_channel::select! {
                    recv(messages) -> message => match message {
                        Ok(message) => match &mut active {
                            Some(drain) => push(drain, message),
                            None => stray = true,
                        },
                        Err(_) => break,
                    },
                    recv(commands) -> command => match command {
                        Ok(Command::Begin(drain, reply)) => {
                            // No producer may be active at Begin. Reject queued
                            // late messages even if select picked control first.
                            for _ in messages.try_iter() { stray = true; }
                            if stray || active.is_some() {
                                stray = true;
                                let _ = reply.send(Err(()));
                            } else {
                                active = Some(drain);
                                let _ = reply.send(Ok(()));
                            }
                        }
                        Ok(Command::Fence(reply)) => {
                            // The coordinator has joined native producers. All
                            // preceding sends are now either consumed or queued.
                            let capture = active.take().map(|mut drain| {
                                for message in messages.try_iter() { push(&mut drain, message); }
                                drain
                            });
                            let _ = reply.send(capture.filter(|_| !stray).ok_or(()));
                        }
                        Ok(Command::Close(reply)) => {
                            // Native pool teardown has joined all producers.
                            // Even a late idle message must prevent persistence.
                            for _ in messages.try_iter() { stray = true; }
                            let _ = reply.send(if stray || active.is_some() { Err(()) } else { Ok(()) });
                            break;
                        }
                        Err(_) => break,
                    },
                }
            }
        }).map_err(|_| NativeDriverError::Notifications)?;
        Ok(Self {
            control: Some(control),
            thread: Some(thread),
        })
    }

    fn begin(&self, drain: D) -> Result<(), NativeDriverError> {
        let (reply, done) = bounded(1);
        self.control
            .as_ref()
            .ok_or(NativeDriverError::Notifications)?
            .send(Command::Begin(drain, reply))
            .map_err(|_| NativeDriverError::Notifications)?;
        done.recv()
            .map_err(|_| NativeDriverError::Notifications)?
            .map_err(|_| NativeDriverError::Notifications)
    }

    fn fence(&self) -> Result<D, NativeDriverError> {
        let (reply, done) = bounded(1);
        self.control
            .as_ref()
            .ok_or(NativeDriverError::Notifications)?
            .send(Command::Fence(reply))
            .map_err(|_| NativeDriverError::Notifications)?;
        done.recv()
            .map_err(|_| NativeDriverError::Notifications)?
            .map_err(|_| NativeDriverError::Notifications)
    }

    fn close(&mut self) -> Result<(), NativeDriverError> {
        let (reply, done) = bounded(1);
        let result = self
            .control
            .as_ref()
            .ok_or(NativeDriverError::Notifications)
            .and_then(|control| {
                control
                    .send(Command::Close(reply))
                    .map_err(|_| NativeDriverError::Notifications)
            })
            .and_then(|()| done.recv().map_err(|_| NativeDriverError::Notifications))
            .and_then(|result| result.map_err(|_| NativeDriverError::Notifications));
        let joined = self.join();
        result.and(joined)
    }
}

impl<D> Collector<D> {
    fn join(&mut self) -> Result<(), NativeDriverError> {
        self.control.take();
        self.thread
            .take()
            .map(|thread| thread.join())
            .transpose()
            .map(|_| ())
            .map_err(|_| NativeDriverError::Notifications)
    }
}

impl<D> Drop for Collector<D> {
    fn drop(&mut self) {
        if self.join().is_err() {
            tracing::error!("native notification collector panicked during cleanup");
        }
    }
}

pub(super) struct NativeNotifications {
    votes: Option<ReplayVoteSender>,
    statuses: Option<TransactionStatusSender>,
    vote_collector: Collector<VoteDrain>,
    status_collector: Collector<(u64, StatusDrain)>,
}

impl NativeNotifications {
    pub(super) fn new(channel: usize, cap: usize) -> Result<Self, NativeDriverError> {
        let (votes, vote_receiver) = bounded::<ReplayVoteMessage>(channel);
        let (statuses, status_receiver) = bounded::<TransactionStatusMessage>(channel);
        let vote_collector = Collector::new(
            "bmNativeVoteCapture",
            vote_receiver,
            move |drain: &mut VoteDrain, message| drain.push(message, cap),
        )?;
        let status_collector = Collector::new(
            "bmNativeStatusCapture",
            status_receiver,
            move |(slot, drain): &mut (u64, StatusDrain), message| drain.push(message, *slot, cap),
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

    pub(super) fn begin(&self, slot: u64) -> Result<(), NativeDriverError> {
        self.vote_collector.begin(VoteDrain::default())?;
        self.status_collector.begin((slot, StatusDrain::default()))
    }

    /// Only call after NativeReplay returned (execution and verification joined).
    pub(super) fn fence(&self) -> Result<(VoteDrain, StatusDrain), NativeDriverError> {
        let votes = self.vote_collector.fence();
        let statuses = self.status_collector.fence();
        Ok((votes?, statuses?.1))
    }

    /// NativeReplay's consuming handoff must release the pool before this call.
    pub(super) fn shutdown(mut self) -> Result<(), NativeDriverError> {
        let votes = self.vote_collector.close();
        let statuses = self.status_collector.close();
        self.votes.take();
        self.statuses.take();
        votes.and(statuses)
    }
}

impl Drop for NativeNotifications {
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
            |values: &mut Vec<u64>, value| values.push(value),
        )
        .unwrap();
        for attempt in 0..16 {
            collector.begin(Vec::new()).unwrap();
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
            let mut values = collector.fence().unwrap();
            values.sort_unstable();
            assert_eq!(
                values,
                (attempt * 16..(attempt + 1) * 16).collect::<Vec<_>>()
            );
        }
        collector.close().unwrap();
    }

    #[test]
    fn late_idle_messages_refuse_next_attempt_and_clean_close() {
        for restart in [false, true] {
            let (sender, receiver) = bounded(1);
            let mut collector =
                Collector::new("nativeLateTest", receiver, |count: &mut usize, _: ()| {
                    *count += 1
                })
                .unwrap();
            collector.begin(0).unwrap();
            assert_eq!(collector.fence().unwrap(), 0);
            sender.send(()).unwrap();
            if restart {
                assert!(collector.begin(0).is_err());
            }
            assert!(collector.close().is_err());
        }
    }

    #[test]
    fn unfenced_capture_cannot_close_cleanly() {
        let (_sender, receiver) = bounded::<()>(1);
        let mut collector =
            Collector::new("nativeUnfencedTest", receiver, |_: &mut (), _: ()| {}).unwrap();
        collector.begin(()).unwrap();
        assert!(collector.close().is_err());
    }
}

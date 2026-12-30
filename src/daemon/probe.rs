//! VRAM readings, taken only while something uses them. The probe thread
//! sleeps for as long as nothing does, and what holds the driver open is let
//! go soon after.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use super::admission::VramReading;

const EVERY: Duration = Duration::from_secs(2);
/// How long an unused source keeps its resources, so back-to-back jobs do
/// not start it afresh each time.
const LINGER: Duration = Duration::from_secs(30);
/// How long a pass waits for the first reading before it plans without one.
const FIRST_READING_WAIT: Duration = Duration::from_secs(2);

/// Where readings come from.
pub trait Source: Send + 'static {
    fn read(&mut self) -> Option<VramReading>;
    /// Whether [`Self::release`] has anything to let go of.
    fn holds(&self) -> bool;
    fn release(&mut self);
}

/// What the readings are for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Use {
    /// Nothing: none are taken, and none already taken counts any more.
    #[default]
    Nothing,
    /// Passes that run anyway take the latest.
    Passes,
    /// Nothing else calls for a pass, so each reading does.
    EachReading,
}

#[derive(Default)]
struct State {
    used_for: Use,
    /// Counts the changes between used and unused: a reading that was being
    /// taken across one is dropped.
    period: u64,
    /// When this period began, until its first reading was attempted.
    awaited_since: Option<Instant>,
    reading: Option<VramReading>,
}

#[derive(Default)]
pub struct Probe {
    state: Mutex<State>,
    changed: Condvar,
    landed: Notify,
}

impl Probe {
    pub fn spawn(source: impl Source) -> Arc<Self> {
        let probe = Arc::new(Self::default());
        let shared = Arc::clone(&probe);
        std::thread::Builder::new()
            .name("mlqd-vram-probe".into())
            .spawn(move || shared.run(source, LINGER))
            .expect("spawning the VRAM probe thread");
        probe
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Say what readings are used for from now on. Going from nothing to
    /// something takes one at once.
    pub fn use_for(&self, used_for: Use) {
        let mut state = self.lock();
        let was = std::mem::replace(&mut state.used_for, used_for);
        if (was == Use::Nothing) == (used_for == Use::Nothing) {
            return;
        }
        state.period += 1;
        state.reading = None;
        state.awaited_since = (used_for != Use::Nothing).then(Instant::now);
        drop(state);
        self.changed.notify_one();
    }

    /// The latest reading of this period.
    pub fn reading(&self) -> Option<VramReading> {
        self.lock().reading.clone()
    }

    /// The first reading of this period is about to land: better to plan
    /// with it than without.
    pub fn awaits_first(&self) -> bool {
        self.lock().awaited_since.is_some_and(|since| since.elapsed() < FIRST_READING_WAIT)
    }

    /// Wait until a pass is worth running for a reading: the first of a
    /// period (or the failure to take it), or any under [`Use::EachReading`].
    pub async fn landed(&self) {
        self.landed.notified().await;
    }

    fn run(&self, mut source: impl Source, linger: Duration) {
        let mut state = self.lock();
        loop {
            let unused = |state: &mut State| state.used_for == Use::Nothing;
            if unused(&mut state) && source.holds() {
                state = self
                    .changed
                    .wait_timeout_while(state, linger, unused)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
                if unused(&mut state) {
                    drop(state);
                    source.release();
                    state = self.lock();
                }
            }
            state = self.changed.wait_while(state, unused).unwrap_or_else(PoisonError::into_inner);
            let period = state.period;
            drop(state);
            let reading = source.read();
            state = self.lock();
            if state.period != period {
                continue;
            }
            let first = state.awaited_since.take().is_some();
            // A failure keeps the last reading until it is too old.
            let landed = reading.is_some();
            state.reading = reading.or(state.reading.take());
            if first || (landed && state.used_for == Use::EachReading) {
                self.landed.notify_one();
            }
            state = self
                .changed
                .wait_timeout_while(state, EVERY, |state| state.period == period)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::*;

    /// Hands out what the test sends it, and tells it of every call.
    struct Fake {
        calls: mpsc::Sender<&'static str>,
        readings: mpsc::Receiver<Option<u64>>,
        holds: bool,
    }

    impl Source for Fake {
        fn read(&mut self) -> Option<VramReading> {
            self.holds = true;
            self.calls.send("read").unwrap();
            let free = self.readings.recv().ok()??;
            Some(VramReading { at: Some(Instant::now()), free, ..VramReading::default() })
        }

        fn holds(&self) -> bool {
            self.holds
        }

        fn release(&mut self) {
            self.holds = false;
            self.calls.send("release").unwrap();
        }
    }

    fn probe(linger: Duration) -> (Arc<Probe>, mpsc::Receiver<&'static str>, mpsc::Sender<Option<u64>>) {
        let (calls, called) = mpsc::channel();
        let (readings, feed) = mpsc::channel();
        let probe = Arc::new(Probe::default());
        let shared = Arc::clone(&probe);
        std::thread::spawn(move || shared.run(Fake { calls, readings: feed, holds: false }, linger));
        (probe, called, readings)
    }

    async fn lands(probe: &Probe) -> bool {
        tokio::time::timeout(Duration::from_secs(1), probe.landed()).await.is_ok()
    }

    const SOON: Duration = Duration::from_millis(300);
    const LONG: Duration = Duration::from_secs(10);

    #[tokio::test]
    async fn nothing_is_read_or_held_while_no_one_uses_it() {
        let (probe, calls, readings) = probe(Duration::from_millis(50));
        assert!(calls.recv_timeout(SOON).is_err(), "not before the first use");
        probe.use_for(Use::Passes);
        assert!(probe.awaits_first());
        assert_eq!(calls.recv_timeout(LONG), Ok("read"));
        readings.send(Some(1)).unwrap();
        assert!(lands(&probe).await);
        assert!(!probe.awaits_first());
        assert_eq!(probe.reading().unwrap().free, 1);

        probe.use_for(Use::Nothing);
        assert!(probe.reading().is_none(), "of a period that is over");
        assert_eq!(calls.recv_timeout(LONG), Ok("release"));
        assert!(calls.recv_timeout(EVERY + SOON).is_err(), "asleep");
    }

    #[tokio::test]
    async fn a_reading_begun_before_an_idle_period_does_not_count_after_it() {
        let (probe, calls, readings) = probe(LONG);
        probe.use_for(Use::Passes);
        assert_eq!(calls.recv_timeout(LONG), Ok("read"));
        probe.use_for(Use::Nothing);
        probe.use_for(Use::Passes);
        readings.send(Some(1)).unwrap();
        assert_eq!(calls.recv_timeout(SOON), Ok("read"), "again, at once");
        assert!(probe.reading().is_none());
        assert!(probe.awaits_first());
        readings.send(Some(2)).unwrap();
        assert!(lands(&probe).await);
        assert_eq!(probe.reading().unwrap().free, 2);
    }

    #[tokio::test]
    async fn a_failed_first_reading_ends_the_wait_for_it() {
        let (probe, calls, readings) = probe(LONG);
        probe.use_for(Use::EachReading);
        readings.send(None).unwrap();
        assert!(lands(&probe).await);
        assert!(!probe.awaits_first());
        assert!(probe.reading().is_none());
        assert_eq!(calls.recv_timeout(LONG), Ok("read"));
        assert_eq!(calls.recv_timeout(LONG), Ok("read"), "and is retried");
        readings.send(Some(3)).unwrap();
        assert!(lands(&probe).await, "each reading calls for a pass");
        probe.use_for(Use::Passes);
        assert_eq!(calls.recv_timeout(LONG), Ok("read"));
        readings.send(Some(4)).unwrap();
        assert!(!lands(&probe).await, "passes run anyway");
        assert_eq!(probe.reading().unwrap().free, 4);
    }
}

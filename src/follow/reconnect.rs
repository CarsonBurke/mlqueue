//! A job subscription that survives daemon restarts. Runners outlive mlqd, so
//! a lost connection says nothing about the job: reconnect with a short
//! backoff and resume after the durable event cursor, which neither repeats
//! nor skips an event. Only an outage longer than the bound ends following.

use std::time::{Duration, Instant};

use crate::client::{ClientError, JobSubscription};
use crate::domain::JobId;
use crate::paths::Paths;
use crate::protocol::{JobUpdateView, error_codes};

use super::output;

/// `mlq follow` exit code when mlqd stays unreachable past
/// `--reconnect-timeout`. It lies outside mlq's yield-code range (3 to 125),
/// 124 (timeout), the shell's 126 and 127, and 128+signal (129 to 192).
pub(crate) const DAEMON_GONE_EXIT_CODE: i32 = 200;

const FIRST_BACKOFF: Duration = Duration::from_millis(50);
const MAX_BACKOFF: Duration = Duration::from_secs(2);

#[derive(Debug, thiserror::Error)]
#[error("mlqd stayed unreachable for {}: {source}", humantime::format_duration(*.waited))]
pub(super) struct DaemonGone {
    waited: Duration,
    source: ClientError,
}

impl DaemonGone {
    pub(super) fn new(waited: Duration, source: ClientError) -> Self {
        Self { waited, source }
    }
}

pub(super) struct Subscription {
    paths: Paths,
    job: JobId,
    bound: Duration,
    stream: Option<JobSubscription>,
    /// Last delivered cursor; `None` until the first snapshot, whose
    /// subscription starts at the event-log head without replay.
    cursor: Option<i64>,
}

impl Subscription {
    pub(super) fn new(paths: &Paths, job: JobId, bound: Duration) -> Self {
        Self {
            paths: paths.clone(),
            job,
            bound,
            stream: None,
            cursor: None,
        }
    }

    /// Like `JobSubscription::next`, and likewise must stay pinned across
    /// select ticks. Daemon errors other than a full subscription budget are
    /// not transient and are returned unchanged.
    pub(super) async fn next(&mut self) -> anyhow::Result<JobUpdateView> {
        let mut outage: Option<Outage> = None;
        loop {
            let error = match self.attempt(outage.as_ref().and_then(|o| o.deadline)).await {
                Ok(update) => {
                    if outage.is_some_and(|outage| outage.announced) {
                        output::diagnostic("[mlq] reconnected to mlqd\n").await;
                    }
                    return Ok(update);
                }
                Err(error) if transient(&error) => error,
                Err(error) => return Err(error.into()),
            };
            self.stream = None;
            let now = Instant::now();
            let outage = outage.get_or_insert_with(|| Outage::new(now, self.bound));
            let Some(delay) = outage.next_delay(now) else {
                return Err(DaemonGone {
                    waited: now.duration_since(outage.started),
                    source: error,
                }
                .into());
            };
            if !outage.announced {
                outage.announced = true;
                output::diagnostic(&format!(
                    "[mlq] {error}; reconnecting for up to {}\n",
                    humantime::format_duration(self.bound)
                ))
                .await;
            }
            tokio::time::sleep(delay).await;
        }
    }

    async fn attempt(&mut self, deadline: Option<Instant>) -> Result<JobUpdateView, ClientError> {
        let stream = match &mut self.stream {
            Some(stream) => stream,
            None => {
                let connect = JobSubscription::connect(&self.paths, self.job, self.cursor);
                // Opening a stream is bounded by the outage; reading one is not,
                // because a quiet job legitimately sends nothing for hours.
                let stream = match deadline {
                    Some(deadline) => tokio::time::timeout_at(deadline.into(), connect)
                        .await
                        .map_err(|_| ClientError::Unavailable {
                            socket: self.paths.socket().display().to_string(),
                            source: std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "timed out opening job subscription",
                            ),
                        })??,
                    None => connect.await?,
                };
                self.stream.insert(stream)
            }
        };
        let update = stream.next().await?;
        self.cursor = stream.cursor();
        Ok(update)
    }
}

pub(super) fn transient(error: &ClientError) -> bool {
    match error {
        // An oversized or malformed frame would recur on every reconnect.
        ClientError::Unavailable { source, .. } => source.kind() != std::io::ErrorKind::InvalidData,
        // The daemon says to retry shortly; reconnecting followers can briefly
        // exhaust the budget right after a restart.
        ClientError::Daemon(body) => body.code == error_codes::TOO_MANY_SUBSCRIPTIONS,
        ClientError::Other(_) => false,
    }
}

/// One period of unreachability. Pure, so the schedule is testable.
#[derive(Clone, Copy, Debug)]
pub(super) struct Outage {
    pub(super) started: Instant,
    /// `None` when the bound overflows `Instant`: effectively unbounded.
    deadline: Option<Instant>,
    failures: u32,
    pub(super) announced: bool,
}

impl Outage {
    pub(super) fn new(now: Instant, bound: Duration) -> Self {
        Self {
            started: now,
            deadline: now.checked_add(bound),
            failures: 0,
            announced: false,
        }
    }

    /// The wait before the next attempt, or `None` once the bound is spent.
    /// The last wait is clipped so a final attempt lands on the deadline.
    pub(super) fn next_delay(&mut self, now: Instant) -> Option<Duration> {
        let mut delay = backoff(self.failures);
        if let Some(deadline) = self.deadline {
            let remaining = deadline
                .checked_duration_since(now)
                .filter(|r| !r.is_zero())?;
            delay = delay.min(remaining);
        }
        self.failures = self.failures.saturating_add(1);
        Some(delay)
    }
}

/// Exponential from 50 ms, capped at 2 s: a restart usually takes about a
/// second, and connecting to a missing Unix socket is cheap.
fn backoff(failures: u32) -> Duration {
    FIRST_BACKOFF
        .saturating_mul(1u32 << failures.min(16))
        .min(MAX_BACKOFF)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_from_fifty_milliseconds_and_caps_at_two_seconds() {
        let delays: Vec<_> = (0..8).map(backoff).map(|d| d.as_millis()).collect();
        assert_eq!(delays, [50, 100, 200, 400, 800, 1600, 2000, 2000]);
        assert_eq!(backoff(u32::MAX), MAX_BACKOFF);
    }

    #[test]
    fn an_outage_retries_until_its_bound_then_gives_up() {
        let start = Instant::now();
        let mut outage = Outage::new(start, Duration::from_millis(500));
        let mut now = start;
        let mut waits = Vec::new();
        while let Some(delay) = outage.next_delay(now) {
            waits.push(delay.as_millis());
            now += delay;
        }
        // The final wait is clipped so the last attempt lands on the deadline.
        assert_eq!(waits, [50, 100, 200, 150]);
        assert_eq!(now, start + Duration::from_millis(500));
        assert!(outage.next_delay(now + Duration::from_secs(1)).is_none());
    }

    #[test]
    fn a_zero_bound_never_retries() {
        let now = Instant::now();
        assert!(Outage::new(now, Duration::ZERO).next_delay(now).is_none());
    }

    #[test]
    fn an_unrepresentable_bound_is_unbounded() {
        let now = Instant::now();
        let mut outage = Outage::new(now, Duration::MAX);
        assert!(outage.deadline.is_none());
        assert_eq!(outage.next_delay(now), Some(FIRST_BACKOFF));
    }

    #[test]
    fn only_unreachability_and_a_full_subscription_budget_are_transient() {
        let unavailable = ClientError::Unavailable {
            socket: "s".into(),
            source: std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
        };
        let daemon = |code: &str| {
            ClientError::Daemon(crate::protocol::ErrorBody {
                code: code.into(),
                message: String::new(),
            })
        };
        assert!(transient(&unavailable));
        assert!(!transient(&ClientError::Unavailable {
            socket: "s".into(),
            source: std::io::Error::new(std::io::ErrorKind::InvalidData, "frame too large"),
        }));
        assert!(transient(&daemon(error_codes::TOO_MANY_SUBSCRIPTIONS)));
        assert!(!transient(&daemon(error_codes::NOT_FOUND)));
        assert!(!transient(&daemon(error_codes::UNSUPPORTED_PROTOCOL)));
        assert!(!transient(&ClientError::Other(anyhow::anyhow!(
            "bad frame"
        ))));
    }
}

//! The committed state a pass plans against, read once and reused until the
//! database changes. While attempts run, passes come from measurements that
//! move by the second; the queue itself mostly does not.

use std::collections::HashMap;

use anyhow::{Context, Result};
use rusqlite::Connection;

use crate::db::{self, AttemptResourcesRow, AttemptRow, BackfillFrontier, LiveChild, ReservationRow};
use crate::domain::{AttemptId, JobId};
use crate::scheduler::{ActiveLease, Candidate};

pub struct Queue {
    version: db::Version,
    /// The next retry delay to elapse: the only way time alone changes this.
    pub until: Option<i64>,
    pub paused: bool,
    pub reservation: Option<(ReservationRow, BackfillFrontier)>,
    pub leases: Vec<(AttemptId, ActiveLease)>,
    /// One per lease, in the same order.
    leased: Vec<Leased>,
    /// In admission order.
    pub eligible: Vec<Candidate>,
    pub children: Vec<LiveChild>,
    /// Of leased and eligible jobs, where set.
    time_limits: HashMap<JobId, i64>,
}

pub struct Leased {
    pub row: AttemptRow,
    /// `None` for an attempt started before scopes.
    pub resources: Option<AttemptResourcesRow>,
}

impl Queue {
    /// `version` is the database's before the first read. `controlled` lifts automatic count caps, see
    /// [`db::eligible_candidates_with`].
    pub fn load(conn: &Connection, version: db::Version, now: i64, controlled: bool) -> Result<Self> {
        let leases = db::active_leases_with(conn, controlled)?;
        let eligible = db::eligible_candidates_with(conn, now, controlled)?;
        let leased = leases
            .iter()
            .map(|(attempt, _)| {
                Ok(Leased {
                    row: db::attempt_row(conn, *attempt)?.context("leased attempt exists")?,
                    resources: db::attempt_resources(conn, *attempt)?,
                })
            })
            .collect::<Result<_>>()?;
        let mut time_limits = HashMap::new();
        let jobs = leases.iter().map(|(_, lease)| lease.job_id);
        for job in jobs.chain(eligible.iter().map(|candidate| candidate.job_id)) {
            if let Some((Some(limit), _)) = db::job_time_limit(conn, job)? {
                time_limits.insert(job, limit);
            }
        }
        let reservation = match db::active_reservation(conn)? {
            Some(row) => {
                let frontier = db::backfill_frontier(conn, &row)?;
                Some((row, frontier))
            }
            None => None,
        };
        Ok(Self {
            version,
            until: db::next_retry_at(conn, now)?,
            paused: db::is_paused(conn)?,
            reservation,
            leases,
            leased,
            eligible,
            children: db::live_children(conn)?,
            time_limits,
        })
    }

    /// Whether loading it again at `now` would find the same.
    pub fn holds(&self, version: db::Version, now: i64) -> bool {
        self.version == version && self.until.is_none_or(|until| now < until)
    }

    pub fn leased(&self) -> impl Iterator<Item = &Leased> {
        self.leased.iter()
    }

    pub fn time_limit(&self, job: JobId) -> Option<i64> {
        self.time_limits.get(&job).copied()
    }
}

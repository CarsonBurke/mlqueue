//! What wakes the coordinator without a request: a supervised attempt's
//! artifacts, the death of its runner, and writes to the database. An attempt
//! it cannot watch is polled instead.

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::Path;

use tokio::io::unix::AsyncFd;

use crate::db::AttemptRow;
use crate::domain::{AttemptId, AttemptState};
use crate::paths::Paths;
use crate::process::artifacts::{EXEC_FILE, IDENTITY_FILE, RESULT_FILE, YIELD_SENT_FILE};
use crate::process::identity;
use crate::process::notify::{self, Change, DirWatch};

/// Artifacts a runner publishes for the daemon to act on. The daemon's own
/// (`start`, `cancel.json`, ...) and the usage telemetry change nothing here.
const AWAITED: [&str; 4] = [IDENTITY_FILE, EXEC_FILE, RESULT_FILE, YIELD_SENT_FILE];

/// The epoll token of the directory watch; PIDs are positive.
const DIRS: u64 = 0;

/// How far [`Watcher::sync`] got.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coverage {
    /// Whatever happens next to any attempt wakes the coordinator.
    Complete,
    /// Newly watched: what happened before the watch must be looked for once.
    Fresh,
    /// Some attempt can change unnoticed.
    Partial,
}

/// What may have changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Changed {
    /// Only the database, perhaps by the daemon's own writes.
    Database,
    Attempt,
}

struct Watched {
    wd: i32,
    /// Its runner's PID, and the pidfd once it has one.
    runner: Option<(i32, OwnedFd)>,
}

pub struct Watcher {
    /// Holds `dirs` and every runner's pidfd.
    epoll: AsyncFd<OwnedFd>,
    dirs: DirWatch,
    /// Watches the database's directory.
    database: i32,
    wal: OsString,
    attempts: HashMap<AttemptId, Watched>,
}

impl Watcher {
    /// Must be called within the runtime's context.
    pub fn new(database: &Path) -> io::Result<Self> {
        let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let epoll = unsafe { OwnedFd::from_raw_fd(fd) };
        let dirs = DirWatch::new()?;
        register(epoll.as_raw_fd(), dirs.as_raw_fd(), libc::EPOLLIN, DIRS)?;
        // Every commit is written to the write-ahead log first, which lies
        // beside the file itself, not beside a link to it.
        let database = database.canonicalize()?;
        let dir = database.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let mut wal = database.file_name().ok_or(io::ErrorKind::InvalidInput)?.to_owned();
        wal.push("-wal");
        Ok(Self {
            epoll: AsyncFd::new(epoll)?,
            database: dirs.add_written(dir)?,
            wal,
            dirs,
            attempts: HashMap::new(),
        })
    }

    /// Watch exactly `attempts`, the non-terminal ones.
    pub fn sync(&mut self, paths: &Paths, attempts: &[AttemptRow]) -> Coverage {
        let live: HashSet<AttemptId> = attempts.iter().map(|attempt| attempt.id).collect();
        let dirs = &self.dirs;
        self.attempts.retain(|id, watched| {
            let keep = live.contains(id);
            if !keep {
                dirs.remove(watched.wd);
            }
            keep
        });
        let mut coverage = Coverage::Complete;
        for attempt in attempts {
            match self.cover(paths, attempt) {
                Ok(false) => {}
                Ok(true) if coverage == Coverage::Complete => coverage = Coverage::Fresh,
                Ok(true) => {}
                Err(err) => {
                    tracing::debug!("polling attempt {}: {err}", attempt.id);
                    coverage = Coverage::Partial;
                }
            }
            // The daemon supervises an orphan itself: its process group,
            // deadline and kill grace announce nothing.
            if attempt.state == AttemptState::Orphaned {
                coverage = Coverage::Partial;
            }
        }
        coverage
    }

    /// Whether `attempt` was not fully watched before.
    fn cover(&mut self, paths: &Paths, attempt: &AttemptRow) -> io::Result<bool> {
        let mut fresh = false;
        let watched = match self.attempts.entry(attempt.id) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                fresh = true;
                entry.insert(Watched {
                    wd: self.dirs.add(&paths.attempt_dir(attempt.id))?,
                    runner: None,
                })
            }
        };
        // Before authorization there is no recorded runner (the grace period
        // bounds the wait for one); after an orphaning it is dead.
        let runner = match attempt.state {
            AttemptState::Authorized | AttemptState::Running => attempt.runner_pid,
            _ => None,
        };
        if runner != watched.runner.as_ref().map(|(pid, _)| *pid) {
            watched.runner = match runner {
                None => None,
                Some(pid) => {
                    let fd = notify::pidfd(pid)?;
                    // The PID may have been reused before the pidfd pinned it.
                    if identity::proc_stat(pid).map(|stat| stat.start_time) != attempt.runner_start_time {
                        return Err(io::Error::other("its runner is gone"));
                    }
                    // Reported once: the exited runner stays readable until
                    // the pass it caused drops it.
                    register(self.epoll.as_raw_fd(), fd.as_raw_fd(), libc::EPOLLIN | libc::EPOLLONESHOT, pid as u64)?;
                    fresh = true;
                    Some((pid, fd))
                }
            };
        }
        Ok(fresh)
    }

    /// Wait until something may have changed. Cancel safe: nothing is
    /// consumed before the final poll.
    pub async fn changed(&mut self) -> io::Result<Changed> {
        loop {
            let mut ready = self.epoll.readable().await?;
            let (mut awaited, mut written, mut lost) = (false, false, Vec::new());
            loop {
                let mut event = libc::epoll_event { events: 0, u64: 0 };
                let n = unsafe { libc::epoll_wait(ready.get_inner().as_raw_fd(), &mut event, 1, 0) };
                if n < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(err);
                }
                if n == 0 {
                    break;
                }
                if event.u64 != DIRS {
                    awaited = true;
                    continue;
                }
                self.dirs.drain(|change| match change {
                    Change::Published(_, name) => {
                        awaited |= AWAITED.iter().any(|awaited| name == *awaited);
                    }
                    Change::Written(_, name) => written |= name == self.wal,
                    Change::Lost(wd) => lost.push(wd),
                    Change::Overflow => awaited = true,
                })?;
            }
            // Everything pending was consumed, so the next event is an edge.
            ready.clear_ready();
            drop(ready);
            if lost.contains(&self.database) {
                return Err(io::Error::other("the state directory is gone"));
            }
            // A watch removed by `sync` also reports its loss; its attempt is
            // no longer listed.
            let watched = self.attempts.len();
            self.attempts.retain(|_, attempt| !lost.contains(&attempt.wd));
            if awaited || self.attempts.len() != watched {
                return Ok(Changed::Attempt);
            }
            if written {
                return Ok(Changed::Database);
            }
        }
    }
}

fn register(epoll: RawFd, fd: RawFd, events: libc::c_int, token: u64) -> io::Result<()> {
    let mut event = libc::epoll_event { events: events as u32, u64: token };
    if unsafe { libc::epoll_ctl(epoll, libc::EPOLL_CTL_ADD, fd, &mut event) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::daemon::coordinator::tests::submission;
    use crate::db;
    use crate::process::artifacts::{self, CANCEL_FILE};

    async fn wakes(watcher: &mut Watcher) -> bool {
        let wait = tokio::time::timeout(Duration::from_millis(200), watcher.changed()).await;
        matches!(wait, Ok(Ok(Changed::Attempt)))
    }

    #[tokio::test]
    async fn only_a_runners_artifact_or_death_wakes_the_daemon() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        let conn = db::open_in_memory().unwrap();
        let job = db::insert_job(&conn, &submission(dir.path()), 1).unwrap();
        let job = db::job_row(&conn, job).unwrap().unwrap();
        let attempt = db::create_attempt_with_lease(&conn, &job, "token", 1).unwrap().id;
        let row = || [db::attempt_row(&conn, attempt).unwrap().unwrap()];
        std::fs::create_dir_all(&paths.state_dir).unwrap();
        // The database may be a link: its log lies beside the file.
        let elsewhere = dir.path().join("elsewhere.db");
        db::open(&elsewhere).unwrap();
        std::os::unix::fs::symlink(&elsewhere, paths.db()).unwrap();
        let mut watcher = Watcher::new(&paths.db()).unwrap();
        assert_eq!(watcher.sync(&paths, &row()), Coverage::Partial, "no directory to watch yet");

        let attempt_dir = paths.attempt_dir(attempt);
        std::fs::create_dir_all(&attempt_dir).unwrap();
        assert_eq!(watcher.sync(&paths, &row()), Coverage::Fresh);
        assert_eq!(watcher.sync(&paths, &row()), Coverage::Complete);
        assert!(!wakes(&mut watcher).await);
        artifacts::write_artifact(&attempt_dir, CANCEL_FILE, &1, false).unwrap();
        assert!(!wakes(&mut watcher).await, "the daemon wrote this itself");
        artifacts::write_artifact(&attempt_dir, IDENTITY_FILE, &1, false).unwrap();
        assert!(wakes(&mut watcher).await);
        assert!(!wakes(&mut watcher).await, "once");

        let mut runner = std::process::Command::new("sleep").arg("60").spawn().unwrap();
        let pid = runner.id() as i32;
        let start_time = identity::proc_stat(pid).unwrap().start_time;
        db::set_attempt_runner_identity(&conn, attempt, pid, start_time + 1, "boot").unwrap();
        db::set_attempt_authorized(&conn, attempt, 2).unwrap();
        assert_eq!(watcher.sync(&paths, &row()), Coverage::Partial, "another process has its PID");
        db::set_attempt_runner_identity(&conn, attempt, pid, start_time, "boot").unwrap();
        assert_eq!(watcher.sync(&paths, &row()), Coverage::Fresh);
        assert_eq!(watcher.sync(&paths, &row()), Coverage::Complete);
        assert!(!wakes(&mut watcher).await);
        runner.kill().unwrap();
        assert!(wakes(&mut watcher).await);
        assert!(!wakes(&mut watcher).await, "once, though it stays dead");
        runner.wait().unwrap();

        assert_eq!(watcher.sync(&paths, &[]), Coverage::Complete);
        artifacts::write_artifact(&attempt_dir, RESULT_FILE, &1, true).unwrap();
        assert!(!wakes(&mut watcher).await, "no longer supervised");

        // Any process's commit is announced; what else changes there is not.
        std::fs::write(dir.path().join("other"), "1").unwrap();
        assert!(!wakes(&mut watcher).await);
        let writer = db::open(&paths.db()).unwrap();
        while tokio::time::timeout(Duration::from_millis(100), watcher.changed()).await.is_ok() {}
        db::set_paused(&writer, true, 1).unwrap();
        assert_eq!(watcher.changed().await.unwrap(), Changed::Database);
    }
}

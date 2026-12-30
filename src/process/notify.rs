//! Kernel notifications a supervisor sleeps on: artifacts appearing in an
//! attempt directory (inotify) and processes exiting (pidfd). Both only say
//! when to look; what happened is always read from the artifacts and `/proc`.

use std::ffi::{CString, OsStr};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::time::Duration;

fn owned(fd: libc::c_int) -> io::Result<OwnedFd> {
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Readable once the process has exited, reaped or not. Holding it does not
/// pin the PID: compare the start time after opening to know whose it is.
pub fn pidfd(pid: i32) -> io::Result<OwnedFd> {
    owned(unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) } as libc::c_int)
}

/// Names published into watched directories. Artifacts appear by rename, so a
/// name is reported only once its whole content is visible.
pub struct DirWatch {
    fd: OwnedFd,
}

/// One change to a watched directory.
#[derive(Debug, PartialEq, Eq)]
pub enum Change<'a> {
    /// `name` was renamed into the directory with this watch descriptor.
    Published(i32, &'a OsStr),
    /// `name`, in a directory watched for writes, was written to.
    Written(i32, &'a OsStr),
    /// The watch is gone: its directory was deleted or moved.
    Lost(i32),
    /// The kernel dropped events: anything may have happened.
    Overflow,
}

impl DirWatch {
    pub fn new() -> io::Result<Self> {
        let fd = owned(unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) })?;
        Ok(Self { fd })
    }

    /// Watch for names published into `dir`.
    pub fn add(&self, dir: &Path) -> io::Result<i32> {
        self.watch(dir, libc::IN_MOVED_TO)
    }

    /// Watch for writes to the files in `dir`.
    pub fn add_written(&self, dir: &Path) -> io::Result<i32> {
        self.watch(dir, libc::IN_MODIFY)
    }

    fn watch(&self, dir: &Path, events: u32) -> io::Result<i32> {
        let path = CString::new(dir.as_os_str().as_bytes())?;
        let mask = events | libc::IN_MOVE_SELF | libc::IN_ONLYDIR;
        let wd = unsafe { libc::inotify_add_watch(self.fd.as_raw_fd(), path.as_ptr(), mask) };
        if wd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(wd)
    }

    pub fn remove(&self, wd: i32) {
        // Fails only if the directory, and so the watch, is already gone.
        unsafe { libc::inotify_rm_watch(self.fd.as_raw_fd(), wd) };
    }

    /// Consume every pending event.
    pub fn drain(&self, mut each: impl FnMut(Change<'_>)) -> io::Result<()> {
        const HEADER: usize = std::mem::size_of::<libc::inotify_event>();
        let mut buf = [0u8; 4096];
        loop {
            let n = unsafe { libc::read(self.fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
            if n < 0 {
                let err = io::Error::last_os_error();
                match err.kind() {
                    io::ErrorKind::WouldBlock => return Ok(()),
                    io::ErrorKind::Interrupted => continue,
                    _ => return Err(err),
                }
            }
            let mut rest = &buf[..n as usize];
            while rest.len() >= HEADER {
                // The buffer is not aligned for the struct.
                let event: libc::inotify_event = unsafe { std::ptr::read_unaligned(rest.as_ptr().cast()) };
                let end = (HEADER + event.len as usize).min(rest.len());
                let name = &rest[HEADER..end];
                let name = &name[..name.iter().position(|&byte| byte == 0).unwrap_or(name.len())];
                if event.mask & libc::IN_Q_OVERFLOW != 0 {
                    each(Change::Overflow);
                } else if event.mask & (libc::IN_IGNORED | libc::IN_MOVE_SELF | libc::IN_UNMOUNT) != 0 {
                    each(Change::Lost(event.wd));
                } else if event.mask & libc::IN_MODIFY != 0 {
                    each(Change::Written(event.wd, OsStr::from_bytes(name)));
                } else {
                    each(Change::Published(event.wd, OsStr::from_bytes(name)));
                }
                rest = &rest[end..];
            }
        }
    }
}

impl AsRawFd for DirWatch {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

/// Sleep until one of `fds` is readable or `timeout` passes; says which are.
/// A signal ends the sleep early, with none readable.
pub fn wait_readable<const N: usize>(fds: [Option<RawFd>; N], timeout: Duration) -> [bool; N] {
    // poll skips negative descriptors.
    let mut polled = fds.map(|fd| libc::pollfd { fd: fd.unwrap_or(-1), events: libc::POLLIN, revents: 0 });
    // Rounded up: waking before a deadline would spin until it passes.
    let millis = timeout.as_micros().div_ceil(1000).min(i32::MAX as u128) as i32;
    let ready = unsafe { libc::poll(polled.as_mut_ptr(), N as libc::nfds_t, millis) };
    polled.map(|fd| ready > 0 && fd.revents != 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::process::artifacts;

    #[test]
    fn a_published_artifact_is_reported_once_by_its_final_name() {
        let dir = tempfile::tempdir().unwrap();
        let watch = DirWatch::new().unwrap();
        let wd = watch.add(dir.path()).unwrap();
        let quiet = wait_readable([Some(watch.as_raw_fd())], Duration::from_millis(1));
        assert_eq!(quiet, [false]);
        for exclusive in [true, false] {
            artifacts::write_artifact(dir.path(), "a.json", &1, exclusive).unwrap();
            assert_eq!(wait_readable([Some(watch.as_raw_fd())], Duration::from_secs(5)), [true]);
            let mut seen = Vec::new();
            watch
                .drain(|change| match change {
                    Change::Published(from, name) => seen.push((from, name.to_owned())),
                    other => panic!("unexpected {other:?}"),
                })
                .unwrap();
            assert_eq!(seen, [(wd, "a.json".into())], "not the temporary file");
        }
        std::fs::remove_dir_all(dir.path()).unwrap();
        let mut lost = Vec::new();
        watch.drain(|change| lost.push(change == Change::Lost(wd))).unwrap();
        assert_eq!(lost, [true]);
    }

    #[test]
    fn a_pidfd_is_readable_once_its_process_exits() {
        let mut child = std::process::Command::new("sleep").arg("30").spawn().unwrap();
        let fd = pidfd(child.id() as i32).unwrap();
        assert_eq!(wait_readable([None, Some(fd.as_raw_fd())], Duration::from_millis(20)), [false, false]);
        child.kill().unwrap();
        // Before it is reaped.
        assert_eq!(wait_readable([None, Some(fd.as_raw_fd())], Duration::from_secs(5)), [false, true]);
        child.wait().unwrap();
        assert!(pidfd(child.id() as i32).is_err());
    }
}

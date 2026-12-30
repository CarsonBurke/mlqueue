//! VRAM readings from the NVIDIA driver's own library, which `nvidia-smi` is
//! a front end to. A probe costs a fraction of a millisecond; starting
//! `nvidia-smi` twice every two seconds cost some 1.6% of a core.
//!
//! The library runs in a helper process, `mlqd __nvml`, which answers one
//! reading per line it is sent and ends with its input. A call into a wedged
//! driver may never return and cannot always be killed; there it holds up
//! neither the daemon, its lock nor its restart.

use std::io::{self, BufRead, BufReader, Write};
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::process::notify::wait_readable;

use std::ffi::{CStr, c_char, c_int, c_uint, c_ulonglong, c_void};

/// Why the library cannot answer.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[error("{0}")]
pub struct Error(String);

type Device = *mut c_void;

#[repr(C)]
struct Memory {
    version: c_uint,
    total: c_ulonglong,
    reserved: c_ulonglong,
    free: c_ulonglong,
    used: c_ulonglong,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct Process {
    pid: c_uint,
    used: c_ulonglong,
    gpu_instance: c_uint,
    compute_instance: c_uint,
}

#[repr(C)]
#[derive(Default)]
struct Utilization {
    gpu: c_uint,
    memory: c_uint,
}

const SUCCESS: c_int = 0;
const INSUFFICIENT_SIZE: c_int = 7;
/// `nvmlMemory_v2`: the struct's size, and its version in the top byte.
const MEMORY_V2: c_uint = std::mem::size_of::<Memory>() as c_uint | 2 << 24;
/// `NVML_VALUE_NOT_AVAILABLE`.
const NOT_AVAILABLE: c_ulonglong = c_ulonglong::MAX;

/// What one device reports.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Card {
    pub free: u64,
    pub total: u64,
    pub util_pct: Option<u32>,
    pub power_mw: Option<u32>,
    /// Compute processes and the bytes each holds, where known.
    pub processes: Vec<(i32, u64)>,
}

/// The helper process, from the daemon's side.
pub struct Helper {
    child: Child,
    requests: ChildStdin,
    replies: BufReader<ChildStdout>,
}

impl Helper {
    pub fn spawn() -> io::Result<Self> {
        // This very binary, even once another has been installed over it.
        Self::over(Command::new("/proc/self/exe").arg0("mlqd").arg("__nvml"))
    }

    fn over(command: &mut Command) -> io::Result<Self> {
        let mut child = command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).spawn()?;
        let requests = child.stdin.take().expect("stdin is piped");
        let replies = BufReader::new(child.stdout.take().expect("stdout is piped"));
        Ok(Self { child, requests, replies })
    }

    /// Read every device. After an error the helper is of no more use.
    pub fn cards(&mut self, timeout: Duration) -> io::Result<Vec<Card>> {
        self.requests.write_all(b"\n")?;
        if wait_readable([Some(self.replies.get_ref().as_raw_fd())], timeout) == [false] {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "the driver does not answer"));
        }
        let mut reply = String::new();
        if self.replies.read_line(&mut reply)? == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "the NVML helper ended"));
        }
        serde_json::from_str::<Result<Vec<Card>, Error>>(&reply)?.map_err(io::Error::other)
    }
}

impl Drop for Helper {
    fn drop(&mut self) {
        // Not waited for: it may be stuck in the driver, and the daemon
        // ignores SIGCHLD.
        let _ = self.child.kill();
    }
}

/// Entry point for `mlqd __nvml`.
pub fn helper_main() -> i32 {
    let nvml = Nvml::load();
    let mut stdout = io::stdout().lock();
    for request in io::stdin().lock().lines() {
        let cards = nvml.as_ref().map_err(Clone::clone).and_then(Nvml::cards);
        let answered = request
            .and_then(|_| Ok(serde_json::to_string(&cards)? + "\n"))
            .and_then(|reply| stdout.write_all(reply.as_bytes()));
        if answered.is_err() || cards.is_err() {
            return 1;
        }
    }
    0
}

/// The initialised library.
struct Nvml {
    library: *mut c_void,
    shutdown: unsafe extern "C" fn() -> c_int,
    error_string: unsafe extern "C" fn(c_int) -> *const c_char,
    count: unsafe extern "C" fn(*mut c_uint) -> c_int,
    device: unsafe extern "C" fn(c_uint, *mut Device) -> c_int,
    memory: unsafe extern "C" fn(Device, *mut Memory) -> c_int,
    processes: unsafe extern "C" fn(Device, *mut c_uint, *mut Process) -> c_int,
    utilization: unsafe extern "C" fn(Device, *mut Utilization) -> c_int,
    power: unsafe extern "C" fn(Device, *mut c_uint) -> c_int,
}

impl Nvml {
    fn load() -> Result<Self, Error> {
        let library = unsafe {
            libc::dlopen(
                c"libnvidia-ml.so.1".as_ptr(),
                libc::RTLD_NOW | libc::RTLD_LOCAL,
            )
        };
        if library.is_null() {
            return Err(Error("libnvidia-ml.so.1 cannot be loaded".into()));
        }
        Self::bind(library).inspect_err(|_| unsafe {
            libc::dlclose(library);
        })
    }

    #[allow(clippy::missing_transmute_annotations, reason = "each field declares its type")]
    fn bind(library: *mut c_void) -> Result<Self, Error> {
        /// The function `$name`, typed as whatever it is assigned to.
        macro_rules! symbol {
            ($name:literal) => {{
                let address = unsafe { libc::dlsym(library, $name.as_ptr()) };
                if address.is_null() {
                    return Err(Error(format!("the driver has no {:?}", $name)));
                }
                // SAFETY: the signature is the one nvml.h declares for it.
                unsafe { std::mem::transmute(address) }
            }};
        }
        let init: unsafe extern "C" fn() -> c_int = symbol!(c"nvmlInit_v2");
        let nvml = Self {
            library,
            shutdown: symbol!(c"nvmlShutdown"),
            error_string: symbol!(c"nvmlErrorString"),
            count: symbol!(c"nvmlDeviceGetCount_v2"),
            device: symbol!(c"nvmlDeviceGetHandleByIndex_v2"),
            memory: symbol!(c"nvmlDeviceGetMemoryInfo_v2"),
            processes: symbol!(c"nvmlDeviceGetComputeRunningProcesses_v3"),
            utilization: symbol!(c"nvmlDeviceGetUtilizationRates"),
            power: symbol!(c"nvmlDeviceGetPowerUsage"),
        };
        let status = unsafe { init() };
        if status != SUCCESS {
            let err = nvml.error("nvmlInit_v2", status);
            // Neither initialised nor to be closed twice.
            std::mem::forget(nvml);
            return Err(err);
        }
        Ok(nvml)
    }

    fn cards(&self) -> Result<Vec<Card>, Error> {
        let mut count = 0;
        self.check("nvmlDeviceGetCount_v2", unsafe { (self.count)(&mut count) })?;
        (0..count).map(|index| self.card(index)).collect()
    }

    fn card(&self, index: c_uint) -> Result<Card, Error> {
        let mut device: Device = std::ptr::null_mut();
        self.check("nvmlDeviceGetHandleByIndex_v2", unsafe {
            (self.device)(index, &mut device)
        })?;
        let mut memory = Memory {
            version: MEMORY_V2,
            total: 0,
            reserved: 0,
            free: 0,
            used: 0,
        };
        self.check("nvmlDeviceGetMemoryInfo_v2", unsafe {
            (self.memory)(device, &mut memory)
        })?;
        // Right after free memory: the two are read against each other.
        let processes = self.processes(device)?;
        let mut utilization = Utilization::default();
        let util = unsafe { (self.utilization)(device, &mut utilization) };
        let mut milliwatts = 0;
        let power = unsafe { (self.power)(device, &mut milliwatts) };
        Ok(Card {
            free: memory.free,
            total: memory.total,
            util_pct: (util == SUCCESS).then_some(utilization.gpu),
            power_mw: (power == SUCCESS).then_some(milliwatts),
            processes,
        })
    }

    fn processes(&self, device: Device) -> Result<Vec<(i32, u64)>, Error> {
        let mut found = vec![Process::default(); 64];
        loop {
            let mut count = found.len() as c_uint;
            let status = unsafe { (self.processes)(device, &mut count, found.as_mut_ptr()) };
            if status == INSUFFICIENT_SIZE {
                // `count` is how many there were; more may start meanwhile.
                found.resize((count as usize).max(found.len()) * 2, Process::default());
                continue;
            }
            self.check("nvmlDeviceGetComputeRunningProcesses_v3", status)?;
            found.truncate(count as usize);
            return Ok(found
                .iter()
                .filter(|process| process.used != NOT_AVAILABLE)
                .filter_map(|process| Some((i32::try_from(process.pid).ok()?, process.used)))
                .collect());
        }
    }

    fn check(&self, call: &str, status: c_int) -> Result<(), Error> {
        match status {
            SUCCESS => Ok(()),
            status => Err(self.error(call, status)),
        }
    }

    fn error(&self, call: &str, status: c_int) -> Error {
        // A static string, for any status.
        let text = unsafe { CStr::from_ptr((self.error_string)(status)) };
        Error(format!("{call}: {}", text.to_string_lossy()))
    }
}

impl Drop for Nvml {
    fn drop(&mut self) {
        unsafe {
            (self.shutdown)();
            libc::dlclose(self.library);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn helper(script: &str) -> Helper {
        Helper::over(Command::new("sh").args(["-c", script])).unwrap()
    }

    #[test]
    fn a_helper_that_hangs_ends_or_fails_is_an_error_in_bounded_time() {
        let soon = Duration::from_millis(50);
        let kind = |mut helper: Helper, timeout| helper.cards(timeout).unwrap_err().kind();
        assert_eq!(kind(helper("sleep 60"), soon), io::ErrorKind::TimedOut);
        let long = Duration::from_secs(10);
        assert_eq!(kind(helper("read _"), long), io::ErrorKind::UnexpectedEof);
        let refused = helper(r#"read _; echo '{"Err":"GPU is lost"}'"#).cards(long).unwrap_err();
        assert_eq!(refused.to_string(), "GPU is lost");
        let card = Card { free: 1, total: 2, util_pct: None, power_mw: Some(3), processes: vec![(4, 5)] };
        let reply = serde_json::to_string(&Ok::<_, Error>([&card])).unwrap();
        let mut answers = helper(&format!("while read _; do echo '{reply}'; done"));
        for _ in 0..2 {
            assert_eq!(answers.cards(long).unwrap(), std::slice::from_ref(&card));
        }
    }

    /// Against `nvidia-smi`, on a host that has a card.
    #[test]
    fn a_reading_agrees_with_nvidia_smi() {
        let Ok(nvml) = Nvml::load() else {
            return;
        };
        let smi = |query: &str| -> Vec<Vec<u64>> {
            let out = Command::new("nvidia-smi")
                .args([query, "--format=csv,noheader,nounits"])
                .output()
                .unwrap();
            String::from_utf8_lossy(&out.stdout)
                .lines()
                .map(|line| line.split(',').filter_map(|field| field.trim().parse().ok()).collect())
                .collect()
        };
        // The card is in use meanwhile: a pair of readings must match once.
        let agrees = (0..20).any(|_| {
            let cards = nvml.cards().unwrap();
            let mib = |bytes: u64| (bytes + (1 << 19)) >> 20;
            let memory: Vec<_> = cards.iter().map(|card| vec![mib(card.free), mib(card.total)]).collect();
            let mut processes: Vec<_> = cards
                .iter()
                .flat_map(|card| &card.processes)
                .map(|&(pid, used)| vec![pid as u64, mib(used)])
                .collect();
            let mut theirs = smi("--query-compute-apps=pid,used_memory");
            processes.sort();
            theirs.sort();
            memory == smi("--query-gpu=memory.free,memory.total") && processes == theirs
        });
        assert!(agrees, "{:?}", nvml.cards());
    }
}

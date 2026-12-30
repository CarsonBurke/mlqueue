//! VRAM readings from the NVIDIA driver's own library, which `nvidia-smi` is
//! a front end to. A probe in process costs a fraction of a millisecond;
//! starting `nvidia-smi` twice every two seconds cost some 1.6% of a core.

use std::ffi::{CStr, c_char, c_int, c_uint, c_ulonglong, c_void};

/// Why the library cannot answer.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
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
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Card {
    pub free: u64,
    pub total: u64,
    pub util_pct: Option<u32>,
    pub power_mw: Option<u32>,
    /// Compute processes and the bytes each holds, where known.
    pub processes: Vec<(i32, u64)>,
}

/// The initialised library. Its functions may be called from any thread.
pub struct Nvml {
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
    pub fn load() -> Result<Self, Error> {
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

    /// Read every device. An error may be the driver's or a device's state
    /// (an upgrade, a lost card): load the library again before retrying.
    pub fn cards(&self) -> Result<Vec<Card>, Error> {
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

    /// Against `nvidia-smi`, on a host that has a card.
    #[test]
    fn a_reading_agrees_with_nvidia_smi() {
        let Ok(nvml) = Nvml::load() else {
            return;
        };
        let cards = nvml.cards().unwrap();
        let smi = std::process::Command::new("nvidia-smi")
            .args(["--query-gpu=memory.total", "--format=csv,noheader,nounits"])
            .output()
            .unwrap();
        let totals: Vec<u64> = String::from_utf8_lossy(&smi.stdout)
            .lines()
            .map(|line| line.trim().parse().unwrap())
            .collect();
        assert_eq!(
            cards
                .iter()
                .map(|card| card.total >> 20)
                .collect::<Vec<_>>(),
            totals
        );
        assert!(cards.iter().all(|card| card.free <= card.total));
    }
}

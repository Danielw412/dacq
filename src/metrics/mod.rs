//! Reads how busy this machine is.

use crate::proto::Metrics;

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(windows, path = "windows.rs")]
#[cfg_attr(not(any(target_os = "linux", windows)), path = "other.rs")]
mod os;

/// Takes readings. CPU idle covers the time since the previous one, so keep one Sampler and use it
/// regularly. A reading costs well under a millisecond of CPU and starts no process.
pub struct Sampler {
    os: os::Sampler,
    /// Asking takes longer than the rest of a reading on Linux, and it does not change.
    cpus: u32,
}

impl Default for Sampler {
    fn default() -> Self {
        Sampler {
            os: Default::default(),
            cpus: std::thread::available_parallelism().map_or(1, |n| n.get() as u32),
        }
    }
}

impl Sampler {
    /// Never fails: what cannot be read is None, and the scheduler then goes by slots alone.
    pub fn sample(&mut self) -> Metrics {
        let mut m = Metrics {
            cpus: self.cpus,
            ..Metrics::default()
        };
        self.os.read(&mut m);
        m
    }
}

use windows_sys::Win32::{
    Foundation::FILETIME,
    System::{
        SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX},
        Threading::GetSystemTimes,
    },
};

use crate::proto::Metrics;

#[derive(Default)]
pub struct Sampler {
    last: Option<Times>,
}

/// CPU time since boot, summed over all CPUs.
#[derive(Clone, Copy)]
struct Times {
    idle: u64,
    total: u64,
}

impl Sampler {
    /// The temperature stays None: without admin rights Windows only offers ACPI zones, which often
    /// show a constant.
    pub fn read(&mut self, m: &mut Metrics) {
        let now = times();
        m.cpu_idle = self.last.zip(now).and_then(|(a, b)| idle(a, b));
        self.last = now;
        if let Some(s) = memory() {
            m.mem_total = Some(s.ullTotalPhys);
            // Windows does not overcommit: an allocation fails at the commit limit, however much RAM
            // is free. ullAvailPageFile is what is left of that limit, not space in the page file.
            m.mem_available = Some(s.ullAvailPhys.min(s.ullAvailPageFile));
        }
    }
}

/// None if no time passed: the counters move once per clock tick.
fn idle(a: Times, b: Times) -> Option<f32> {
    let total = b.total.checked_sub(a.total).filter(|&t| t > 0)?;
    let idle = b.idle.saturating_sub(a.idle).min(total);
    Some((idle as f64 / total as f64 * 100.0) as f32)
}

fn times() -> Option<Times> {
    let [mut idle, mut kernel, mut user] = [FILETIME::default(); 3];
    // SAFETY: the three pointers are to live, writable FILETIMEs.
    if unsafe { GetSystemTimes(&mut idle, &mut kernel, &mut user) } == 0 {
        return None;
    }
    let ticks = |t: FILETIME| u64::from(t.dwHighDateTime) << 32 | u64::from(t.dwLowDateTime);
    Some(Times {
        idle: ticks(idle),
        // Kernel time includes idle time.
        total: ticks(kernel) + ticks(user),
    })
}

fn memory() -> Option<MEMORYSTATUSEX> {
    let mut s = MEMORYSTATUSEX {
        dwLength: size_of::<MEMORYSTATUSEX>() as u32,
        ..Default::default()
    };
    // SAFETY: `s` is live and writable, and dwLength holds its size as the call requires.
    (unsafe { GlobalMemoryStatusEx(&mut s) } != 0).then_some(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_is_the_share_since_the_previous_reading() {
        let at = |idle, total| Times { idle, total };
        assert_eq!(idle(at(100, 1000), at(175, 1100)), Some(75.0));
        assert_eq!(idle(at(100, 1000), at(100, 1100)), Some(0.0));
        assert_eq!(idle(at(100, 1000), at(100, 1000)), None);
        assert_eq!(idle(at(100, 1000), at(0, 0)), None);
    }

    #[test]
    fn memory_is_within_both_limits() {
        let mut m = Metrics::default();
        Sampler::default().read(&mut m);
        let (total, available) = (m.mem_total.unwrap(), m.mem_available.unwrap());
        assert!(available > 0 && available <= total);
        assert!(available <= memory().unwrap().ullTotalPageFile);
        assert_eq!(
            m.cpu_idle, None,
            "nothing to compare the first reading with"
        );
    }
}

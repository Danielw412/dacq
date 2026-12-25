use std::{fs::File, os::unix::fs::FileExt, path::Path};

use crate::proto::Metrics;

/// Keeps its files open: reading one again from the start gives fresh values and saves the lookup.
pub struct Sampler {
    stat: Option<File>,
    meminfo: Option<File>,
    /// Missing without CONFIG_PSI, or when booted with psi=0.
    pressure: Option<File>,
    temps: Vec<File>,
    /// Idle and total CPU time at the previous reading, in clock ticks.
    before: Option<(u64, u64)>,
    cpu_idle: Option<f32>,
}

impl Default for Sampler {
    fn default() -> Self {
        Sampler {
            stat: File::open("/proc/stat").ok(),
            meminfo: File::open("/proc/meminfo").ok(),
            pressure: File::open("/proc/pressure/memory").ok(),
            temps: package_sensors(Path::new("/sys/class")),
            before: None,
            cpu_idle: None,
        }
    }
}

impl Sampler {
    pub fn read(&mut self, m: &mut Metrics) {
        // What we need is at the start of each file.
        let mut buf = [0; 1024];
        if let Some(now) = read(&self.stat, &mut buf).and_then(cpu_times) {
            self.advance(now, m.cpus);
        }
        m.cpu_idle = self.cpu_idle;
        if let Some(text) = read(&self.meminfo, &mut buf) {
            m.mem_total = kilobytes(text, "MemTotal:");
            m.mem_available = kilobytes(text, "MemAvailable:");
        }
        m.mem_pressure = read(&self.pressure, &mut buf).and_then(some_avg10);
        m.temp = self
            .temps
            .iter()
            .filter_map(|f| read_file(f, &mut buf)?.trim().parse::<f32>().ok())
            .map(|millidegrees| millidegrees / 1000.0)
            .reduce(f32::max);
    }

    fn advance(&mut self, now: (u64, u64), cpus: u32) {
        let Some(before) = self.before else {
            self.before = Some(now);
            return;
        };
        let total = now.1.saturating_sub(before.1);
        // Two readings in quick succession say little: a tick is 10 ms. Repeat the last value until a
        // fifth of a second has passed.
        if total < 20 * u64::from(cpus) {
            return;
        }
        let idle = now.0.saturating_sub(before.0);
        self.cpu_idle = Some((idle as f32 * 100.0 / total as f32).min(100.0));
        self.before = Some(now);
    }
}

fn read<'a>(file: &Option<File>, buf: &'a mut [u8]) -> Option<&'a str> {
    read_file(file.as_ref()?, buf)
}

fn read_file<'a>(file: &File, buf: &'a mut [u8]) -> Option<&'a str> {
    let len = file.read_at(buf, 0).ok()?;
    std::str::from_utf8(buf.get(..len)?).ok()
}

/// Idle and total time of all CPUs. Waiting for a disk counts as idle: another job could use the CPU.
fn cpu_times(stat: &str) -> Option<(u64, u64)> {
    // cpu user nice system idle iowait irq softirq steal; guest time is already part of user time.
    let mut fields = stat
        .lines()
        .next()?
        .strip_prefix("cpu ")?
        .split_whitespace();
    let mut t = [0u64; 8];
    for v in &mut t {
        *v = fields.next()?.parse().ok()?;
    }
    Some((t[3] + t[4], t.iter().sum()))
}

fn kilobytes(meminfo: &str, key: &str) -> Option<u64> {
    let line = meminfo.lines().find_map(|l| l.strip_prefix(key))?;
    let n: u64 = line.trim().strip_suffix(" kB")?.parse().ok()?;
    Some(n * 1024)
}

fn some_avg10(pressure: &str) -> Option<f32> {
    let line = pressure
        .lines()
        .find_map(|l| l.strip_prefix("some avg10="))?;
    line.split(' ').next()?.parse().ok()
}

/// Sensors of the whole CPU, one per socket. A laptop has a dozen others, for the board, the disk and
/// the battery, which say nothing about it.
fn package_sensors(class: &Path) -> Vec<File> {
    // Each entry has a file that names its kind, and one with the temperature in millidegrees.
    let find = |dir: &str, name: &str, kinds: &[&str], value: &str| -> Vec<File> {
        std::fs::read_dir(class.join(dir))
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                std::fs::read_to_string(p.join(name)).is_ok_and(|k| kinds.contains(&k.trim()))
            })
            .filter_map(|p| File::open(p.join(value)).ok())
            .collect()
    };
    // Intel, then what AMD and ARM machines have. The first sensor of these chips is the package.
    let zones = ["x86_pkg_temp", "cpu-thermal", "cpu_thermal"];
    let found = find("thermal", "type", &zones, "temp");
    if !found.is_empty() {
        return found;
    }
    let chips = ["coretemp", "k10temp", "zenpower"];
    find("hwmon", "name", &chips, "temp1_input")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_are_understood() {
        let stat = "cpu  100 5 45 800 50 0 0 0 7 0\ncpu0 1 2 3 4 5 6 7 8 9 10\n";
        assert_eq!(cpu_times(stat), Some((850, 1000)));
        assert_eq!(cpu_times("cpu  1 2 3\n"), None);

        let mem = "MemTotal:       16081060 kB\nMemFree: 1 kB\nMemAvailable:    2048 kB\n";
        assert_eq!(kilobytes(mem, "MemAvailable:"), Some(2 << 20));
        assert_eq!(kilobytes(mem, "Nope:"), None);

        let psi = "some avg10=12.34 avg60=0.00 avg300=0.00 total=1\nfull avg10=9.00 avg60=0.00\n";
        assert_eq!(some_avg10(psi), Some(12.34));
        assert_eq!(some_avg10(""), None);
    }

    #[test]
    fn idle_is_measured_between_readings_that_are_not_too_close() {
        let mut s = Sampler::default();
        s.advance((1000, 2000), 2);
        assert_eq!(s.cpu_idle, None);
        s.advance((1075, 2100), 2);
        assert_eq!(s.cpu_idle, Some(75.0));
        s.advance((1075, 2110), 2);
        assert_eq!(s.cpu_idle, Some(75.0));
        s.advance((1075, 2200), 2);
        assert_eq!(s.cpu_idle, Some(0.0));
    }

    #[test]
    fn the_package_sensor_is_preferred() {
        let dir = tempfile::tempdir().unwrap();
        let entry = |path: &str, name: &str, kind: &str, value: &str, temp: &str| {
            let p = dir.path().join(path);
            std::fs::create_dir_all(&p).unwrap();
            std::fs::write(p.join(name), format!("{kind}\n")).unwrap();
            std::fs::write(p.join(value), format!("{temp}\n")).unwrap();
        };
        let hottest = || {
            let mut m = Metrics::default();
            let temps = package_sensors(dir.path());
            Sampler {
                temps,
                ..Sampler::default()
            }
            .read(&mut m);
            m.temp
        };
        assert_eq!(hottest(), None);
        entry("thermal/thermal_zone0", "type", "acpitz", "temp", "99000");
        entry("hwmon/hwmon0", "name", "nvme", "temp1_input", "98000");
        assert_eq!(hottest(), None);
        entry("hwmon/hwmon1", "name", "coretemp", "temp1_input", "70000");
        assert_eq!(hottest(), Some(70.0));
        entry(
            "thermal/thermal_zone1",
            "type",
            "x86_pkg_temp",
            "temp",
            "61000",
        );
        entry(
            "thermal/thermal_zone2",
            "type",
            "x86_pkg_temp",
            "temp",
            "62500",
        );
        assert_eq!(hottest(), Some(62.5));
    }
}

//! Where dacq keeps its files, and its settings.

use std::{
    env, fmt,
    io::ErrorKind,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Deserializer, de::Error as _};

/// config.toml. A missing file means defaults, and dacq must be useful with those. An unknown key is
/// an error: a misspelt limit must not be silently ignored.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub node: Node,
    pub queue: Queue,
    pub fleet: Fleet,
    pub workspace: Workspace,
    pub agents: Agents,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Node {
    /// Default: the host name.
    pub name: String,
    /// Added to the detected ones.
    pub tools: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Queue {
    /// Default: a quarter of the CPU threads.
    pub heavy_slots: u32,
    /// Default: half of the CPU threads.
    pub light_slots: u32,
    /// Memory set aside for a heavy job nothing is known about.
    pub heavy_mem: Size,
    pub light_mem: Size,
    /// Memory left free for everything else.
    pub mem_floor: Size,
    /// PSI memory "some avg10", percent.
    pub mem_pressure_max: f32,
    /// How long memory gates hold when no job of ours runs.
    #[serde(deserialize_with = "duration")]
    pub mem_patience: Duration,
    /// Percent.
    pub cpu_idle_min: f32,
    /// Celsius. None turns the gate off.
    pub temp_max: Option<f32>,
    /// Pause after starting a heavy job, so that readings catch up.
    #[serde(deserialize_with = "duration")]
    pub settle: Duration,
    #[serde(deserialize_with = "duration")]
    pub park_ttl: Duration,
    pub low_priority: bool,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Fleet {
    /// host:port. None means this machine works alone.
    pub hub: Option<String>,
    /// Port of this node's listener, on its Tailscale address.
    pub port: u16,
    /// Port of `dacq hub`.
    pub hub_port: u16,
    /// Run commands sent by other nodes.
    pub accept_remote: bool,
    /// Variables forwarded with offloaded jobs.
    pub env_pass: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Workspace {
    pub trees_per_repo: u32,
    pub max_cache: Size,
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Agents {
    /// The rule for coding agents also tells them when to use `--offload`.
    pub offload: bool,
}

impl Default for Node {
    fn default() -> Self {
        Node {
            name: host_name(),
            tools: Vec::new(),
        }
    }
}

impl Default for Queue {
    fn default() -> Self {
        let cpus = std::thread::available_parallelism().map_or(1, |n| n.get() as u32);
        Queue {
            heavy_slots: (cpus / 4).max(1),
            light_slots: (cpus / 2).max(2),
            heavy_mem: Size(1 << 30),
            light_mem: Size(256 << 20),
            mem_floor: Size(1 << 30),
            mem_pressure_max: 10.0,
            mem_patience: Duration::from_secs(120),
            cpu_idle_min: 15.0,
            temp_max: None,
            settle: Duration::from_secs(3),
            park_ttl: Duration::from_secs(600),
            low_priority: true,
        }
    }
}

impl Default for Fleet {
    fn default() -> Self {
        Fleet {
            hub: None,
            port: 7710,
            hub_port: 7711,
            accept_remote: false,
            env_pass: ["CI", "NODE_ENV", "FORCE_COLOR", "NO_COLOR"]
                .map(String::from)
                .to_vec(),
        }
    }
}

impl Default for Workspace {
    fn default() -> Self {
        Workspace {
            trees_per_repo: 2,
            max_cache: Size(10 << 30),
        }
    }
}

impl Config {
    pub fn load(paths: &Paths) -> Result<Config> {
        let file = paths.config_file();
        let text = match std::fs::read_to_string(&file) {
            Ok(t) => t,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Config::default()),
            Err(e) => return Err(e).with_context(|| format!("cannot read {}", file.display())),
        };
        Config::parse(&text).with_context(|| format!("in {}", file.display()))
    }

    fn parse(text: &str) -> Result<Config> {
        let c: Config = toml::from_str(text)?;
        if c.node.name.is_empty() {
            bail!("node.name is empty");
        }
        if c.queue.heavy_slots == 0 || c.queue.light_slots == 0 {
            bail!("heavy_slots and light_slots must be at least 1");
        }
        if c.workspace.trees_per_repo == 0 {
            bail!("trees_per_repo must be at least 1");
        }
        Ok(c)
    }
}

/// A number of bytes, written "512m" or "2g" in powers of 1024.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Size(pub u64);

impl std::str::FromStr for Size {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Size> {
        let t = s.trim().to_ascii_lowercase();
        let digits = t.trim_end_matches(|c: char| c.is_ascii_alphabetic());
        let power = match t[digits.len()..]
            .trim_end_matches('b')
            .trim_end_matches('i')
        {
            "" => 0,
            "k" => 1,
            "m" => 2,
            "g" => 3,
            "t" => 4,
            _ => bail!("size {s:?} is not like 512m or 2g"),
        };
        match digits.trim_end().parse::<f64>() {
            Ok(v) if v >= 0.0 && v < 1e6 * 1024f64.powi(4 - power) => {
                Ok(Size((v * 1024f64.powi(power)) as u64))
            }
            _ => bail!("size {s:?} is not like 512m or 2g"),
        }
    }
}

impl fmt::Display for Size {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let (mut v, mut unit) = (self.0 as f64, "B");
        for u in ["KB", "MB", "GB", "TB"] {
            if v < 1024.0 {
                break;
            }
            (v, unit) = (v / 1024.0, u);
        }
        let digits = usize::from(v < 100.0 && v.fract() >= 0.05);
        write!(f, "{v:.digits$} {unit}")
    }
}

impl<'de> Deserialize<'de> for Size {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?.parse().map_err(D::Error::custom)
    }
}

/// Reads "500ms", "90s", "2m" or "1h".
pub fn parse_duration(s: &str) -> Result<Duration> {
    let t = s.trim();
    let digits = t.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let unit = match &t[digits.len()..] {
        "ms" => 0.001,
        "s" => 1.0,
        "m" => 60.0,
        "h" => 3600.0,
        _ => bail!("duration {s:?} is not like 90s or 2m"),
    };
    digits
        .parse::<f64>()
        .ok()
        .and_then(|v| Duration::try_from_secs_f64(v * unit).ok())
        .with_context(|| format!("duration {s:?} is not like 90s or 2m"))
}

fn duration<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    parse_duration(&String::deserialize(d)?).map_err(D::Error::custom)
}

/// The directories dacq uses. Finding them creates nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Paths {
    /// Settings and the fleet token.
    pub config: PathBuf,
    /// History, logs and caches.
    pub state: PathBuf,
    /// The socket on Unix.
    pub run: PathBuf,
    /// DACQ_HOME when it is set.
    pub home: Option<PathBuf>,
}

impl Paths {
    /// Applies DACQ_HOME, then the platform's conventions.
    pub fn find() -> Result<Paths> {
        if let Some(h) = var("DACQ_HOME") {
            return Ok(Paths::under(&std::path::absolute(h)?));
        }
        if cfg!(windows) {
            let config = var("APPDATA").context("APPDATA is not set")?.join("dacq");
            let state = var("LOCALAPPDATA")
                .context("LOCALAPPDATA is not set")?
                .join("dacq");
            return Ok(Paths {
                config,
                run: state.clone(),
                state,
                home: None,
            });
        }
        let home = var("HOME").context("HOME is not set")?;
        let config = var("XDG_CONFIG_HOME").unwrap_or_else(|| home.join(".config"));
        let state = var("XDG_STATE_HOME")
            .unwrap_or_else(|| home.join(".local/state"))
            .join("dacq");
        Ok(Paths {
            config: config.join("dacq"),
            run: runtime_dir(var("XDG_RUNTIME_DIR"))
                .map_or_else(|| state.clone(), |r| r.join("dacq")),
            state,
            home: None,
        })
    }

    /// Everything under one directory, as with DACQ_HOME.
    pub fn under(home: &Path) -> Paths {
        Paths {
            config: home.join("config"),
            state: home.join("state"),
            run: home.join("run"),
            home: Some(home.to_owned()),
        }
    }

    pub fn config_file(&self) -> PathBuf {
        self.config.join("config.toml")
    }

    pub fn token_file(&self) -> PathBuf {
        self.config.join("fleet.token")
    }
}

fn var(name: &str) -> Option<PathBuf> {
    env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// The daemon runs as a service, which always has XDG_RUNTIME_DIR. A client in an agent's cleaned up
/// environment may not, and must still look for the socket in the same place.
#[cfg(unix)]
pub(crate) fn runtime_dir(set: Option<PathBuf>) -> Option<PathBuf> {
    use std::os::unix::fs::MetadataExt;
    set.or_else(|| {
        let uid = std::fs::metadata("/proc/self").ok()?.uid();
        let dir = PathBuf::from(format!("/run/user/{uid}"));
        std::fs::metadata(&dir)
            .is_ok_and(|m| m.uid() == uid)
            .then_some(dir)
    })
}

#[cfg(not(unix))]
fn runtime_dir(set: Option<PathBuf>) -> Option<PathBuf> {
    set
}

fn host_name() -> String {
    let name = if cfg!(windows) {
        env::var("COMPUTERNAME").unwrap_or_default()
    } else {
        std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default()
    };
    match name.trim() {
        "" => "this-machine".into(),
        n => n.to_ascii_lowercase(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_file_overrides_only_what_it_names() {
        let c = Config::parse(
            "[queue]\nheavy_slots = 3\nheavy_mem = \"2g\"\nsettle = \"1s\"\ntemp_max = 90\n",
        )
        .unwrap();
        assert_eq!(c.queue.heavy_slots, 3);
        assert_eq!(c.queue.heavy_mem, Size(2 << 30));
        assert_eq!(c.queue.settle, Duration::from_secs(1));
        assert_eq!(c.queue.temp_max, Some(90.0));
        assert_eq!(c.queue.cpu_idle_min, Queue::default().cpu_idle_min);
        assert!(!c.fleet.accept_remote);
    }

    #[test]
    fn mistakes_are_reported() {
        for (text, want) in [
            ("[queue]\nheavy_slot = 3\n", "unknown field"),
            ("[queue]\nheavy_slots = 0\n", "at least 1"),
            ("[queue]\nsettle = \"-1s\"\n", "not like 90s"),
            ("[queue]\nheavy_mem = \"2x\"\n", "not like 512m"),
        ] {
            let err = format!("{:#}", Config::parse(text).unwrap_err());
            assert!(err.contains(want), "{text:?}: {err}");
        }
    }

    #[test]
    fn a_missing_file_means_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths::under(dir.path());
        assert_eq!(Config::load(&paths).unwrap(), Config::default());
        std::fs::create_dir(&paths.config).unwrap();
        std::fs::write(paths.config_file(), "nope").unwrap();
        let err = format!("{:#}", Config::load(&paths).unwrap_err());
        assert!(err.contains("config.toml"), "{err}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_socket_is_found_without_the_variable() {
        let set = var("XDG_RUNTIME_DIR").filter(|d| d.starts_with("/run/user") && d.is_dir());
        if let Some(dir) = set {
            assert_eq!(runtime_dir(None), Some(dir));
        }
        let own = PathBuf::from("/elsewhere");
        assert_eq!(runtime_dir(Some(own.clone())), Some(own));
    }

    #[test]
    fn sizes() {
        for (text, bytes) in [
            ("1500", 1500),
            ("512m", 512 << 20),
            ("2g", 2 << 30),
            ("1.5GB", 3 << 29),
            ("2 GiB", 2 << 30),
        ] {
            assert_eq!(text.parse::<Size>().unwrap(), Size(bytes), "{text}");
        }
        for text in ["", "g", "-1g", "nan", "inf", "9999999t", "2x", "é"] {
            assert!(text.parse::<Size>().is_err(), "{text}");
        }
        for (bytes, text) in [
            (512 << 20, "512 MB"),
            (3 << 29, "1.5 GB"),
            (12, "12 B"),
            (0, "0 B"),
        ] {
            assert_eq!(Size(bytes).to_string(), text);
        }
    }

    #[test]
    fn durations() {
        assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(parse_duration("1.5h").unwrap(), Duration::from_secs(5400));
        for text in ["", "5", "s", "-1s", "nans", "1d"] {
            assert!(parse_duration(text).is_err(), "{text}");
        }
    }
}

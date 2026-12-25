// Package config finds dacq's files and reads its settings.
package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/BurntSushi/toml"
)

// Config is config.toml. A missing file means defaults, and dacq must be useful with those.
type Config struct {
	Node  Node  `toml:"node"`
	Queue Queue `toml:"queue"`
	Fleet Fleet `toml:"fleet"`
	Work  Work  `toml:"workspace"`
}

type Node struct {
	Name  string   `toml:"name"`  // default: hostname
	Tools []string `toml:"tools"` // added to the detected ones
}

type Queue struct {
	HeavySlots     int      `toml:"heavy_slots"`      // default: CPU threads / 4, at least 1
	LightSlots     int      `toml:"light_slots"`      // default: CPU threads / 2, at least 2
	HeavyMem       Size     `toml:"heavy_mem"`        // budget for an unknown heavy job
	LightMem       Size     `toml:"light_mem"`        // budget for an unknown light job
	MemFloor       Size     `toml:"mem_floor"`        // kept free for everything else
	MemPressureMax float64  `toml:"mem_pressure_max"` // PSI some avg10, percent
	MemPatience    Duration `toml:"mem_patience"`
	CPUIdleMin     float64  `toml:"cpu_idle_min"` // percent
	TempMax        float64  `toml:"temp_max"`     // Celsius; 0 turns it off
	Settle         Duration `toml:"settle"`
	ParkTTL        Duration `toml:"park_ttl"`
	LowPriority    bool     `toml:"low_priority"`
}

type Fleet struct {
	Hub          string   `toml:"hub"`           // host:port; empty means this machine works alone
	Listen       string   `toml:"listen"`        // host:port; host defaults to the Tailscale address
	HubListen    string   `toml:"hub_listen"`    // for `dacq hub`
	AcceptRemote bool     `toml:"accept_remote"` // run commands sent by other nodes
	EnvPass      []string `toml:"env_pass"`      // variable names forwarded with offloaded jobs
}

type Work struct {
	TreesPerRepo int  `toml:"trees_per_repo"`
	MaxCache     Size `toml:"max_cache"`
}

// Default returns the settings used when config.toml says nothing.
func Default() Config {
	host, _ := os.Hostname()
	n := runtime.NumCPU()
	return Config{
		Node: Node{Name: host},
		Queue: Queue{
			HeavySlots: max(1, n/4), LightSlots: max(2, n/2),
			HeavyMem: 1 << 30, LightMem: 256 << 20, MemFloor: 1 << 30,
			MemPressureMax: 10, MemPatience: Duration(2 * time.Minute),
			CPUIdleMin: 15, Settle: Duration(3 * time.Second),
			ParkTTL: Duration(10 * time.Minute), LowPriority: true,
		},
		Fleet: Fleet{Listen: ":7710", HubListen: ":7711", EnvPass: []string{"CI", "NODE_ENV", "FORCE_COLOR", "NO_COLOR"}},
		Work:  Work{TreesPerRepo: 2, MaxCache: 10 << 30},
	}
}

// Load reads config.toml over the defaults. Unknown keys are errors: a misspelt limit must not be
// silently ignored.
func Load(p Paths) (Config, error) {
	c := Default()
	md, err := toml.DecodeFile(p.ConfigFile(), &c)
	if errors.Is(err, fs.ErrNotExist) {
		return c, nil
	}
	if err != nil {
		return c, fmt.Errorf("%s: %w", p.ConfigFile(), err)
	}
	if extra := md.Undecoded(); len(extra) > 0 {
		return c, fmt.Errorf("%s: unknown setting %q", p.ConfigFile(), extra[0].String())
	}
	return c, c.validate(p.ConfigFile())
}

func (c Config) validate(file string) error {
	switch {
	case c.Node.Name == "":
		return fmt.Errorf("%s: node.name is empty", file)
	case c.Queue.HeavySlots < 1 || c.Queue.LightSlots < 1:
		return fmt.Errorf("%s: heavy_slots and light_slots must be at least 1", file)
	case c.Work.TreesPerRepo < 1:
		return fmt.Errorf("%s: trees_per_repo must be at least 1", file)
	}
	return nil
}

// Paths are the directories dacq uses. See "Files" in the design.
type Paths struct {
	Config string // settings and the fleet token
	State  string // history, logs, caches
	Run    string // the socket on Unix
	Home   string // DACQ_HOME when set, else empty
}

// FindPaths applies DACQ_HOME, then the platform's conventions. It creates nothing.
func FindPaths() (Paths, error) {
	if h := os.Getenv("DACQ_HOME"); h != "" {
		h, err := filepath.Abs(h)
		if err != nil {
			return Paths{}, err
		}
		return Paths{Config: filepath.Join(h, "config"), State: filepath.Join(h, "state"), Run: filepath.Join(h, "run"), Home: h}, nil
	}
	cfg, err := os.UserConfigDir()
	if err != nil {
		return Paths{}, err
	}
	if runtime.GOOS == "windows" {
		local, err := os.UserCacheDir() // %LocalAppData%
		if err != nil {
			return Paths{}, err
		}
		state := filepath.Join(local, "dacq")
		return Paths{Config: filepath.Join(cfg, "dacq"), State: state, Run: state}, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return Paths{}, err
	}
	state := os.Getenv("XDG_STATE_HOME")
	if state == "" {
		state = filepath.Join(home, ".local", "state")
	}
	state = filepath.Join(state, "dacq")
	run := state
	if r := os.Getenv("XDG_RUNTIME_DIR"); r != "" {
		run = filepath.Join(r, "dacq")
	}
	return Paths{Config: filepath.Join(cfg, "dacq"), State: state, Run: run}, nil
}

func (p Paths) ConfigFile() string { return filepath.Join(p.Config, "config.toml") }
func (p Paths) TokenFile() string  { return filepath.Join(p.Config, "fleet.token") }

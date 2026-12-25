package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func load(t *testing.T, body string) (Config, error) {
	t.Helper()
	t.Setenv("DACQ_HOME", t.TempDir())
	p, err := FindPaths()
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		if err := os.MkdirAll(p.Config, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p.ConfigFile(), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return Load(p)
}

func TestLoad(t *testing.T) {
	if c, err := load(t, ""); err != nil || c.Fleet.AcceptRemote || c.Queue.HeavySlots < 1 {
		t.Fatalf("defaults: %+v, %v", c, err)
	}
	c, err := load(t, "[queue]\nheavy_slots = 3\nheavy_mem = \"2g\"\nsettle = \"1s\"\n")
	if err != nil {
		t.Fatal(err)
	}
	if c.Queue.HeavySlots != 3 || c.Queue.HeavyMem != 2<<30 || time.Duration(c.Queue.Settle) != time.Second {
		t.Errorf("got %+v", c.Queue)
	}
	if c.Queue.CPUIdleMin != 15 {
		t.Error("a setting the file leaves out lost its default")
	}
	for body, want := range map[string]string{
		"[queue]\nheavy_slot = 3\n":   "unknown setting",
		"[queue]\nheavy_slots = 0\n":  "at least 1",
		"[queue]\nsettle = \"-1s\"\n": "negative",
	} {
		if _, err := load(t, body); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: got %v, want an error with %q", body, err, want)
		}
	}
}

func TestSizes(t *testing.T) {
	for in, want := range map[string]int64{"1500": 1500, "512m": 512 << 20, "2g": 2 << 30, "1.5GB": 3 << 29, "2GiB": 2 << 30} {
		if got, err := ParseSize(in); err != nil || got != want {
			t.Errorf("ParseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "g", "-1g", "nan", "9999999t", "2x"} {
		if got, err := ParseSize(in); err == nil {
			t.Errorf("ParseSize(%q) = %d, want an error", in, got)
		}
	}
	for want, in := range map[string]int64{"512 MB": 512 << 20, "1.5 GB": 3 << 29, "12 B": 12} {
		if got := FormatSize(in); got != want {
			t.Errorf("FormatSize(%d) = %q, want %q", in, got, want)
		}
	}
}

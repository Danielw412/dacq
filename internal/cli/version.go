package cli

import "runtime/debug"

// version is set at release time with -ldflags "-X .../internal/cli.version=v1.2.3".
var version string

// Version identifies this build.
func Version() string {
	if version != "" {
		return version
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "vcs.revision" && len(s.Value) >= 12 {
				return "dev-" + s.Value[:12]
			}
		}
	}
	return "dev"
}

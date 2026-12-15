// Package version reports the build version stamped at link time.
package version

import "runtime/debug"

// Version is overridden at build time with -ldflags "-X ...".
var Version = "dev"

// String returns the stamped version, module build info, or "dev".
func String() string {
	if Version != "" && Version != "dev" {
		return Version
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "dev"
}

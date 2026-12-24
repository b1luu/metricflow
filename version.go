package main

import "runtime/debug"

// version is set at link time by release builds:
//
//	go build -ldflags "-X main.version=v0.1.0"
//
// Left empty, buildVersion asks the binary itself, which is what makes
// `go install github.com/b1luu/metricflow@v0.1.0` report v0.1.0 with no
// flags at all: the module version is recorded in every binary the go
// command builds.
var version string

// buildVersion is the version this binary reports.
func buildVersion() string {
	if version != "" {
		return version
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	// A plain `go build` in a clone is "(devel)", or with a VCS stamp a
	// pseudo-version such as v0.1.1-0.20261224190000-370745aa591a+dirty.
	// Either says what it is, so it is reported as it stands.
	return info.Main.Version
}

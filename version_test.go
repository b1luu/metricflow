package main

import "testing"

// The link-time value wins, because a release build sets it on purpose and
// the build info of a binary built from a tag in CI says only "(devel)".
func TestVersionPrefersTheLinkTimeValue(t *testing.T) {
	old := version
	t.Cleanup(func() { version = old })

	version = "v9.9.9"
	if got := buildVersion(); got != "v9.9.9" {
		t.Errorf("buildVersion() = %q, want the -X value v9.9.9", got)
	}
}

// Unset, it still answers - never an empty string, which would print as
// "metricflow " and look like a bug rather than a development build.
func TestVersionWithoutALinkTimeValueIsNeverEmpty(t *testing.T) {
	old := version
	t.Cleanup(func() { version = old })

	version = ""
	if got := buildVersion(); got == "" {
		t.Error("buildVersion() is empty with no -X value")
	}
}

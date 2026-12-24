package main

import (
	"bytes"
	"strings"
	"testing"
)

// commandLine is everything main decides before it touches the network, so
// these cases stand in for the main() that DESIGN.md's testing notes leave
// untested. Each one pins down a way the process can start or refuse to.
func TestCommandLine(t *testing.T) {
	cases := []struct {
		name      string
		args      []string
		env       map[string]string
		wantServe bool
		wantAddr  string
		wantCode  int
		wantOut   string // must appear on stdout
		wantErr   string // must appear on stderr
	}{
		{name: "no arguments serves on the default address",
			wantServe: true, wantAddr: defaultAddr},
		{name: "METRICFLOW_ADDR is honoured",
			env:       map[string]string{"METRICFLOW_ADDR": "127.0.0.1:9000"},
			wantServe: true, wantAddr: "127.0.0.1:9000"},
		{name: "-version answers and does not serve",
			args: []string{"-version"}, wantCode: 0, wantOut: "metricflow "},
		{name: "--version works too, as the flag package allows",
			args: []string{"--version"}, wantCode: 0, wantOut: "metricflow "},
		{name: "-h is a request, not a failure",
			args: []string{"-h"}, wantCode: 0, wantErr: "-version"},
		{name: "a mistyped flag is refused, not ignored",
			args: []string{"-verison"}, wantCode: 2, wantErr: "verison"},
		{name: "a stray argument is refused and points at the environment",
			args: []string{"serve"}, wantCode: 2, wantErr: "METRICFLOW_"},
		{name: "a bad METRICFLOW_ADDR stops startup and names the variable",
			env:      map[string]string{"METRICFLOW_ADDR": "9000"},
			wantCode: 1, wantErr: "METRICFLOW_ADDR"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			var stdout, stderr bytes.Buffer

			addr, serve, code := commandLine(c.args, &stdout, &stderr)

			if serve != c.wantServe {
				t.Fatalf("serve = %v, want %v (stderr: %q)", serve, c.wantServe, stderr.String())
			}
			if serve {
				if addr != c.wantAddr {
					t.Errorf("addr = %q, want %q", addr, c.wantAddr)
				}
				if stdout.Len()+stderr.Len() != 0 {
					t.Errorf("starting normally printed stdout %q, stderr %q",
						stdout.String(), stderr.String())
				}
				return
			}
			if code != c.wantCode {
				t.Errorf("exit code = %d, want %d", code, c.wantCode)
			}
			if !strings.Contains(stdout.String(), c.wantOut) {
				t.Errorf("stdout %q does not contain %q", stdout.String(), c.wantOut)
			}
			if !strings.Contains(stderr.String(), c.wantErr) {
				t.Errorf("stderr %q does not contain %q", stderr.String(), c.wantErr)
			}
		})
	}
}

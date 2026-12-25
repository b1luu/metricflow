package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"syscall"
	"testing"
	"time"
)

// signalHelperEnv turns this test binary into the process under test: the
// second signal kills whoever receives it, so it cannot be the test itself.
const signalHelperEnv = "METRICFLOW_TEST_SIGNAL_HELPER"

// The first Ctrl-C drains, the second kills (§15). The second half was
// documented and untrue: signals stayed caught until the drain was over.
//
// Driven with SIGTERM, which is handled identically. A shell starts background
// jobs with SIGINT ignored, and a helper inheriting that would never die of it
// - which is right for a background job, and would fail this test for nothing.
func TestASecondSignalKillsImmediately(t *testing.T) {
	if os.Getenv(signalHelperEnv) != "" {
		ctx, stop := shutdownSignal(context.Background())
		defer stop()
		fmt.Println("ready")
		<-ctx.Done()
		fmt.Println("draining")
		time.Sleep(time.Minute) // a drain that is going nowhere
		os.Exit(0)
	}
	if runtime.GOOS == "windows" {
		t.Skip("Windows cannot send a catchable signal to another process")
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestASecondSignalKillsImmediately$")
	cmd.Env = append(os.Environ(), signalHelperEnv+"=1")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()

	lines := bufio.NewScanner(out)
	expect := func(want string) {
		t.Helper()
		if !lines.Scan() || lines.Text() != want {
			t.Fatalf("helper said %q, want %q", lines.Text(), want)
		}
	}
	expect("ready")
	cmd.Process.Signal(syscall.SIGTERM)
	expect("draining") // so the first signal asked, and did not kill

	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	// Repeated because the handler is released just after the context is
	// cancelled, and a signal landing in between is still swallowed.
	deadline := time.After(10 * time.Second)
	for {
		cmd.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-exited:
			if err == nil {
				t.Error("the helper exited cleanly; it should have been killed")
			}
			return
		case <-deadline:
			t.Fatal("still running after ten seconds of signals")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

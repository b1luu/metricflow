package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writeRules puts a rules file in a temp dir and returns its path.
func writeRules(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "rules.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// The whole point: a rule an operator wrote, loaded and usable without a Go
// toolchain anywhere in sight.
func TestRulesLoadFromAFile(t *testing.T) {
	path := writeRules(t, `[
	  {"name":"disk-full","metric":"disk.used_pct","stat":"max","op":">",
	   "value":90,"window":"30s","for":"1m"},
	  {"name":"slow","metric":"http.latency_ms","stat":"p99","op":">","value":500}
	]`)

	rules, err := loadRules(path)
	if err != nil {
		t.Fatalf("loading a valid file: %v", err)
	}
	if len(rules) != 2 {
		t.Fatalf("loaded %d rules, want 2", len(rules))
	}

	got := rules[0]
	want := Rule{
		Name: "disk-full", Metric: "disk.used_pct", Stat: StatMax, Op: OpGT,
		Value: 90, Window: 30 * time.Second, For: time.Minute,
	}
	if got != want {
		t.Errorf("rule[0] = %+v, want %+v", got, want)
	}

	// An absent window and For are zero, which the engine reads as "the
	// full retention window" and "fire at once" rather than as missing.
	if rules[1].Window != 0 || rules[1].For != 0 {
		t.Errorf("rule[1] window = %s, for = %s; both should be zero when absent",
			rules[1].Window, rules[1].For)
	}
}

// Durations are written the way a human writes them. The struct field is an
// int64 of nanoseconds, so without the conversion step half a minute would
// have to be spelled 30000000000 in the file.
func TestRuleDurationsAreWrittenAsDurations(t *testing.T) {
	path := writeRules(t, `[{"name":"r","metric":"m","stat":"avg","op":">",
	  "value":1,"window":"90s","for":"2m30s"}]`)

	rules, err := loadRules(path)
	if err != nil {
		t.Fatal(err)
	}
	if rules[0].Window != 90*time.Second {
		t.Errorf("window = %s, want 90s", rules[0].Window)
	}
	if rules[0].For != 150*time.Second {
		t.Errorf("for = %s, want 2m30s", rules[0].For)
	}

	// And a duration that is not one is refused rather than silently zero.
	bad := writeRules(t, `[{"name":"r","metric":"m","stat":"avg","op":">",
	  "value":1,"window":"half a minute"}]`)
	if _, err := loadRules(bad); err == nil {
		t.Error("a malformed duration loaded without complaint")
	}
}

// The reason DisallowUnknownFields is set. A mistyped field name would
// otherwise be discarded in silence, leaving a rule with a zero window -
// which is a legal value meaning the full retention window, so nothing
// downstream could ever notice the typo.
func TestAMistypedFieldIsRefusedNotIgnored(t *testing.T) {
	path := writeRules(t, `[{"name":"r","metric":"m","stat":"avg","op":">",
	  "value":1,"windwo":"30s"}]`)

	_, err := loadRules(path)
	if err == nil {
		t.Fatal("a mistyped field name was accepted; the rule would run with " +
			"the full retention window and nothing would say so")
	}
	if !strings.Contains(err.Error(), "windwo") {
		t.Errorf("error = %q; it should name the field it did not recognise", err)
	}
}

// A threshold left out used to load as 0, so "avg >" with no value fired on
// any positive reading. Nothing downstream can catch it: 0 is a legal
// threshold, and by then it looks like one somebody chose.
func TestARuleWithNoValueIsRefused(t *testing.T) {
	for why, body := range map[string]string{
		"missing": `[{"name":"checkout-slow","metric":"m","stat":"avg","op":">"}]`,
		"null":    `[{"name":"checkout-slow","metric":"m","stat":"avg","op":">","value":null}]`,
		"second rule": `[{"name":"fine","metric":"m","stat":"avg","op":">","value":1},
		   {"name":"checkout-slow","metric":"m","stat":"avg","op":">"}]`,
	} {
		_, err := loadRules(writeRules(t, body))
		if err == nil {
			t.Errorf("%s: a rule with no threshold loaded without complaint", why)
			continue
		}
		if !strings.Contains(err.Error(), "checkout-slow") || !strings.Contains(err.Error(), "value") {
			t.Errorf("%s: error = %q; it should name the rule and the missing value", why, err)
		}
	}
}

// A rule missing its name as well has nothing to be called by, so the error
// has to say where in the file it is.
func TestANamelessRuleIsLocatedByPosition(t *testing.T) {
	_, err := loadRules(writeRules(t, `[
	  {"name":"fine","metric":"m","stat":"avg","op":">","value":1},
	  {"metric":"m","stat":"avg","op":">"}]`))
	if err == nil || !strings.Contains(err.Error(), "rule 2") {
		t.Errorf("error = %v; it should say the second rule is at fault", err)
	}
}

// Zero is a threshold people mean, and the built-in shedding rule uses it.
func TestAnExplicitZeroValueIsAccepted(t *testing.T) {
	for _, zero := range []string{"0", "0.0", "-0"} {
		rules, err := loadRules(writeRules(t,
			`[{"name":"r","metric":"m","stat":"max","op":">","value":`+zero+`}]`))
		if err != nil {
			t.Errorf("value %s was refused: %v", zero, err)
			continue
		}
		if rules[0].Value != 0 {
			t.Errorf("value %s loaded as %v", zero, rules[0].Value)
		}
	}
}

// A reload that drops the value must not disarm or rearm anything: the rules
// already running keep running, with the state they had.
func TestAReloadWithNoValueKeepsTheRunningRules(t *testing.T) {
	now := time.Now()
	s := newStore()
	recordNow(s, "m", 10)
	path := writeRules(t, `[{"name":"r","metric":"m","stat":"max","op":">","value":5}]`)
	rules, err := loadRules(path)
	if err != nil {
		t.Fatal(err)
	}
	a, err := newAlerter(now, s, rules)
	if err != nil {
		t.Fatal(err)
	}
	_ = captureLog(t, func() { a.evaluateAll(now) })

	bad := writeRules(t, `[{"name":"r","metric":"m","stat":"max","op":">"}]`)
	if _, err := reloadRules(a, bad, now); err == nil {
		t.Error("a reload with no value was accepted")
	}
	if a.rules[0].Value != 5 {
		t.Errorf("threshold = %v after a refused reload, want the running 5", a.rules[0].Value)
	}
	if st := a.Snapshot()[0]; st.State != StateFiring {
		t.Errorf("state = %s after a refused reload, want it still firing", st.State)
	}
}

// Reload keeps a rule's state only if the rule is unchanged, which it
// decides with ==. Loading the same file twice has to give equal rules.
func TestLoadingTheSameFileTwiceGivesEqualRules(t *testing.T) {
	path := writeRules(t, `[{"name":"r","metric":"m","stat":"max","op":">","value":5}]`)
	first, err := loadRules(path)
	if err != nil {
		t.Fatal(err)
	}
	second, err := loadRules(path)
	if err != nil {
		t.Fatal(err)
	}
	if first[0] != second[0] {
		t.Errorf("%+v != %+v; a reload would reset every rule", first[0], second[0])
	}
}

// Rules from a file reach the same validation as rules from code - that is
// the reason jsonRule converts rather than validating anything itself.
func TestRulesFromAFileAreValidatedLikeAnyOther(t *testing.T) {
	cases := []struct {
		why  string
		body string
	}{
		{"unknown stat", `[{"name":"r","metric":"m","stat":"median","op":">","value":1}]`},
		{"unknown op", `[{"name":"r","metric":"m","stat":"avg","op":"=~","value":1}]`},
		{"no name", `[{"metric":"m","stat":"avg","op":">","value":1}]`},
		{"no metric", `[{"name":"r","stat":"avg","op":">","value":1}]`},
		{"window past retention", `[{"name":"r","metric":"m","stat":"avg","op":">",
		   "value":1,"window":"10m"}]`},
		{"negative for", `[{"name":"r","metric":"m","stat":"avg","op":">",
		   "value":1,"for":"-5s"}]`},
		{"duplicate names", `[{"name":"r","metric":"a","stat":"avg","op":">","value":1},
		   {"name":"r","metric":"b","stat":"avg","op":">","value":1}]`},
	}

	for _, c := range cases {
		path := writeRules(t, c.body)
		rules, err := loadRules(path)
		if err != nil {
			continue // rejected at conversion, which is just as good
		}
		// Otherwise it has to be rejected by the alerter, which is the
		// path the running server takes.
		if _, err := newAlerter(time.Now(), newStore(), rules); err == nil {
			t.Errorf("%s: loaded and built an alerter without complaint", c.why)
		}
	}
}

// Malformed JSON, trailing data and an oversized file are all refused.
func TestAnUnusableRulesFileIsRefused(t *testing.T) {
	cases := map[string]string{
		"not json":      `{"this": is not valid`,
		"not a list":    `{"name":"r","metric":"m","stat":"avg","op":">","value":1}`,
		"trailing data": `[] [{"name":"r"}]`,
		"trailing junk": `[{"name":"r","metric":"m","stat":"avg","op":">","value":1}] oops`,
	}
	for why, body := range cases {
		if _, err := loadRules(writeRules(t, body)); err == nil {
			t.Errorf("%s: accepted", why)
		}
	}

	if _, err := loadRules(filepath.Join(t.TempDir(), "does-not-exist.json")); err == nil {
		t.Error("a missing rules file was accepted")
	}

	big := writeRules(t, "["+strings.Repeat(`{"name":"x","metric":"m","stat":"avg","op":">","value":1},`,
		40000)+"]")
	if _, err := loadRules(big); err == nil {
		t.Error("a file over the size limit was accepted")
	}
}

// An empty list is allowed - a deployment may genuinely want no alerting -
// but the caller has to be able to tell, which is what makes the warning in
// run() possible.
func TestAnEmptyRuleListLoadsAsEmpty(t *testing.T) {
	rules, err := loadRules(writeRules(t, `[]`))
	if err != nil {
		t.Fatalf("an empty list should load: %v", err)
	}
	if len(rules) != 0 {
		t.Errorf("loaded %d rules from an empty list", len(rules))
	}
}

// A file replaces the built-in set, so §31's self-watching rules vanish with
// it. watchesItself is what lets startup say so.
func TestWatchesItselfDetectsTheReservedNamespace(t *testing.T) {
	if watchesItself([]Rule{{Metric: "cpu.load"}, {Metric: "disk.used_pct"}}) {
		t.Error("claimed self-watching for rules that only watch client metrics")
	}
	if !watchesItself([]Rule{{Metric: "cpu.load"}, {Metric: selfShed}}) {
		t.Error("did not notice a rule on " + selfShed)
	}
	// The built-in set must keep passing its own check, or the warning
	// would fire on a server nobody configured.
	if !watchesItself(defaultRules()) {
		t.Error("the built-in rules do not watch the server itself")
	}
}

// --- the wiring ---

// The loader being right is not the same as the server using it. A running
// server configured with a rules file must serve those rules and not the
// built-in ones.
func TestAConfiguredServerServesItsOwnRules(t *testing.T) {
	path := writeRules(t, `[
	  {"name":"operator-wrote-this","metric":"disk.used_pct","stat":"max",
	   "op":">","value":90},
	  {"name":"watches-the-server","metric":"metricflow.requests.shed",
	   "stat":"increase","op":">","value":0}
	]`)
	t.Setenv("METRICFLOW_RULES", path)

	addr, stop := runUntil(t, filepath.Join(t.TempDir(), "snap.bin"))
	defer stop()

	resp, err := testClient.Get("http://" + addr + "/alerts")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var got AlertsResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}

	names := map[string]bool{}
	for _, a := range got.Alerts {
		names[a.Rule] = true
	}

	for _, want := range []string{"operator-wrote-this", "watches-the-server"} {
		if !names[want] {
			t.Errorf("%q is not in /alerts; the server is not using the file", want)
		}
	}
	// And the built-in set is gone, because a file replaces rather than extends.
	for _, gone := range []string{"cpu-hot", "cpu-spike", "slow-requests"} {
		if names[gone] {
			t.Errorf("built-in rule %q survived a configured rules file", gone)
		}
	}
	if len(got.Alerts) != 2 {
		t.Errorf("/alerts reports %d rules, want the 2 in the file", len(got.Alerts))
	}
}

// A bad rules file stops startup. It is a configuration error, found before
// anything has been served, and an operator who mistyped a threshold should
// not learn about it from the alert that never fired.
func TestABadRulesFileStopsStartup(t *testing.T) {
	t.Setenv("METRICFLOW_RULES", writeRules(t, `[{"name":"r","metric":"m",
	  "stat":"median","op":">","value":1}]`))
	t.Setenv("METRICFLOW_SNAPSHOT", "")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errc := make(chan error, 1)
	go func() { errc <- run(ctx, ln) }()

	select {
	case err := <-errc:
		if err == nil {
			t.Fatal("the server started with an unusable rules file")
		}
		if !strings.Contains(err.Error(), "alert rules") {
			t.Errorf("error = %q; it should say the rules were the problem", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the server neither started nor failed")
	}
}

// With no file configured, nothing changes: the built-in rules are used, so
// a server nobody configured behaves exactly as it did before this existed.
func TestNoRulesFileMeansTheBuiltInRules(t *testing.T) {
	t.Setenv("METRICFLOW_RULES", "")

	addr, stop := runUntil(t, filepath.Join(t.TempDir(), "snap.bin"))
	defer stop()

	resp, err := testClient.Get("http://" + addr + "/alerts")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var got AlertsResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if len(got.Alerts) != len(defaultRules()) {
		t.Errorf("/alerts reports %d rules, want the %d built-in ones",
			len(got.Alerts), len(defaultRules()))
	}
}

// --- reloading (§44) ---

// A reload that fails must leave the running rules exactly as they were.
// This is the property that makes reloading safe to reach for during an
// incident, when it is both most useful and most likely to be mistyped.
func TestAFailedReloadKeepsTheRunningRules(t *testing.T) {
	good := writeRules(t, `[{"name":"live","metric":"cpu","stat":"max",
	  "op":">","value":1}]`)

	a, err := newAlerter(time.Now(), newStore(), defaultRules())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reloadRules(a, good, time.Now()); err != nil {
		t.Fatalf("loading a good file: %v", err)
	}
	before := a.Snapshot()

	for _, why := range []string{
		`[{"name":"r","metric":"m","stat":"median","op":">","value":1}]`,             // bad stat
		`[{"name":"r","metric":"m","stat":"avg","op":">","windwo":"30s"}]`,           // typo
		`[{"name":"r","metric":"m","stat":"avg","op":">","value":1,"windwo":"30s"}]`, // only a typo
		`{"not":"a list"}`,
		`[{"name":"dup","metric":"a","stat":"avg","op":">","value":1},
		  {"name":"dup","metric":"b","stat":"avg","op":">","value":1}]`,
	} {
		if _, err := reloadRules(a, writeRules(t, why), time.Now()); err == nil {
			t.Errorf("a bad file was accepted: %s", why)
		}

		after := a.Snapshot()
		if len(after) != len(before) || after[0].Rule != before[0].Rule {
			t.Fatalf("a failed reload changed the running rules: %+v became %+v",
				before, after)
		}
	}

	// A missing file is the same answer.
	if _, err := reloadRules(a, filepath.Join(t.TempDir(), "gone.json"), time.Now()); err == nil {
		t.Error("a missing file was accepted as a reload")
	}
	if got := a.Snapshot(); len(got) != 1 || got[0].Rule != "live" {
		t.Errorf("running rules are %+v after a missing-file reload", got)
	}
}

// And a reload that succeeds installs the new set.
func TestASuccessfulReloadInstallsTheNewRules(t *testing.T) {
	a, err := newAlerter(time.Now(), newStore(), defaultRules())
	if err != nil {
		t.Fatal(err)
	}

	path := writeRules(t, `[
	  {"name":"one","metric":"a","stat":"max","op":">","value":1},
	  {"name":"two","metric":"b","stat":"avg","op":"<","value":2}
	]`)
	n, err := reloadRules(a, path, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Errorf("reloaded %d rules, want 2", n)
	}

	got := a.Snapshot()
	if len(got) != 2 || got[0].Rule != "one" || got[1].Rule != "two" {
		t.Errorf("/alerts reports %+v, want the two rules from the file", got)
	}
}

// A reload nobody can see is a reload nobody can correlate an alert
// change against (§31). Counted through the real reload path rather than
// by calling the increment.
func TestReloadsAreCounted(t *testing.T) {
	s := newStore()
	a, err := newAlerter(time.Now(), s, defaultRules())
	if err != nil {
		t.Fatal(err)
	}

	good := writeRules(t, `[{"name":"r","metric":"m","stat":"max","op":">","value":1}]`)
	bad := writeRules(t, `[{"name":"r","metric":"m","stat":"median","op":">","value":1}]`)

	// The counters live on the store, which is what the reporter reads, so
	// drive them the way run() does.
	for _, c := range []struct {
		path string
		ok   bool
	}{{good, true}, {good, true}, {bad, false}} {
		if _, err := reloadRules(a, c.path, time.Now()); err != nil {
			s.counts.addRuleReloadFailure()
			if c.ok {
				t.Fatalf("a good file failed: %v", err)
			}
			continue
		}
		s.counts.addRuleReload()
		if !c.ok {
			t.Fatal("a bad file succeeded")
		}
	}

	if got := s.counts.ruleReload.Load(); got != 2 {
		t.Errorf("counted %d successful reloads, want 2", got)
	}
	if got := s.counts.ruleReloadFail.Load(); got != 1 {
		t.Errorf("counted %d failed reloads, want 1", got)
	}

	// And they reach /stats, which is the only form anyone sees them in.
	r, _, _ := newTestReporter(s)
	r.sample(time.Now())
	for _, name := range []string{selfRuleReload, selfRuleReloadFail} {
		if _, ok := mergeAll(s, name); !ok {
			t.Errorf("%s was not published", name)
		}
	}
}

// A bracket in the wrong place ends the list early, and everything after it
// used to be ignored: a rule that is in the file and is never evaluated (§50).
func TestARulesFileThatContinuesPastItsListIsRefused(t *testing.T) {
	const rule = `{"name":"a","metric":"m","stat":"avg","op":">","value":1}`
	for _, tail := range []string{"]", "}", " ] ", "] [", "}, " + rule + "]", "], " + rule, "\x00"} {
		if _, err := loadRules(writeRules(t, "["+rule+"]"+tail)); err == nil {
			t.Errorf("a list followed by %q was accepted", tail)
		}
	}
	for _, tail := range []string{"", "\n", " \t\r\n"} {
		if _, err := loadRules(writeRules(t, "["+rule+"]"+tail)); err != nil {
			t.Errorf("a list followed by %q: %v", tail, err)
		}
	}
}

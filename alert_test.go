package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

// captureLog redirects the standard logger for the duration of fn.
func captureLog(t *testing.T, fn func()) string {
	t.Helper()
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)
	fn()
	return buf.String()
}

// sample is the aggregate used across the stat tests:
// avg = 10/4 = 2.5, max = 6, min = 1, count = 4.
var sample = Agg{Count: 4, Sum: 10, Min: 1, Max: 6}

func TestRuleStatValue(t *testing.T) {
	cases := []struct {
		stat Stat
		want float64
	}{
		{StatAvg, 2.5},
		{StatMax, 6},
		{StatMin, 1},
		{StatCount, 4},
	}
	for _, c := range cases {
		r := Rule{Stat: c.stat}
		if got := r.statValue(sample); got != c.want {
			t.Errorf("stat %q = %v, want %v", c.stat, got, c.want)
		}
	}

	// Unreachable for a validated rule, but must degrade quietly rather
	// than panic if one ever slips through.
	if got := (Rule{Stat: "median"}).statValue(sample); got != 0 {
		t.Errorf("unknown stat = %v, want 0", got)
	}
}

// Every operator, checked on both sides of the threshold and exactly on it -
// the boundary is where >= and > actually differ.
func TestRuleBreached(t *testing.T) {
	cases := []struct {
		op    Op
		v     float64
		want  bool
		label string
	}{
		{OpGT, 6, true, "above"},
		{OpGT, 5, false, "equal"},
		{OpGT, 4, false, "below"},

		{OpGTE, 6, true, "above"},
		{OpGTE, 5, true, "equal"},
		{OpGTE, 4, false, "below"},

		{OpLT, 4, true, "below"},
		{OpLT, 5, false, "equal"},
		{OpLT, 6, false, "above"},

		{OpLTE, 4, true, "below"},
		{OpLTE, 5, true, "equal"},
		{OpLTE, 6, false, "above"},
	}
	for _, c := range cases {
		r := Rule{Op: c.op, Value: 5}
		if got := r.breached(c.v); got != c.want {
			t.Errorf("%v %s 5 (%s) = %v, want %v", c.v, c.op, c.label, got, c.want)
		}
	}

	// Same defensive path: an unknown op never fires rather than panicking.
	if (Rule{Op: "~", Value: 5}).breached(99) {
		t.Error("unknown op breached = true, want false")
	}
}

func TestEvaluate(t *testing.T) {
	cases := []struct {
		name      string
		rule      Rule
		agg       Agg
		ok        bool
		wantState State
		wantValue float64
	}{
		{
			name: "avg over threshold fires",
			rule: Rule{Stat: StatAvg, Op: OpGT, Value: 2},
			agg:  sample, ok: true,
			wantState: StateFiring, wantValue: 2.5,
		},
		{
			name: "avg under threshold is ok",
			rule: Rule{Stat: StatAvg, Op: OpGT, Value: 3},
			agg:  sample, ok: true,
			wantState: StateOK, wantValue: 2.5,
		},
		{
			name: "max spots a spike the avg hides",
			rule: Rule{Stat: StatMax, Op: OpGT, Value: 5},
			agg:  sample, ok: true,
			wantState: StateFiring, wantValue: 6,
		},
		{
			name: "count below threshold fires (metric gone quiet)",
			rule: Rule{Stat: StatCount, Op: OpLT, Value: 10},
			agg:  sample, ok: true,
			wantState: StateFiring, wantValue: 4,
		},
		{
			name: "min under threshold fires",
			rule: Rule{Stat: StatMin, Op: OpLT, Value: 2},
			agg:  sample, ok: true,
			wantState: StateFiring, wantValue: 1,
		},
		{
			name: "no bucket in window is nodata, not ok",
			rule: Rule{Stat: StatAvg, Op: OpGT, Value: 2},
			agg:  Agg{}, ok: false,
			wantState: StateNoData, wantValue: 0,
		},
		{
			// Guards the avg divide-by-zero: an empty Agg must never be
			// compared, even if the caller says ok.
			name: "zero count is nodata even when ok",
			rule: Rule{Stat: StatAvg, Op: OpGT, Value: 2},
			agg:  Agg{}, ok: true,
			wantState: StateNoData, wantValue: 0,
		},
		{
			name: "threshold exactly met is ok under >",
			rule: Rule{Stat: StatMax, Op: OpGT, Value: 6},
			agg:  sample, ok: true,
			wantState: StateOK, wantValue: 6,
		},
		{
			name: "threshold exactly met fires under >=",
			rule: Rule{Stat: StatMax, Op: OpGTE, Value: 6},
			agg:  sample, ok: true,
			wantState: StateFiring, wantValue: 6,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			state, value := evaluate(c.rule, c.agg, c.ok)
			if state != c.wantState {
				t.Errorf("state = %q, want %q", state, c.wantState)
			}
			if value != c.wantValue {
				t.Errorf("value = %v, want %v", value, c.wantValue)
			}
		})
	}
}

func TestRuleLookback(t *testing.T) {
	if got := (Rule{}).lookback(); got != window {
		t.Errorf("zero Window = %s, want the default %s", got, window)
	}
	if got := (Rule{Window: 30 * time.Second}).lookback(); got != 30*time.Second {
		t.Errorf("explicit Window = %s, want 30s", got)
	}
}

func TestRuleValidate(t *testing.T) {
	valid := Rule{Name: "hot cpu", Metric: "cpu.load", Stat: StatAvg, Op: OpGT, Value: 0.9}

	if err := valid.Validate(); err != nil {
		t.Fatalf("valid rule rejected: %v", err)
	}
	// A zero Window is valid - it means "use the default".
	if err := (Rule{Name: "n", Metric: "m", Stat: StatMax, Op: OpLTE}).Validate(); err != nil {
		t.Errorf("zero Window rejected: %v", err)
	}
	// The full retention window is the boundary, and is allowed.
	edge := valid
	edge.Window = window
	if err := edge.Validate(); err != nil {
		t.Errorf("Window == retention rejected: %v", err)
	}

	bad := []struct {
		name    string
		mutate  func(*Rule)
		wantMsg string
	}{
		{"no name", func(r *Rule) { r.Name = "" }, "name is required"},
		{"no metric", func(r *Rule) { r.Metric = "" }, "metric is required"},
		{"unknown stat", func(r *Rule) { r.Stat = "median" }, "unknown stat"},
		{"unknown op", func(r *Rule) { r.Op = "~" }, "unknown op"},
		{"negative window", func(r *Rule) { r.Window = -time.Second }, "window"},
		{"window past retention", func(r *Rule) { r.Window = window + time.Second }, "window"},
		{"negative for", func(r *Rule) { r.For = -time.Second }, "for"},
	}
	for _, c := range bad {
		t.Run(c.name, func(t *testing.T) {
			r := valid
			c.mutate(&r)
			err := r.Validate()
			if err == nil {
				t.Fatalf("Validate() = nil, want an error")
			}
			if !strings.Contains(err.Error(), c.wantMsg) {
				t.Errorf("error = %q, want it to mention %q", err, c.wantMsg)
			}
		})
	}
}

// --- Alerter: construction ---

func TestNewAlerterRejectsInvalidRule(t *testing.T) {
	_, err := newAlerter(time.Now(), newStore(), []Rule{
		{Name: "bad", Metric: "cpu.load", Stat: "median", Op: OpGT},
	})
	if err == nil {
		t.Fatal("newAlerter accepted an invalid rule")
	}
	if !strings.Contains(err.Error(), "unknown stat") {
		t.Errorf("error = %q, want it to mention the bad stat", err)
	}
}

// Rule name keys the state map, so duplicates must fail loudly rather than
// let two rules quietly share one state.
func TestNewAlerterRejectsDuplicateName(t *testing.T) {
	_, err := newAlerter(time.Now(), newStore(), []Rule{
		{Name: "dupe", Metric: "a", Stat: StatAvg, Op: OpGT, Value: 1},
		{Name: "dupe", Metric: "b", Stat: StatMax, Op: OpLT, Value: 2},
	})
	if err == nil {
		t.Fatal("newAlerter accepted duplicate rule names")
	}
	if !strings.Contains(err.Error(), "duplicate") {
		t.Errorf("error = %q, want it to mention the duplicate", err)
	}
}

// Every rule has a state before the first tick, and it is nodata - nothing
// has been observed yet, which is the truthful answer.
func TestNewAlerterSeedsNoData(t *testing.T) {
	now := time.Now()
	a, err := newAlerter(now, newStore(), []Rule{
		{Name: "hot", Metric: "cpu.load", Stat: StatAvg, Op: OpGT, Value: 5},
	})
	if err != nil {
		t.Fatal(err)
	}

	got := a.Snapshot()
	if len(got) != 1 {
		t.Fatalf("Snapshot() has %d entries, want 1", len(got))
	}
	if got[0].State != StateNoData {
		t.Errorf("initial State = %q, want %q", got[0].State, StateNoData)
	}
	if !got[0].Since.Equal(now) {
		t.Errorf("initial Since = %v, want %v", got[0].Since, now)
	}
	if got[0].Metric != "cpu.load" {
		t.Errorf("Metric = %q, want cpu.load", got[0].Metric)
	}
}

// --- Alerter: the state machine ---

// Walks every transition edge and pins the two timing rules: Since moves
// only when the state changes, Value refreshes on every evaluation.
func TestAlerterTransitions(t *testing.T) {
	s := newStore()
	t0 := time.Now()

	a, err := newAlerter(t0, s, []Rule{
		{Name: "hot", Metric: "cpu.load", Stat: StatAvg, Op: OpGT, Value: 5},
	})
	if err != nil {
		t.Fatal(err)
	}

	set := func(buckets map[int64]*Agg) { setSeries(s, "cpu.load", buckets) }
	check := func(step string, at time.Time, wantState State, wantValue float64, wantSince time.Time) {
		t.Helper()
		a.evaluateAll(at)
		st := a.Snapshot()[0]
		if st.State != wantState {
			t.Errorf("%s: State = %q, want %q", step, st.State, wantState)
		}
		if st.Value != wantValue {
			t.Errorf("%s: Value = %v, want %v", step, st.Value, wantValue)
		}
		if !st.Since.Equal(wantSince) {
			t.Errorf("%s: Since = %v, want %v", step, st.Since, wantSince)
		}
	}

	// Empty store: still nodata, so Since must not move off construction time.
	check("empty store", t0.Add(1*time.Second), StateNoData, 0, t0)

	// avg 2 -> under the threshold.
	set(map[int64]*Agg{bucketAt(0): {Count: 1, Sum: 2, Min: 2, Max: 2}})
	t2 := t0.Add(2 * time.Second)
	check("nodata -> ok", t2, StateOK, 2, t2)

	// Same data again: no transition, so Since holds at t2.
	check("ok holds", t0.Add(3*time.Second), StateOK, 2, t2)

	// avg (2+20)/2 = 11 -> over the threshold.
	set(map[int64]*Agg{
		bucketAt(0):                {Count: 1, Sum: 2, Min: 2, Max: 2},
		bucketAt(10 * time.Second): {Count: 1, Sum: 20, Min: 20, Max: 20},
	})
	t4 := t0.Add(4 * time.Second)
	check("ok -> firing", t4, StateFiring, 11, t4)

	// Back under the threshold.
	set(map[int64]*Agg{bucketAt(0): {Count: 1, Sum: 1, Min: 1, Max: 1}})
	t5 := t0.Add(5 * time.Second)
	check("firing -> ok", t5, StateOK, 1, t5)

	// Metric goes silent entirely.
	set(nil)
	t6 := t0.Add(6 * time.Second)
	check("ok -> nodata", t6, StateNoData, 0, t6)
}

// Each rule carries its own window, so two rules on the same metric can
// legitimately disagree - which is why the alerter reads per rule rather
// than taking one shared snapshot.
func TestAlerterRespectsPerRuleWindow(t *testing.T) {
	s := newStore()
	seedBucket(s, "cpu.load", bucketAt(0), &Agg{Count: 1, Sum: 1, Min: 1, Max: 1})
	seedBucket(s, "cpu.load", bucketAt(40*time.Second), &Agg{Count: 1, Sum: 1, Min: 1, Max: 1})

	a, err := newAlerter(time.Now(), s, []Rule{
		{Name: "wide", Metric: "cpu.load", Stat: StatCount, Op: OpGT, Value: 1}, // default 60s
		{Name: "narrow", Metric: "cpu.load", Stat: StatCount, Op: OpGT, Value: 1, Window: 20 * time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}

	a.evaluateAll(time.Now())

	byName := map[string]AlertState{}
	for _, st := range a.Snapshot() {
		byName[st.Rule] = st
	}
	if got := byName["wide"]; got.State != StateFiring || got.Value != 2 {
		t.Errorf("wide (60s): %+v, want firing with count 2", got)
	}
	if got := byName["narrow"]; got.State != StateOK || got.Value != 1 {
		t.Errorf("narrow (20s): %+v, want ok with count 1 (older bucket excluded)", got)
	}
}

// --- Alerter: logging and snapshots ---

// Steady state is silent: a firing rule logs once, not on every tick.
func TestAlerterLogsOnlyOnTransition(t *testing.T) {
	s := newStore()
	seedBucket(s, "cpu.load", bucketAt(0), &Agg{Count: 1, Sum: 9, Min: 9, Max: 9})

	a, err := newAlerter(time.Now(), s, []Rule{
		{Name: "hot", Metric: "cpu.load", Stat: StatAvg, Op: OpGT, Value: 5},
	})
	if err != nil {
		t.Fatal(err)
	}

	first := captureLog(t, func() { a.evaluateAll(time.Now()) })
	if !strings.Contains(first, "firing") || !strings.Contains(first, "hot") {
		t.Errorf("transition log = %q, want it to name the rule and the new state", first)
	}

	again := captureLog(t, func() { a.evaluateAll(time.Now()) })
	if again != "" {
		t.Errorf("unchanged state logged %q, want silence", again)
	}
}

func TestAlerterSnapshotIsSortedAndCopied(t *testing.T) {
	a, err := newAlerter(time.Now(), newStore(), []Rule{
		{Name: "zeta", Metric: "m", Stat: StatAvg, Op: OpGT, Value: 1},
		{Name: "alpha", Metric: "m", Stat: StatAvg, Op: OpGT, Value: 1},
	})
	if err != nil {
		t.Fatal(err)
	}

	got := a.Snapshot()
	if len(got) != 2 || got[0].Rule != "alpha" || got[1].Rule != "zeta" {
		t.Fatalf("Snapshot() = %+v, want alpha then zeta", got)
	}

	// Mutating the copy must not reach the alerter's own state.
	got[0].State = StateFiring
	if a.Snapshot()[0].State == StateFiring {
		t.Error("Snapshot() handed out a live pointer, not a copy")
	}
}

// --- Alerter: the ticker loop ---

func TestAlerterRunStopsOnContextCancel(t *testing.T) {
	a, err := newAlerter(time.Now(), newStore(), nil)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); a.Run(ctx, time.Hour) }()

	cancel() // must not wait for the (one hour) tick

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after context cancel")
	}
}

// The ticker actually drives evaluateAll - not just starts and stops.
// A millisecond interval keeps it fast; evaluateAll itself is tested
// directly elsewhere.
func TestAlerterRunEvaluatesOnTick(t *testing.T) {
	s := newStore()
	seedBucket(s, "cpu.load", bucketAt(0), &Agg{Count: 1, Sum: 9, Min: 9, Max: 9})

	a, err := newAlerter(time.Now(), s, []Rule{
		{Name: "hot", Metric: "cpu.load", Stat: StatAvg, Op: OpGT, Value: 5},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); a.Run(ctx, time.Millisecond) }()
	// Stop the loop and wait for it, so no goroutine outlives this test.
	defer func() { cancel(); <-done }()

	deadline := time.After(3 * time.Second)
	for {
		if a.Snapshot()[0].State == StateFiring {
			return // the ticker evaluated
		}
		select {
		case <-deadline:
			t.Fatalf("rule never fired; state = %+v", a.Snapshot()[0])
		case <-time.After(time.Millisecond):
		}
	}
}

// The rules this program actually ships with must load. Catches a typo in
// defaultRules at test time instead of at startup.
func TestDefaultRulesAreValid(t *testing.T) {
	rules := defaultRules()
	if len(rules) == 0 {
		t.Fatal("defaultRules() is empty")
	}
	if _, err := newAlerter(time.Now(), newStore(), rules); err != nil {
		t.Fatalf("defaultRules() rejected: %v", err)
	}
}

// --- GET /alerts ---

// getAlerts calls handleAlerts and decodes the response.
func getAlerts(t *testing.T, a *Alerter) AlertsResponse {
	t.Helper()
	rec := httptest.NewRecorder()
	a.handleAlerts(rec, httptest.NewRequest(http.MethodGet, "/alerts", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var resp AlertsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid JSON: %v (body %q)", err, rec.Body.String())
	}
	return resp
}

func TestAlertsHandlerReportsState(t *testing.T) {
	s := newStore()
	seedBucket(s, "cpu.load", bucketAt(0), &Agg{Count: 1, Sum: 9, Min: 9, Max: 9})

	now := time.Now()
	a, err := newAlerter(now, s, []Rule{
		{Name: "hot", Metric: "cpu.load", Stat: StatAvg, Op: OpGT, Value: 5},
		{Name: "quiet", Metric: "nothing.here", Stat: StatAvg, Op: OpGT, Value: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	a.evaluateAll(now)

	got := getAlerts(t, a)
	if len(got.Alerts) != 2 {
		t.Fatalf("got %d alerts, want 2", len(got.Alerts))
	}

	// Snapshot orders by rule name, so "hot" precedes "quiet".
	hot := got.Alerts[0]
	if hot.Rule != "hot" || hot.Metric != "cpu.load" {
		t.Errorf("first alert = %+v, want the hot rule", hot)
	}
	if hot.State != StateFiring || hot.Value != 9 {
		t.Errorf("hot = %+v, want firing with value 9", hot)
	}
	if hot.Since.IsZero() {
		t.Error("hot.Since is zero, want the transition time")
	}

	// A rule whose metric has never reported is nodata, not ok.
	if quiet := got.Alerts[1]; quiet.State != StateNoData {
		t.Errorf("quiet = %+v, want %q", quiet, StateNoData)
	}
}

// No rules must encode as [] rather than null, so clients can range over it
// without a nil check.
func TestAlertsHandlerEmptyEncodesAsArray(t *testing.T) {
	a, err := newAlerter(time.Now(), newStore(), nil)
	if err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	a.handleAlerts(rec, httptest.NewRequest(http.MethodGet, "/alerts", nil))

	// The property is that an empty rule set encodes as [] and not null,
	// so a client ranging over it does not have to special-case nothing.
	// Asserting the whole body instead would break every time a field is
	// added, which is what it did when §46 added the three bounding ones.
	body := strings.TrimSpace(rec.Body.String())
	if !strings.Contains(body, `"alerts":[]`) {
		t.Errorf("body = %s, want an empty array for alerts", body)
	}
	if strings.Contains(body, `"alerts":null`) {
		t.Errorf("body = %s, want [] rather than null", body)
	}
}

// --- For duration / flap suppression ---

func TestApplyFor(t *testing.T) {
	base := time.Now()
	withFor := Rule{For: 30 * time.Second}
	noFor := Rule{}

	cases := []struct {
		name    string
		rule    Rule
		now     time.Time
		current State
		since   time.Time
		want    State // the instantaneous verdict from evaluate
		expect  State
	}{
		// For == 0 passes everything straight through: existing behaviour.
		{"no For fires at once", noFor, base, StateOK, base, StateFiring, StateFiring},
		{"no For stays ok", noFor, base, StateOK, base, StateOK, StateOK},

		// Non-breaches are never held back, whatever For says.
		{"ok is never pending", withFor, base, StateFiring, base, StateOK, StateOK},
		{"nodata is never pending", withFor, base, StatePending, base, StateNoData, StateNoData},

		// A fresh breach waits.
		{"breach from ok starts pending", withFor, base, StateOK, base, StateFiring, StatePending},
		{"breach from nodata starts pending", withFor, base, StateNoData, base, StateFiring, StatePending},

		// Pending is promoted only once For has elapsed.
		{"pending before For holds", withFor, base.Add(29 * time.Second), StatePending, base, StateFiring, StatePending},
		{"pending exactly at For promotes", withFor, base.Add(30 * time.Second), StatePending, base, StateFiring, StateFiring},
		{"pending past For promotes", withFor, base.Add(31 * time.Second), StatePending, base, StateFiring, StateFiring},

		// Once firing, For is spent - it must not re-enter pending.
		{"firing stays firing", withFor, base.Add(time.Hour), StateFiring, base, StateFiring, StateFiring},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := applyFor(c.rule, c.now, c.current, c.since, c.want); got != c.expect {
				t.Errorf("applyFor = %q, want %q", got, c.expect)
			}
		})
	}
}

// The ticker does not land exactly every interval, so a breach that has held
// for two checks can read as 19.999s. That has to satisfy for: 20s, and it
// must not turn into rounding: a rule that needs the next check still waits.
func TestForToleratesTickerJitter(t *testing.T) {
	cases := []struct {
		hold, held time.Duration
		want       State
	}{
		// Jitter, in either direction.
		{20 * time.Second, 20*time.Second - time.Millisecond, StateFiring},
		{20 * time.Second, 20*time.Second - time.Nanosecond, StateFiring},
		{20 * time.Second, 20 * time.Second, StateFiring},
		{20 * time.Second, 20*time.Second + time.Millisecond, StateFiring},
		{5 * time.Minute, 5*time.Minute - time.Millisecond, StateFiring},

		// Past what jitter explains. The edge itself is not enough.
		{20 * time.Second, 18900 * time.Millisecond, StatePending},
		{20 * time.Second, 19 * time.Second, StatePending},
		{30 * time.Second, 29 * time.Second, StatePending},
		{5 * time.Minute, 5*time.Minute - time.Second, StatePending},

		{20 * time.Second, 19901 * time.Millisecond, StateFiring},
		{20 * time.Second, 19900 * time.Millisecond, StatePending},

		// Between two checks: wait for the later one, however close the
		// earlier one came.
		{20500 * time.Millisecond, 20*time.Second + time.Millisecond, StatePending},
		{21 * time.Second, 20*time.Second + 5*time.Millisecond, StatePending},
		{21 * time.Second, 30*time.Second - 5*time.Millisecond, StateFiring},
		{25 * time.Second, 20 * time.Second, StatePending},
		{25 * time.Second, 20*time.Second + time.Millisecond, StatePending},
		{25 * time.Second, 30*time.Second - time.Millisecond, StateFiring},

		// A short for keeps most of itself: a tenth, not a whole second.
		{time.Second, 950 * time.Millisecond, StateFiring},
		{time.Second, 900 * time.Millisecond, StatePending},
		{time.Second, 500 * time.Millisecond, StatePending},
		{time.Nanosecond, 0, StatePending},
	}
	base := time.Now()
	for _, c := range cases {
		got := applyFor(Rule{For: c.hold}, base.Add(c.held), StatePending, base, StateFiring)
		if got != c.want {
			t.Errorf("for %s, held %s: %s, want %s", c.hold, c.held, got, c.want)
		}
	}
}

// The same through the alerter: a metric breaching throughout, checked by a
// ticker that wanders by a few milliseconds, fires on the check for asks for.
func TestAJitteryTickerDoesNotDelayFiring(t *testing.T) {
	// 3s into a bucket, so the jitter never moves a check across a boundary.
	t0 := time.Unix(1_800_000_003, 0)

	for _, jitter := range [][3]time.Duration{
		{0, 0, 0},
		{2 * time.Millisecond, 0, -2 * time.Millisecond},
		{5 * time.Millisecond, -5 * time.Millisecond, time.Millisecond},
	} {
		s := newStore()
		a, err := newAlerter(t0, s, []Rule{{Name: "hot", Metric: "m", Stat: StatAvg,
			Op: OpGT, Value: 5, For: 20 * time.Second}})
		if err != nil {
			t.Fatal(err)
		}

		var got []State
		_ = captureLog(t, func() {
			for i, j := range jitter {
				check := t0.Add(time.Duration(i)*evalInterval + j)
				for back := 9; back >= 0; back-- {
					at := check.Add(-time.Duration(back) * time.Second)
					if err := s.record(at, Event{Name: "m", Value: 9, TS: at.UnixMilli()}); err != nil {
						t.Fatal(err)
					}
				}
				a.evaluateAll(check)
				got = append(got, a.Snapshot()[0].State)
			}
		})
		want := []State{StatePending, StatePending, StateFiring}
		if !slices.Equal(got, want) {
			t.Errorf("jitter %v: %v, want %v", jitter, got, want)
		}
	}
}

func TestAnnounce(t *testing.T) {
	cases := []struct {
		from, to State
		want     bool
	}{
		{StateOK, StatePending, false},     // a breach starting says nothing
		{StateNoData, StatePending, false}, //
		{StatePending, StateOK, false},     // the flap we exist to suppress
		{StatePending, StateNoData, false}, // accepted consequence
		{StatePending, StateFiring, true},  // the promotion must be heard
		{StateOK, StateFiring, true},       // For == 0 path
		{StateFiring, StateOK, true},       // resolved
		{StateFiring, StateNoData, true},   // resolved into silence
		{StateOK, StateNoData, true},       // unchanged from before For existed
	}
	for _, c := range cases {
		if got := announce(c.from, c.to); got != c.want {
			t.Errorf("announce(%q, %q) = %v, want %v", c.from, c.to, got, c.want)
		}
	}
}

// End to end through the alerter: a breach sits in pending, gets promoted
// once For elapses, and only the promotion is announced.
//
// Each check gets a fresh sample. This used to record one and expect it to
// fire 40s later, which is a blip rather than a breach that held (§51).
func TestAlerterHoldsPendingUntilFor(t *testing.T) {
	s := newStore()
	breach := func(at time.Time) {
		if err := s.record(at, Event{Name: "cpu.load", Value: 9, TS: at.UnixMilli()}); err != nil {
			t.Fatal(err)
		}
	}

	t0 := time.Now()
	a, err := newAlerter(t0, s, []Rule{
		{Name: "hot", Metric: "cpu.load", Stat: StatAvg, Op: OpGT, Value: 5, For: 30 * time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}

	// First breach: pending, and silent.
	breach(t0.Add(time.Second))
	quiet := captureLog(t, func() { a.evaluateAll(t0.Add(time.Second)) })
	if st := a.Snapshot()[0]; st.State != StatePending {
		t.Fatalf("State = %q, want %q", st.State, StatePending)
	}
	if quiet != "" {
		t.Errorf("entering pending logged %q, want silence", quiet)
	}

	// Still breaching but not long enough: no change, still silent.
	breach(t0.Add(20 * time.Second))
	a.evaluateAll(t0.Add(20 * time.Second))
	if st := a.Snapshot()[0]; st.State != StatePending {
		t.Errorf("State = %q, want it still %q", st.State, StatePending)
	}

	// Past For: promoted, and announced.
	breach(t0.Add(40 * time.Second))
	loud := captureLog(t, func() { a.evaluateAll(t0.Add(40 * time.Second)) })
	if st := a.Snapshot()[0]; st.State != StateFiring {
		t.Fatalf("State = %q, want %q", st.State, StateFiring)
	}
	if !strings.Contains(loud, "firing") {
		t.Errorf("promotion logged %q, want a firing line", loud)
	}
}

// The flap this feature exists to suppress: breach, recover, breach,
// recover - all inside For - must produce no notification at all.
func TestAlerterSuppressesFlapping(t *testing.T) {
	s := newStore()
	t0 := time.Now()

	a, err := newAlerter(t0, s, []Rule{
		{Name: "hot", Metric: "cpu.load", Stat: StatAvg, Op: OpGT, Value: 5, For: time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}

	setAvg := func(v float64) {
		setSeries(s, "cpu.load", map[int64]*Agg{bucketAt(0): {Count: 1, Sum: v, Min: v, Max: v}})
	}

	out := captureLog(t, func() {
		for i, v := range []float64{9, 1, 9, 1} { // over, under, over, under
			setAvg(v)
			a.evaluateAll(t0.Add(time.Duration(i+1) * time.Second))
		}
	})

	if out != "" {
		t.Errorf("flapping logged %q, want silence", out)
	}
	if st := a.Snapshot()[0]; st.State != StateOK {
		t.Errorf("final State = %q, want %q", st.State, StateOK)
	}
}

// --- replacing the rule set (§44) ---

// The mechanism: a running alerter takes a new set, and both /alerts and
// evaluation follow it.
func TestSetRulesReplacesTheRuleSet(t *testing.T) {
	s := newStore()
	a, err := newAlerter(time.Now(), s, []Rule{
		{Name: "old", Metric: "a", Stat: StatMax, Op: OpGT, Value: 1},
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := a.SetRules(time.Now(), []Rule{
		{Name: "new", Metric: "b", Stat: StatAvg, Op: OpLT, Value: 5},
	}); err != nil {
		t.Fatalf("replacing a valid rule set: %v", err)
	}

	got := a.Snapshot()
	if len(got) != 1 || got[0].Rule != "new" {
		t.Fatalf("/alerts reports %+v, want only the new rule", got)
	}

	// And the new rule is the one evaluated, which Snapshot alone does not
	// prove.
	recordNow(s, "b", 1) // below 5, so the new rule should fire
	a.evaluateAll(time.Now())
	if st := a.Snapshot()[0]; st.State == StateNoData {
		t.Error("the replacement rule was never evaluated")
	}
}

// A rule set that does not validate is refused, and refused for the same
// reasons newAlerter refuses one - the checks are not duplicated.
func TestSetRulesRefusesWhatNewAlerterWouldRefuse(t *testing.T) {
	a, err := newAlerter(time.Now(), newStore(), defaultRules())
	if err != nil {
		t.Fatal(err)
	}

	bad := [][]Rule{
		{{Name: "r", Metric: "m", Stat: "median", Op: OpGT, Value: 1}},
		{{Name: "r", Metric: "m", Stat: StatAvg, Op: "=~", Value: 1}},
		{{Name: "", Metric: "m", Stat: StatAvg, Op: OpGT, Value: 1}},
		{{Name: "r", Metric: "", Stat: StatAvg, Op: OpGT, Value: 1}},
		{{Name: "r", Metric: "m", Stat: StatAvg, Op: OpGT, Value: 1, Window: 10 * window}},
		{
			{Name: "same", Metric: "a", Stat: StatAvg, Op: OpGT, Value: 1},
			{Name: "same", Metric: "b", Stat: StatAvg, Op: OpGT, Value: 1},
		},
	}
	for i, rules := range bad {
		if err := a.SetRules(time.Now(), rules); err == nil {
			t.Errorf("case %d: an invalid rule set was accepted", i)
		}
	}
}

// A rule a reload did not touch must keep the state it was in.
//
// Otherwise editing one rule resets every other to nodata, the next
// evaluation walks them all back to firing, and every alert that was
// already firing announces again. An operator fixing one threshold mid
// incident would set off everything else.
func TestAReloadDoesNotDisturbUnchangedRules(t *testing.T) {
	s := newStore()
	steady := Rule{Name: "steady", Metric: "cpu", Stat: StatMax, Op: OpGT, Value: 1}
	edited := Rule{Name: "edited", Metric: "mem", Stat: StatMax, Op: OpGT, Value: 1}

	a, err := newAlerter(time.Now(), s, []Rule{steady, edited})
	if err != nil {
		t.Fatal(err)
	}

	// Drive both to firing.
	recordNow(s, "cpu", 100)
	recordNow(s, "mem", 100)
	a.evaluateAll(time.Now())

	before := map[string]AlertState{}
	for _, st := range a.Snapshot() {
		before[st.Rule] = st
		if st.State != StateFiring {
			t.Fatalf("setup: %s is %s, want firing", st.Rule, st.State)
		}
	}

	// Reload with one rule edited and the other byte-identical.
	edited.Value = 50
	if err := a.SetRules(time.Now(), []Rule{steady, edited}); err != nil {
		t.Fatal(err)
	}

	after := map[string]AlertState{}
	for _, st := range a.Snapshot() {
		after[st.Rule] = st
	}

	if after["steady"].State != StateFiring {
		t.Errorf("the untouched rule went from firing to %s; a reload re-pages it",
			after["steady"].State)
	}
	if after["steady"].Since != before["steady"].Since {
		t.Errorf("the untouched rule's Since moved from %v to %v; its alert would "+
			"look newly raised", before["steady"].Since, after["steady"].Since)
	}
}

// And a rule that *was* changed starts again.
//
// How long the old question had been true of a metric says nothing about
// the new one: carrying Since across an edit would date a firing alert from
// before the rule defining it existed.
func TestAnEditedRuleStartsFresh(t *testing.T) {
	s := newStore()
	r := Rule{Name: "r", Metric: "cpu", Stat: StatMax, Op: OpGT, Value: 1}

	a, err := newAlerter(time.Now(), s, []Rule{r})
	if err != nil {
		t.Fatal(err)
	}
	recordNow(s, "cpu", 100)
	a.evaluateAll(time.Now())
	if a.Snapshot()[0].State != StateFiring {
		t.Fatal("setup: the rule is not firing")
	}

	for _, change := range []func(*Rule){
		func(r *Rule) { r.Value = 500 },
		func(r *Rule) { r.Stat = StatAvg },
		func(r *Rule) { r.Op = OpLT },
		func(r *Rule) { r.Window = 30 * time.Second },
		func(r *Rule) { r.For = 30 * time.Second },
		func(r *Rule) { r.Metric = "other" },
	} {
		// Back to firing before each case.
		if err := a.SetRules(time.Now(), []Rule{r}); err != nil {
			t.Fatal(err)
		}
		a.evaluateAll(time.Now())

		changed := r
		change(&changed)
		if err := a.SetRules(time.Now(), []Rule{changed}); err != nil {
			t.Fatal(err)
		}
		if st := a.Snapshot()[0]; st.State != StateNoData {
			t.Errorf("after changing the rule to %+v the state is %s, want nodata",
				changed, st.State)
		}
	}
}

// A rule added by a reload starts at nodata, and one removed disappears.
func TestAReloadAddsAndRemovesRules(t *testing.T) {
	a, err := newAlerter(time.Now(), newStore(), []Rule{
		{Name: "keep", Metric: "a", Stat: StatMax, Op: OpGT, Value: 1},
		{Name: "drop", Metric: "b", Stat: StatMax, Op: OpGT, Value: 1},
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := a.SetRules(time.Now(), []Rule{
		{Name: "keep", Metric: "a", Stat: StatMax, Op: OpGT, Value: 1},
		{Name: "added", Metric: "c", Stat: StatMax, Op: OpGT, Value: 1},
	}); err != nil {
		t.Fatal(err)
	}

	got := map[string]bool{}
	for _, st := range a.Snapshot() {
		got[st.Rule] = true
	}
	if !got["keep"] || !got["added"] {
		t.Errorf("/alerts reports %v, want keep and added", got)
	}
	if got["drop"] {
		t.Error("a rule removed by the reload is still reported")
	}
}

// --- bounding /alerts (§46) ---

func alertsWith(t *testing.T, n int) *Alerter {
	t.Helper()
	rules := make([]Rule, 0, n)
	for i := 0; i < n; i++ {
		rules = append(rules, Rule{
			Name: fmt.Sprintf("rule-%05d", i), Metric: "m",
			Stat: StatMax, Op: OpGT, Value: 1,
		})
	}
	a, err := newAlerter(time.Now(), newStore(), rules)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func getAlertsQuery(t *testing.T, a *Alerter, query string) AlertsResponse {
	t.Helper()
	rec := httptest.NewRecorder()
	a.handleAlerts(rec, httptest.NewRequest(http.MethodGet, "/alerts"+query, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("alerts %q: status = %d (body %q)", query, rec.Code, rec.Body.String())
	}
	var resp AlertsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("alerts %q: invalid JSON: %v", query, err)
	}
	return resp
}

// The bound holds without being asked for. §38 made the rule count
// something a config file decides, so a caller sending no parameters must
// still get a bounded answer - the difference between a limit and a
// suggestion.
func TestAlertsIsBoundedWithNoParameters(t *testing.T) {
	a := alertsWith(t, maxAlertsLimit+250)

	resp := getAlertsQuery(t, a, "")
	if len(resp.Alerts) != maxAlertsLimit {
		t.Errorf("returned %d rules with no parameters, want at most %d",
			len(resp.Alerts), maxAlertsLimit)
	}
	if resp.Matched != maxAlertsLimit+250 {
		t.Errorf("matched = %d, want every rule that exists", resp.Matched)
	}
	if !resp.Truncated {
		t.Error("truncated = false on a response that left 250 rules out")
	}
	if resp.Next == "" {
		t.Error("a truncated response carried no cursor; a client cannot continue")
	}
}

// And a caller can page through all of them, which is what makes the
// bound acceptable rather than a loss of information.
func TestAlertsCanBePagedThrough(t *testing.T) {
	const total = 25
	a := alertsWith(t, total)

	seen := map[string]bool{}
	after := ""
	for page := 0; page < 10; page++ {
		resp := getAlertsQuery(t, a, fmt.Sprintf("?limit=10&after=%s", after))
		for _, st := range resp.Alerts {
			if seen[st.Rule] {
				t.Fatalf("%s came back twice", st.Rule)
			}
			seen[st.Rule] = true
		}
		if !resp.Truncated {
			break
		}
		if resp.Next <= after {
			t.Fatalf("cursor did not advance past %q", after)
		}
		after = resp.Next
	}

	if len(seen) != total {
		t.Errorf("paged through %d rules, want all %d", len(seen), total)
	}
}

// An over-large limit is an error, not a silent clamp (§11, §28).
func TestAlertsRefusesAnImpossibleLimit(t *testing.T) {
	a := alertsWith(t, 5)

	for _, raw := range []string{
		fmt.Sprintf("?limit=%d", maxAlertsLimit+1),
		"?limit=0",
		"?limit=-1",
		"?limit=abc",
	} {
		rec := httptest.NewRecorder()
		a.handleAlerts(rec, httptest.NewRequest(http.MethodGet, "/alerts"+raw, nil))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400", raw, rec.Code)
		}
	}
}

// ?state= is what makes the bound usable. With a large rule set the
// question is almost always "what is firing", and paging to find it is a
// worse answer than the unbounded response was.
func TestAlertsCanBeFilteredByState(t *testing.T) {
	s := newStore()
	a, err := newAlerter(time.Now(), s, []Rule{
		{Name: "hot", Metric: "cpu", Stat: StatMax, Op: OpGT, Value: 1},
		{Name: "cold", Metric: "mem", Stat: StatMax, Op: OpGT, Value: 1000},
		{Name: "silent", Metric: "absent", Stat: StatMax, Op: OpGT, Value: 1},
	})
	if err != nil {
		t.Fatal(err)
	}

	recordNow(s, "cpu", 100) // breaches
	recordNow(s, "mem", 1)   // does not
	a.evaluateAll(time.Now())

	firing := getAlertsQuery(t, a, "?state=firing")
	if len(firing.Alerts) != 1 || firing.Alerts[0].Rule != "hot" {
		t.Errorf("?state=firing returned %+v, want only hot", firing.Alerts)
	}
	if firing.Matched != 1 {
		t.Errorf("matched = %d, want 1 - matched counts what the filter kept",
			firing.Matched)
	}

	nodata := getAlertsQuery(t, a, "?state=nodata")
	if len(nodata.Alerts) != 1 || nodata.Alerts[0].Rule != "silent" {
		t.Errorf("?state=nodata returned %+v, want only silent", nodata.Alerts)
	}

	// And no filter still returns everything.
	if all := getAlertsQuery(t, a, ""); len(all.Alerts) != 3 {
		t.Errorf("no filter returned %d rules, want 3", len(all.Alerts))
	}
}

// A state nobody defined is refused rather than matching nothing.
//
// ?state=firingg returning an empty list looks exactly like a healthy
// fleet, which is the most dangerous wrong answer this endpoint can give.
func TestAlertsRefusesAnUnknownState(t *testing.T) {
	a := alertsWith(t, 3)

	for _, raw := range []string{"?state=firingg", "?state=FIRING", "?state=up", "?state=1"} {
		rec := httptest.NewRecorder()
		a.handleAlerts(rec, httptest.NewRequest(http.MethodGet, "/alerts"+raw, nil))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400 - an unknown state must not "+
				"quietly match nothing", raw, rec.Code)
		}
	}

	// Every state the server can actually be in is accepted.
	for _, st := range []State{StateOK, StatePending, StateFiring, StateNoData} {
		rec := httptest.NewRecorder()
		a.handleAlerts(rec, httptest.NewRequest(http.MethodGet, "/alerts?state="+string(st), nil))
		if rec.Code != http.StatusOK {
			t.Errorf("?state=%s: status = %d, want 200", st, rec.Code)
		}
	}
}

// Filtering and paging compose: a filtered listing is bounded too.
func TestAFilteredListingIsStillBounded(t *testing.T) {
	a := alertsWith(t, maxAlertsLimit+50) // all start at nodata

	resp := getAlertsQuery(t, a, "?state=nodata")
	if len(resp.Alerts) != maxAlertsLimit {
		t.Errorf("returned %d, want at most %d", len(resp.Alerts), maxAlertsLimit)
	}
	if !resp.Truncated || resp.Next == "" {
		t.Error("a filtered listing that left rules out did not say so")
	}
}

// /alerts is charged like the other read endpoints (§35). It was the one
// left out, which was defensible while it answered for five rules and
// stopped being so when §38 made the count a config input.
func TestAlertsIsChargedAgainstTheQueryBudget(t *testing.T) {
	s := newStore()
	a, err := newAlerter(time.Now(), s, []Rule{
		{Name: "a", Metric: "m", Stat: StatMax, Op: OpGT, Value: 1},
		{Name: "b", Metric: "m", Stat: StatMax, Op: OpGT, Value: 1},
		{Name: "c", Metric: "m", Stat: StatMax, Op: OpGT, Value: 1},
	})
	if err != nil {
		t.Fatal(err)
	}

	c := &client{}
	req := httptest.NewRequest(http.MethodGet, "/alerts", nil)
	req = req.WithContext(withClient(req.Context(), c, "tester"))
	rec := httptest.NewRecorder()
	a.handleAlerts(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}

	c.mu.Lock()
	spent := c.querySpent
	c.mu.Unlock()
	if spent != 3 {
		t.Errorf("charged %d for three rule states, want 3 - priced per rule "+
			"returned and nothing for a walk it did not do", spent)
	}
}

// And a client over its budget is refused here too, with the status the
// other endpoints use.
func TestAlertsRefusesAClientOverItsBudget(t *testing.T) {
	s := newStore()
	a, err := newAlerter(time.Now(), s, defaultRules())
	if err != nil {
		t.Fatal(err)
	}

	c := &client{}
	c.chargeQuery(time.Now(), maxQueryCostPerEpoch*2)

	req := httptest.NewRequest(http.MethodGet, "/alerts", nil)
	req = req.WithContext(withClient(req.Context(), c, "tester"))
	rec := httptest.NewRecorder()
	a.handleAlerts(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Errorf("status = %d, want 429 for a client over its budget", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Error("a refusal with no Retry-After tells the client nothing")
	}
}

func TestRuleValidateRejectsNonFiniteValue(t *testing.T) {
	base := Rule{Name: "r", Metric: "m", Stat: StatMax, Op: OpGT}

	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		r := base
		r.Value = bad
		err := r.Validate()
		if err == nil {
			t.Errorf("Rule{Value: %v}.Validate() = nil, want error", bad)
			continue
		}
		if !strings.Contains(err.Error(), "value must be finite") {
			t.Errorf("Rule{Value: %v}.Validate() = %q, want 'value must be finite'", bad, err)
		}
		if _, err := newAlerter(time.Now(), newStore(), []Rule{r}); err == nil {
			t.Errorf("newAlerter accepted non-finite threshold %v", bad)
		}
	}

	for _, ok := range []float64{0, -1e100, 1e100} {
		r := base
		r.Value = ok
		if err := r.Validate(); err != nil {
			t.Errorf("Rule{Value: %v}.Validate() = %v, want nil", ok, err)
		}
	}
}

func TestAlertsEmptyAndFilteredScansStillCost(t *testing.T) {
	t.Run("empty rule set costs 1", func(t *testing.T) {
		a, err := newAlerter(time.Now(), newStore(), nil)
		if err != nil {
			t.Fatal(err)
		}
		c := &client{}
		req := httptest.NewRequest(http.MethodGet, "/alerts", nil)
		req = req.WithContext(withClient(req.Context(), c, "tester"))
		rec := httptest.NewRecorder()
		a.handleAlerts(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d", rec.Code)
		}

		c.mu.Lock()
		spent := c.querySpent
		c.mu.Unlock()
		if spent != 1 {
			t.Errorf("empty /alerts cost %d, want 1", spent)
		}
	})

	t.Run("large filtered scan matching nothing charges walk cost", func(t *testing.T) {
		a := alertsWith(t, 1000) // all start in StateNoData
		c := &client{}
		req := httptest.NewRequest(http.MethodGet, "/alerts?state=firing", nil)
		req = req.WithContext(withClient(req.Context(), c, "tester"))
		rec := httptest.NewRecorder()
		a.handleAlerts(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d", rec.Code)
		}

		want := queryCost(1000, 0)
		c.mu.Lock()
		spent := c.querySpent
		c.mu.Unlock()
		if spent != want {
			t.Errorf("filtered empty scan of 1000 rules cost %d, want %d", spent, want)
		}
	})

	t.Run("small filtered scan matching nothing costs at least 1", func(t *testing.T) {
		a := alertsWith(t, 5)
		c := &client{}
		req := httptest.NewRequest(http.MethodGet, "/alerts?state=firing", nil)
		req = req.WithContext(withClient(req.Context(), c, "tester"))
		rec := httptest.NewRecorder()
		a.handleAlerts(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d", rec.Code)
		}

		c.mu.Lock()
		spent := c.querySpent
		c.mu.Unlock()
		if spent != 1 {
			t.Errorf("filtered empty scan of 5 rules cost %d, want 1", spent)
		}
	})
}

// A pass that was already running when the rules were reloaded finishes on
// the rules it started with (§44). Its verdict on the old version of a rule
// must not become the state of the new one, which would start out firing
// without ever having held For.
func TestAReloadDuringAPassDoesNotInheritTheOldVerdict(t *testing.T) {
	now := time.Now()
	s := newStore()
	if err := s.record(now, Event{Name: "m", Value: 10, TS: now.UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	old := Rule{Name: "r", Metric: "m", Stat: StatMax, Op: OpGT, Value: 1}
	same := Rule{Name: "same", Metric: "m", Stat: StatMax, Op: OpGT, Value: 1}
	a, err := newAlerter(now, s, []Rule{old, same})
	if err != nil {
		t.Fatal(err)
	}
	edited := old
	edited.For = time.Hour

	// Holding the metric's shard stops the pass after it has taken its copy
	// of the rules, which is where a reload has to land to matter.
	sh := s.shardFor("m")
	sh.mu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.evaluateAll(now)
	}()
	time.Sleep(50 * time.Millisecond)
	err = a.SetRules(now, []Rule{edited, same})
	sh.mu.Unlock()
	<-done
	if err != nil {
		t.Fatal(err)
	}

	states := func() map[string]State {
		out := map[string]State{}
		for _, st := range a.Snapshot() {
			out[st.Rule] = st.State
		}
		return out
	}
	if got := states(); got["r"] != StateNoData || got["same"] != StateFiring {
		t.Errorf("after the pass: %v; want the edited rule untouched and the unchanged one firing", got)
	}
	a.evaluateAll(now.Add(evalInterval))
	if got := states(); got["r"] != StatePending {
		t.Errorf("the edited rule is %s, want pending until it has held for an hour", got["r"])
	}
}

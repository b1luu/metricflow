package main

// Alerting: rules that watch a metric's windowed aggregate and report a
// state. This file holds the pure, side-effect-free core - the rule shape
// and the evaluation function. Timing, transitions, and the HTTP surface
// live with the Alerter (next slice). See DESIGN.md §18.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"
)

// Stat names which aggregate a rule compares. Different stats catch very
// different failures: max spots spikes, avg spots sustained load, count
// spots a metric that has gone quiet.
type Stat string

const (
	StatAvg   Stat = "avg"
	StatMax   Stat = "max"
	StatMin   Stat = "min"
	StatCount Stat = "count"
	// Percentiles (§23). These are usually the right choice for a latency
	// rule: max fires on a single unlucky request, avg is dragged around by
	// the bulk and describes neither mode, but "p99 over 500ms" is the
	// question an on-call engineer actually asks.
	StatP50 Stat = "p50"
	StatP90 Stat = "p90"
	StatP99 Stat = "p99"

	// StatIncrease is how far a cumulative counter climbed across the
	// window (§31), counting a restart as beginning again from zero (§51). The server's own telemetry is
	// recorded that way, and without this stat none of it could be alerted
	// on: max of a counter only ever rises, so a rule on it fires once and
	// stays firing for the life of the process.
	//
	// It is meaningless on a gauge, whose falls are neither restarts nor
	// mistakes - but so is p99 on a counter. Which stat suits
	// which metric is the rule author's business, as it already was.
	StatIncrease Stat = "increase"
)

// Op is the comparison a rule applies to its stat.
type Op string

const (
	OpGT  Op = ">"
	OpGTE Op = ">="
	OpLT  Op = "<"
	OpLTE Op = "<="
)

// State is where a rule currently stands.
type State string

const (
	StateOK     State = "ok"
	StateFiring State = "firing"
	// StatePending means the threshold is breached but has not held for the
	// rule's For duration yet. It is deliberately pre-announcement: visible
	// at /alerts, but it produces no log line, which is the whole point of
	// For - a metric flapping across the threshold never announces anything.
	StatePending State = "pending"
	// StateNoData means the metric had no observations in the rule's
	// window, so there is nothing to compare. Deliberately not folded into
	// StateOK: a service that stopped reporting must not read as healthy.
	StateNoData State = "nodata"
)

// Rule is one alerting predicate: "<metric>'s <stat> over <window> <op> <value>",
// optionally required to hold for a while before it counts.
type Rule struct {
	Name   string        // unique label; keys the rule's alert state
	Metric string        // metric name to watch
	Stat   Stat          // which aggregate to compare
	Op     Op            // how to compare it
	Value  float64       // threshold
	Window time.Duration // lookback; zero means the full retention window
	For    time.Duration // how long the breach must hold; zero fires at once
}

// lookback is the rule's effective window. Zero means "the default", so a
// rule that doesn't care can leave the field out.
func (r Rule) lookback() time.Duration {
	if r.Window <= 0 {
		return window
	}
	return r.Window
}

// Validate reports why a rule is unusable, or nil. Rules are defined in
// code and checked once at startup, so an invalid rule is a programming
// error that should surface immediately rather than evaluate to nonsense.
func (r Rule) Validate() error {
	if r.Name == "" {
		return errors.New("rule name is required")
	}
	if r.Metric == "" {
		return fmt.Errorf("rule %q: metric is required", r.Name)
	}

	switch r.Stat {
	case StatAvg, StatMax, StatMin, StatCount, StatP50, StatP90, StatP99, StatIncrease:
	default:
		return fmt.Errorf("rule %q: unknown stat %q", r.Name, r.Stat)
	}

	switch r.Op {
	case OpGT, OpGTE, OpLT, OpLTE:
	default:
		return fmt.Errorf("rule %q: unknown op %q", r.Name, r.Op)
	}

	if math.IsNaN(r.Value) || math.IsInf(r.Value, 0) {
		return fmt.Errorf("rule %q: value must be finite", r.Name)
	}

	// Beyond retention the buckets are already evicted, so the rule could
	// never be answered honestly - same limit /stats?window= enforces (§11).
	if r.Window < 0 || r.Window > window {
		return fmt.Errorf("rule %q: window %s must be >= 0 and <= %s", r.Name, r.Window, window)
	}

	// For has no upper bound: it counts how long a breach has persisted
	// across evaluations, which is unrelated to how much data is retained.
	if r.For < 0 {
		return fmt.Errorf("rule %q: for %s must be >= 0", r.Name, r.For)
	}
	return nil
}

// statValue pulls out the aggregate this rule compares. Count is widened to
// float64 so every stat goes through the same comparison path.
func (r Rule) statValue(a Agg) float64 {
	switch r.Stat {
	case StatAvg:
		return a.Sum / float64(a.Count)
	case StatMax:
		return a.Max
	case StatIncrease:
		// How far the counter climbed inside the window, measured along
		// its path so that a restart is not a rise (§51). A missed sample
		// costs accuracy here but never correctness, which is why the
		// counters are recorded cumulatively rather than as deltas (§31).
		return a.ordered().rise
	case StatMin:
		return a.Min
	case StatCount:
		return float64(a.Count)
	case StatP50:
		return a.h.quantile(0.50)
	case StatP90:
		return a.h.quantile(0.90)
	case StatP99:
		return a.h.quantile(0.99)
	}
	return 0 // unreachable for a validated rule
}

// breached reports whether v trips this rule's threshold.
func (r Rule) breached(v float64) bool {
	switch r.Op {
	case OpGT:
		return v > r.Value
	case OpGTE:
		return v >= r.Value
	case OpLT:
		return v < r.Value
	case OpLTE:
		return v <= r.Value
	}
	return false // unreachable for a validated rule
}

// evaluate is the pure heart of alerting: given a rule and the aggregate for
// its metric, say what state the rule is in and what value it saw.
//
// ok comes straight from mergeBuckets - false means no bucket fell inside
// the window. A zero Count is treated the same way: no observations means
// nothing to compare, not a comparison that happens to pass.
//
// No clock, no locks, no side effects. All the timing and transition
// bookkeeping lives in the Alerter, which keeps this exhaustively testable.
func evaluate(r Rule, a Agg, ok bool) (State, float64) {
	if !ok || a.Count == 0 {
		return StateNoData, 0
	}
	v := r.statValue(a)
	if r.breached(v) {
		return StateFiring, v
	}
	return StateOK, v
}

// maxForSlack is the most a breach may fall short of For and still count as
// having held it. Tickers measured under load were off by microseconds, so
// this is generous, and still far too short to reach a different check.
const maxForSlack = 100 * time.Millisecond

// held reports whether a breach that has lasted d satisfies For.
//
// Checks come from a ticker, which lands a little either side of its
// interval. Compared exactly, two checks 19.999s apart miss a For of 20s and
// the rule waits a whole interval more - on most breaches, since jitter is
// as likely to shorten the gap as to lengthen it.
//
// So a small shortfall is forgiven. Small is the point: rounding to the
// nearest check would be simpler and could fire seconds early. The tenth
// keeps a short For from being mostly slack.
func (r Rule) held(d time.Duration) bool {
	return d >= r.For || d > r.For-min(maxForSlack, r.For/10)
}

// applyFor folds the instantaneous verdict from evaluate into the durable
// state machine, holding a fresh breach in StatePending until it has lasted
// r.For. current and since are the rule's stored state.
//
// Pure, like evaluate: everything it needs is an argument, so the whole
// ok -> pending -> firing walk is table-testable without a clock or a lock.
// It knows only about time. Whether the breach went on, or merely stayed in
// the window, is evidence.lasted's question (§51).
//
//	           breach                held for For
//	ok/nodata ────────> pending ──────────────────> firing
//	    ^                  │                           │
//	    └──────────────────┴───────────────────────────┘
//	                 breach ends
func applyFor(r Rule, now time.Time, current State, since time.Time, want State) State {
	// Only a breach can be held back, and only if the rule asks for it.
	if want != StateFiring || r.For <= 0 {
		return want
	}

	switch current {
	case StateFiring:
		return StateFiring // already promoted; For is spent
	case StatePending:
		// since is when the breach began, because pending is only ever
		// entered at that moment.
		if r.held(now.Sub(since)) {
			return StateFiring
		}
		return StatePending
	default: // ok or nodata - the breach starts now
		return StatePending
	}
}

// AlertState is where one rule currently stands. Since marks when the rule
// entered this state - it only moves on a transition, so "firing for how
// long" is answerable, and it doubles as "breaching since" while pending.
type AlertState struct {
	Rule   string    `json:"rule"`
	Metric string    `json:"metric"`
	State  State     `json:"state"`
	Value  float64   `json:"value"` // observed at the last evaluation
	Since  time.Time `json:"since"`

	// rule is the definition this state is about. The name alone does not
	// say: a reload can keep a name and change everything it means.
	rule Rule

	// mark is the newest bucket that breached when the rule went pending.
	// Only meaningful while it is (§51).
	mark int64
}

// Alerter evaluates a fixed set of rules against a Store on demand.
// It reads the Store and never the reverse: aggregation knows nothing about
// alerting. Its own mutex guards only its own state.
type Alerter struct {
	mu     sync.Mutex
	states map[string]*AlertState // by rule name

	store *Store // read-only from here

	// rules is replaced wholesale, never mutated in place, and only under
	// mu - so a reader may copy the slice header under the lock and then
	// range over it freely (§44). It stopped being "fixed after
	// construction" when reloading arrived.
	rules []Rule
}

// newAlerter validates every rule up front and seeds each one's state.
// Rules are defined in code, so a bad rule is a startup failure, not a
// surprise at evaluation time.
func newAlerter(now time.Time, s *Store, rules []Rule) (*Alerter, error) {
	states := make(map[string]*AlertState, len(rules))
	for _, r := range rules {
		if err := r.Validate(); err != nil {
			return nil, err
		}
		// Name keys the state map, so a duplicate would silently make two
		// rules share one state instead of failing loudly.
		if _, dup := states[r.Name]; dup {
			return nil, fmt.Errorf("duplicate rule name %q", r.Name)
		}
		states[r.Name] = &AlertState{
			Rule:   r.Name,
			Metric: r.Metric,
			State:  StateNoData, // nothing observed yet, which is the truth
			Since:  now,
			rule:   r,
		}
	}
	return &Alerter{states: states, store: s, rules: rules}, nil
}

// evaluateAll re-checks every rule against the store and logs the ones that
// changed state. Steady state is silent: only transitions are events, so a
// firing rule logs once, not on every tick.
func (a *Alerter) evaluateAll(now time.Time) {
	// One copy of the slice header, so a reload part-way through a pass
	// cannot change what this pass is evaluating. The pass finishes on the
	// rules it started with, which is the only way its log lines and the
	// states it writes describe one consistent set.
	a.mu.Lock()
	rules := a.rules
	a.mu.Unlock()

	for _, r := range rules {
		// Read the store outside a.mu - it has its own lock, and nesting
		// the two would be a deadlock waiting to happen.
		agg, ok, ev := a.store.ruleWindow(r, now)
		want, value := evaluate(r, agg, ok)

		a.mu.Lock()
		st := a.states[r.Name]
		if st == nil || st.rule != r {
			// A rule removed or redefined by a reload after this pass took
			// its copy of the rules. Nothing to update and nothing to
			// report: the rule is gone, and its state went with it. Writing
			// the old rule's verdict into its successor would let a rule
			// that now has to hold For an hour start out already firing.
			a.mu.Unlock()
			continue
		}
		from := st.State
		state := applyFor(r, now, st.State, st.Since, want)
		switch {
		case state == StatePending && from != StatePending:
			st.mark = ev.mark()
		case from == StatePending && st.mark > latestBucket(now):
			// The clock went back. Nothing recorded from now on could be
			// newer than this mark, so hold again from here.
			if state == StateFiring {
				state = StatePending
			}
			if state == StatePending {
				st.mark, st.Since = ev.mark(), now
			}
		case state == StateFiring && from == StatePending && !ev.lasted(st.mark):
			// For has passed, but only because the window still holds what
			// started it. Wait for newer evidence, or for it to leave.
			state = StatePending
		}
		changed := from != state
		if changed {
			st.State = state
			st.Since = now
		}
		st.Value = value
		a.mu.Unlock()

		// Log outside the lock: writing to stdout while holding a mutex
		// would put I/O latency into every other caller's critical path.
		if changed && announce(from, state) {
			logTransition(r, from, state, value)
		}
	}
}

// announce reports whether a transition is worth notifying about.
//
// Pending is pre-announcement: entering it says nothing, and leaving it only
// matters if the breach actually survived For and became firing. Suppressing
// pending -> ok is the point of the feature - a metric flapping across the
// threshold produces no notification at all, rather than a fire/resolve pair
// every tick. The consequence to accept is that pending -> nodata is silent
// too; that state is still visible at /alerts.
func announce(from, to State) bool {
	if to == StatePending {
		return false
	}
	if from == StatePending {
		return to == StateFiring
	}
	return true
}

// logTransition is, for now, the whole notification story - and the single
// seam a webhook or pager would plug into later. There's no Notifier
// interface yet because there's only one implementation to hide behind it.
func logTransition(r Rule, from, to State, value float64) {
	if to == StateNoData {
		log.Printf("ALERT [%s] %s -> %s: %s has no data in %s",
			r.Name, from, to, r.Metric, r.lookback())
		return
	}
	log.Printf("ALERT [%s] %s -> %s: %s %s=%g (threshold %s %g)",
		r.Name, from, to, r.Metric, r.Stat, value, r.Op, r.Value)
}

// evalInterval is how often the alerter re-checks its rules: one bucket
// width, so detection lag stays inside a single bucket of the data's own
// resolution. Evaluation costs O(rules) per tick regardless of event rate,
// so this is cheap - but like §8's bucket width it's a sensible default,
// not a tuned value.
const evalInterval = bucketWidth

// Run re-evaluates every rule on a ticker until ctx is cancelled. every is a
// parameter rather than the constant so tests can drive it far faster than
// real time, the same way run() takes a listener instead of an address.
//
// The ticker's own timestamp is used as `now`: it is the honest moment the
// evaluation belongs to, and it saves a redundant clock read.
func (a *Alerter) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			a.evaluateAll(now)
		}
	}
}

// SetRules replaces the rule set.
//
// Validation happens here rather than at the caller, so a rule arriving by
// reload meets exactly the checks one arriving at startup does - the same
// reason §38 put conversion and validation in different places and let
// newAlerter own the second. A rejected set leaves the running rules
// untouched, which is the property §44 is mostly about.
//
// Rules and states are swapped together under one lock. A reader that holds
// the lock therefore never sees rules from one set and states from another.
func (a *Alerter) SetRules(now time.Time, rules []Rule) error {
	states := make(map[string]*AlertState, len(rules))
	for _, r := range rules {
		if err := r.Validate(); err != nil {
			return err
		}
		if _, dup := states[r.Name]; dup {
			return fmt.Errorf("duplicate rule name %q", r.Name)
		}
		states[r.Name] = &AlertState{
			Rule:   r.Name,
			Metric: r.Metric,
			State:  StateNoData,
			Since:  now,
			rule:   r,
		}
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	// A rule the reload did not change keeps the state it was in.
	//
	// Without this, editing one rule resets every other rule to nodata,
	// and the next evaluation walks each of them back to firing - which
	// announces, so every alert that was already firing pages again. An
	// operator fixing one threshold during an incident would set off
	// everything else, which is the surest way to make reloading a thing
	// nobody dares to use.
	//
	// Carried only when the rule is identical. A changed threshold,
	// window, stat or For is a different question about the metric, and
	// how long the *old* question had been true of it says nothing about
	// the new one - keeping Since there would date a firing alert from
	// before the rule that defines it existed. Rule is comparable, so
	// "identical" is just ==.
	previous := make(map[string]Rule, len(a.rules))
	for _, r := range a.rules {
		previous[r.Name] = r
	}
	for _, r := range rules {
		if old, ok := previous[r.Name]; ok && old == r {
			if st := a.states[r.Name]; st != nil {
				carried := *st
				states[r.Name] = &carried
			}
		}
	}

	a.rules, a.states = rules, states
	return nil
}

// maxAlertsLimit bounds one /alerts response (§46).
//
// §28 bounded /stats because an unbounded response was "the last unbounded
// thing in the server", and at the time /alerts answered for the five rules
// in defaultRules. §38 made the rule count something a config file decides:
// a 1 MiB rules file holds about 9 800 rules, which is a 1.2 MB response
// that §26's limiter will admit 256 of at once - 299 MB, for the same
// ~30-byte GET §28 was arguing about.
//
// The same number as maxStatsLimit, because it is the same decision about
// the same kind of request and two of them would only invite drift.
const maxAlertsLimit = maxStatsLimit

// Snapshot copies out the current state of every rule, ordered by rule name
// so callers (and tests) get a stable listing rather than map order.
//
// Unbounded, and kept that way for callers inside the process - the
// alerting loop and tests - which are not going to be handed 9 800 rules
// by a stranger. handleAlerts uses SnapshotPage.
func (a *Alerter) Snapshot() []AlertState {
	a.mu.Lock()
	defer a.mu.Unlock()

	out := make([]AlertState, 0, len(a.states))
	for _, st := range a.states {
		out = append(out, *st) // copy: callers must not hold our pointers
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Rule < out[j].Rule })
	return out
}

// alertsQuery is what a caller asked /alerts for.
type alertsQuery struct {
	limit int
	after string // only rules ordered strictly after this one
	state State  // only rules in this state; empty means all
}

// SnapshotPage is Snapshot bounded: at most limit states, ordered by rule
// name, starting after the given one.
//
// matched is how many rules exist in total, not how many came back, for the
// reason §28 gives: a caller that cannot tell it got a partial answer will
// act as though rules that exist do not.
func (a *Alerter) SnapshotPage(q alertsQuery) (states []AlertState, matched int) {
	states, matched, _ = a.snapshotPage(q)
	return states, matched
}

// snapshotPage filters under a.mu and sorts outside it so the lock is never
// held across an O(n log n) sort, while also reporting how many states were
// walked so handleAlerts can price filtered/empty scans honestly.
func (a *Alerter) snapshotPage(q alertsQuery) (states []AlertState, matched, walked int) {
	a.mu.Lock()
	walked = len(a.states)
	filtered := make([]AlertState, 0, min(walked, q.limit))
	for _, st := range a.states {
		if st.Rule <= q.after {
			continue
		}
		if q.state != "" && st.State != q.state {
			continue
		}
		filtered = append(filtered, *st) // copy: callers must not hold our pointers
	}
	a.mu.Unlock()

	sort.Slice(filtered, func(i, j int) bool { return filtered[i].Rule < filtered[j].Rule })
	matched = len(filtered)
	if len(filtered) > q.limit {
		filtered = filtered[:q.limit]
	}
	return filtered, matched, walked
}

// AlertsResponse is the JSON body of GET /alerts. An object rather than a
// bare array so fields can be added later without breaking every caller's
// parser.
type AlertsResponse struct {
	Alerts []AlertState `json:"alerts"`

	// The same three fields /stats carries, and for the same reason (§28):
	// a bounded response has to say that it is one.
	Matched   int    `json:"matched"`
	Truncated bool   `json:"truncated"`
	Next      string `json:"next,omitempty"`
}

// handleAlerts: GET /alerts - the current state of every configured rule.
//
// It reads a snapshot; it does not evaluate. Evaluation is the ticker's job
// (§18), which keeps this a cheap read: polling it hard costs a lock and a
// copy, never a full re-evaluation of every rule.
func (a *Alerter) handleAlerts(w http.ResponseWriter, r *http.Request) {
	q, err := parseAlertsQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Charged like the other two read endpoints (§35). /alerts was the
	// one left out, which was defensible while it answered for five rules
	// and stopped being so when §38 made the count a config input: a
	// client can now ask for a thousand rule states as often as it likes
	// and pay nothing for any of it.
	//
	// Priced per rule returned, and nothing for a walk, because there is
	// no store walk here - the states are a map the alerter already holds
	// (§37's arithmetic for a named query).
	now := time.Now()
	c, _ := clientFrom(r.Context())
	if a.store.refuseOverBudget(w, c, now) {
		return
	}

	states, matched, walked := a.snapshotPage(q)
	c.chargeQuery(now, max(int64(1), queryCost(walked-len(states), len(states))))

	// Non-nil so an empty rule set encodes as [] rather than null.
	if states == nil {
		states = []AlertState{}
	}
	resp := AlertsResponse{
		Alerts:    states,
		Matched:   matched,
		Truncated: matched > len(states),
	}
	if resp.Truncated && len(states) > 0 {
		resp.Next = states[len(states)-1].Rule
	}

	writeJSON(w, http.StatusOK, resp)
}

// parseAlertsQuery reads ?limit= and ?after=.
//
// An over-large limit is an error rather than something quietly clamped,
// which is the call §11 made for a window past retention and §28 for a
// limit past the maximum: a caller who asks for 50 000 and receives 1 000
// under a 200 has been handed wrong data.
func parseAlertsQuery(r *http.Request) (alertsQuery, error) {
	q := alertsQuery{limit: maxAlertsLimit}
	v, err := queryValues(r)
	if err != nil {
		return q, err
	}

	if s := v.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			return q, fmt.Errorf("invalid limit (want a positive integer)")
		}
		if n < 1 {
			return q, fmt.Errorf("limit must be at least 1, got %d", n)
		}
		if n > maxAlertsLimit {
			return q, fmt.Errorf("limit exceeds the maximum of %d", maxAlertsLimit)
		}
		q.limit = n
	}

	q.after = v.Get("after")

	// ?state= is what makes the bound usable rather than merely safe.
	// With a rules file of any size the question is almost always "what
	// is firing", and paging ten times to find three rules is a worse
	// answer than the unbounded response was.
	//
	// Validated against the states that exist rather than passed through:
	// ?state=firingg would otherwise match nothing and look exactly like
	// a healthy fleet, which is the most dangerous wrong answer this
	// endpoint can give.
	if s := v.Get("state"); s != "" {
		switch State(s) {
		case StateOK, StatePending, StateFiring, StateNoData:
			q.state = State(s)
		default:
			return q, fmt.Errorf("unknown state %q (want ok, pending, firing or nodata)", s)
		}
	}

	return q, nil
}

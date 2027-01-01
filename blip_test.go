package main

import (
	"math/rand/v2"
	"testing"
	"time"
)

// feed is what a metric does over time: the values it reports in one tenth of
// a second, given as seconds since the start.
type feed func(sec float64) []float64

// watch runs one rule against a feed for a while, checking every 10s from
// offset, and returns the state at each check. lag is how late events arrive.
func watch(t *testing.T, r Rule, f feed, offset, lag time.Duration, total time.Duration) []State {
	t.Helper()
	r.Name, r.Metric = "r", "m"
	s := newStore()
	a, err := newAlerter(counterT0, s, []Rule{r})
	if err != nil {
		t.Fatal(err)
	}

	const tick = 100 * time.Millisecond
	var states []State
	_ = captureLog(t, func() {
		for at := time.Duration(0); at < total; at += tick {
			now := counterT0.Add(at)
			if when := at - lag; when >= 0 {
				ts := counterT0.Add(when).UnixMilli()
				for _, v := range f(float64(when/tick) / 10) {
					if err := s.record(now, Event{Name: "m", Value: v, TS: ts}); err != nil {
						t.Fatal(err)
					}
				}
			}
			if at >= offset && (at-offset)%evalInterval == 0 {
				a.evaluateAll(now)
				states = append(states, a.Snapshot()[0].State)
			}
		}
	})
	return states
}

// firstIn returns the time of the first check in a state, or -1.
func firstIn(states []State, want State, offset time.Duration) time.Duration {
	for i, s := range states {
		if s == want {
			return offset + time.Duration(i)*evalInterval
		}
	}
	return -1
}

func between(sec, from, to float64) bool { return sec >= from && sec < to }
func onTheSecond(sec float64) bool       { return sec == float64(int(sec)) }

// counter samples a cumulative counter once a second, as the server does its
// own. rate is how much it grows in each second.
func counter(rate func(sec float64) float64) feed {
	total := 0.0
	return func(sec float64) []float64 {
		if !onTheSecond(sec) {
			return nil
		}
		total += rate(sec)
		return []float64{total}
	}
}

// steady reports a value ten times a second.
func steady(value func(sec float64) float64) feed {
	return func(sec float64) []float64 { return []float64{value(sec)} }
}

func pick(cond bool, yes, no float64) float64 {
	if cond {
		return yes
	}
	return no
}

// checkOffsets put the check at several places in a bucket, since a fix that
// works at one and not another would pass by luck.
var checkOffsets = []time.Duration{100 * time.Millisecond, 3 * time.Second, 5 * time.Second, 9900 * time.Millisecond}

// The shipped rule, with the server refusing one request. DESIGN §31 always
// said a brief burst should not page anyone.
var shedding = Rule{Stat: StatIncrease, Op: OpGT, Value: 0, For: 30 * time.Second}

// One brief problem breaches the window for a minute after it ends. That is
// not the problem lasting, and for exists to tell them apart.
func TestABriefBlipDoesNotFire(t *testing.T) {
	slow := Rule{Stat: StatP99, Op: OpGT, Value: 500, For: 20 * time.Second}
	lull := Rule{Stat: StatCount, Op: OpLT, Value: 590, For: 30 * time.Second}

	cases := []struct {
		name string
		rule Rule
		feed func() feed
	}{
		{"one refused request", shedding, func() feed {
			return counter(func(sec float64) float64 { return pick(sec == 75, 1, 0) })
		}},
		{"a burst across a bucket boundary", shedding, func() feed {
			return counter(func(sec float64) float64 { return pick(between(sec, 78, 82), 500, 0) })
		}},
		{"a burst across a check", shedding, func() feed {
			return counter(func(sec float64) float64 { return pick(between(sec, 71, 75), 500, 0) })
		}},
		{"one slow burst", slow, func() feed {
			return steady(func(sec float64) float64 { return pick(between(sec, 75, 77), 900, 20) })
		}},
		{"a slow burst across a check", slow, func() feed {
			return steady(func(sec float64) float64 { return pick(between(sec, 78, 82), 900, 20) })
		}},
		{"a spike that drags the average", Rule{Stat: StatAvg, Op: OpGT, Value: 0.9, Window: 30 * time.Second, For: 20 * time.Second},
			func() feed {
				return steady(func(sec float64) float64 { return pick(sec == 75, 500, 0.2) })
			}},
		{"one low sample", Rule{Stat: StatMin, Op: OpLT, Value: 1, For: 30 * time.Second}, func() feed {
			return steady(func(sec float64) float64 { return pick(sec == 75, 0, 50) })
		}},
		{"one high sample, then silence", Rule{Stat: StatMax, Op: OpGT, Value: 100, For: 30 * time.Second}, func() feed {
			return func(sec float64) []float64 {
				if sec == 75 {
					return []float64{900}
				}
				return nil
			}
		}},
		{"a 12s lull in traffic", lull, func() feed {
			return func(sec float64) []float64 {
				if between(sec, 73, 85) {
					return nil
				}
				return []float64{1}
			}
		}},
		{"a 15s lull in traffic", lull, func() feed {
			return func(sec float64) []float64 {
				if between(sec, 78, 93) {
					return nil
				}
				return []float64{1}
			}
		}},
		{"a counter that stalls for 12s", Rule{Stat: StatIncrease, Op: OpLT, Value: 590, For: 30 * time.Second}, func() feed {
			return counter(func(sec float64) float64 { return pick(between(sec, 73, 85), 0, 10) })
		}},
		{"a counter that stalls for 15s", Rule{Stat: StatIncrease, Op: OpLT, Value: 590, For: 30 * time.Second}, func() feed {
			return counter(func(sec float64) float64 { return pick(between(sec, 78, 93), 0, 10) })
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, offset := range checkOffsets {
				states := watch(t, c.rule, c.feed(), offset, 0, 200*time.Second)
				// The first minute is a store filling up, which a rule on too
				// little reads as a lull of its own.
				after := states[7:]
				if at := firstIn(after, StateFiring, offset+70*time.Second); at >= 0 {
					t.Errorf("checks at +%s: fired at %s", offset, at)
				}
				if firstIn(after, StatePending, 0) < 0 {
					t.Errorf("checks at +%s: never pending, so the blip was not tested", offset)
				}
				if last := states[len(states)-1]; last != StateOK && last != StateNoData {
					t.Errorf("checks at +%s: ended %s, want it over", offset, last)
				}
			}
		})
	}
}

// p99 sits near the outliers of ordinary traffic, so a blip must not be
// confirmed by the next normal slow request.
func TestOrdinaryOutliersDoNotConfirmABlip(t *testing.T) {
	slow := Rule{Stat: StatP99, Op: OpGT, Value: 500, For: 20 * time.Second}
	rng := rand.New(rand.NewPCG(3, 4))
	fired := 0
	const runs = 100
	for i := 0; i < runs; i++ {
		f := func(sec float64) []float64 {
			out := make([]float64, 5) // 50 requests a second, 1 in 250 slow
			for j := range out {
				out[j] = pick(between(sec, 75, 77) || rng.IntN(250) == 0, 900, 20)
			}
			return out
		}
		if firstIn(watch(t, slow, f, 3*time.Second, 0, 160*time.Second), StateFiring, 0) >= 0 {
			fired++
		}
	}
	if fired > runs/20 {
		t.Errorf("%d of %d blips fired, want ordinary noise to confirm at most a few", fired, runs)
	}
}

// The other half: a problem that lasts has to fire, and a steady one has to
// fire as soon as for allows. by is the latest acceptable delay after the
// first pending check.
func TestALastingProblemStillFires(t *testing.T) {
	cases := []struct {
		name string
		rule Rule
		feed func() feed
		lag  time.Duration
		by   time.Duration
	}{
		{"sustained shedding", shedding, func() feed {
			return counter(func(sec float64) float64 { return pick(sec >= 75, 5, 0) })
		}, 0, 30 * time.Second},
		{"one refusal a second", shedding, func() feed {
			return counter(func(sec float64) float64 { return pick(sec >= 75, 1, 0) })
		}, 0, 30 * time.Second},
		{"slow requests", Rule{Stat: StatP99, Op: OpGT, Value: 500, For: 20 * time.Second}, func() feed {
			return steady(func(sec float64) float64 { return pick(sec >= 75, 900, 20) })
		}, 0, 20 * time.Second},
		{"a high average", Rule{Stat: StatAvg, Op: OpGT, Value: 0.9, Window: 30 * time.Second, For: 20 * time.Second}, func() feed {
			return steady(func(sec float64) float64 { return pick(sec >= 75, 0.97, 0.2) })
		}, 0, 20 * time.Second},
		{"low from the start", Rule{Stat: StatMin, Op: OpLTE, Value: 1, For: 30 * time.Second}, func() feed {
			return steady(func(float64) float64 { return 1 })
		}, 0, 30 * time.Second},
		{"an increase over a high threshold", Rule{Stat: StatIncrease, Op: OpGT, Value: 600, For: 30 * time.Second}, func() feed {
			return counter(func(sec float64) float64 { return pick(sec >= 75, 50, 1) })
		}, 0, 30 * time.Second},
		{"traffic stops", Rule{Stat: StatCount, Op: OpLT, Value: 550, For: 30 * time.Second}, func() feed {
			return func(sec float64) []float64 {
				if sec >= 75 && sec != float64(int(sec/20)*20) {
					return nil // all but one event every 20s
				}
				return []float64{1}
			}
		}, 0, 40 * time.Second},
		{"a counter stops", Rule{Stat: StatIncrease, Op: OpLT, Value: 550, For: 30 * time.Second}, func() feed {
			return counter(func(sec float64) float64 { return pick(sec >= 75, 0, 10) })
		}, 0, 40 * time.Second},
		{"for longer than the window", Rule{Stat: StatMax, Op: OpGT, Value: 100, For: 2 * time.Minute}, func() feed {
			return steady(func(sec float64) float64 { return pick(sec >= 75, 900, 20) })
		}, 0, 2 * time.Minute},
		{"a window of one bucket", Rule{Stat: StatMax, Op: OpGT, Value: 100, Window: 10 * time.Second, For: 10 * time.Second}, func() feed {
			return steady(func(sec float64) float64 { return pick(sec >= 75, 900, 20) })
		}, 0, 10 * time.Second},
		{"events that arrive 35s late", shedding, func() feed {
			return counter(func(sec float64) float64 { return pick(sec >= 75, 5, 0) })
		}, 35 * time.Second, 40 * time.Second},

		// Not steady, so a check may miss it and the next one catch it.
		{"one report every 20s", Rule{Stat: StatMax, Op: OpGT, Value: 100, For: 30 * time.Second}, func() feed {
			return func(sec float64) []float64 {
				if sec == float64(int(sec/20)*20) {
					return []float64{pick(sec >= 75, 900, 20)}
				}
				return nil
			}
		}, 0, 60 * time.Second},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, offset := range checkOffsets {
				states := watch(t, c.rule, c.feed(), offset, c.lag, 300*time.Second)
				pending, firing := firstIn(states, StatePending, offset), firstIn(states, StateFiring, offset)
				if c.name != "low from the start" && c.rule.wantsLess() {
					// Skip the store filling up.
					pending = firstIn(states[7:], StatePending, offset+70*time.Second)
					firing = firstIn(states[7:], StateFiring, offset+70*time.Second)
				}
				if firing < 0 {
					t.Errorf("checks at +%s: never fired: %v", offset, states)
					continue
				}
				if took := firing - pending; took < c.rule.For || took > c.by {
					t.Errorf("checks at +%s: fired %s after pending, want %s to %s", offset, took, c.rule.For, c.by)
				}
			}
		})
	}
}

// A rate barely over its threshold is the case most easily lost, because each
// bucket is only just over its share.
func TestARateJustOverTheThresholdFiresOnTime(t *testing.T) {
	r := Rule{Stat: StatCount, Op: OpGT, Value: 590, For: 30 * time.Second}
	for _, offset := range checkOffsets {
		f := func(sec float64) []float64 { return []float64{1} } // 600 a minute
		states := watch(t, r, f, offset, 0, 200*time.Second)
		pending, firing := firstIn(states, StatePending, offset), firstIn(states, StateFiring, offset)
		if firing < 0 || firing-pending != r.For {
			t.Errorf("checks at +%s: pending %s, firing %s; want them %s apart", offset, pending, firing, r.For)
		}
	}
}

// A noisy average dips under the threshold in some buckets while the window
// stays over it. It must still fire, within a window of when it could have.
func TestANoisyButLastingAverageFires(t *testing.T) {
	r := Rule{Stat: StatAvg, Op: OpGT, Value: 50, For: 30 * time.Second}
	rng := rand.New(rand.NewPCG(5, 6))
	for i := 0; i < 50; i++ {
		var levels [40]float64
		for j := range levels {
			levels[j] = 58 + rng.NormFloat64()*15
		}
		f := steady(func(sec float64) float64 { return levels[int(sec/10)] })
		states := watch(t, r, f, 3*time.Second, 0, 300*time.Second)

		// Find a stretch pending or firing for For plus a window; it has to
		// have fired by the end of it.
		run, firedInRun := 0, false
		for _, st := range states {
			if st != StatePending && st != StateFiring {
				run, firedInRun = 0, false
				continue
			}
			run++
			firedInRun = firedInRun || st == StateFiring
			if run > 10 && !firedInRun {
				t.Fatalf("run %d: breached for %d checks without firing: %v", i, run, states)
			}
		}
	}
}

// Two problems at least for apart are taken as one that keeps coming back.
func TestARecurringProblemFires(t *testing.T) {
	f := counter(func(sec float64) float64 { return pick(sec == 75 || sec == 115, 5, 0) })
	if at := firstIn(watch(t, shedding, f, 3*time.Second, 0, 200*time.Second), StateFiring, 0); at < 0 {
		t.Error("a problem that came back 40s later never fired")
	}
}

// A reload that leaves the rule alone must not make it start gathering
// evidence again, nor fire on what it has.
func TestAReloadKeepsTheEvidence(t *testing.T) {
	for _, lasting := range []bool{false, true} {
		s := newStore()
		r := shedding
		r.Name, r.Metric = "r", "m"
		a, err := newAlerter(counterT0, s, []Rule{r})
		if err != nil {
			t.Fatal(err)
		}
		var got State
		_ = captureLog(t, func() {
			total := 0.0
			for sec := int64(0); sec <= 53; sec++ {
				if sec == 15 || lasting && sec > 15 {
					total++
				}
				recordAll(t, s, "m", []at{{sec * 1000, total}})
				now := counterT0.Add(time.Duration(sec) * time.Second)
				if sec%10 == 3 {
					a.evaluateAll(now)
				}
				if sec == 35 {
					if err := a.SetRules(now, []Rule{r}); err != nil {
						t.Fatal(err)
					}
				}
			}
			got = a.Snapshot()[0].State
		})
		want := StatePending
		if lasting {
			want = StateFiring
		}
		if got != want {
			t.Errorf("lasting = %v: %s after for elapsed, want %s", lasting, got, want)
		}
	}
}

// If the clock goes back, buckets from before it stay in memory, dated ahead
// (§50). They must not become the evidence newer data has to beat, or a real
// problem would wait for the clock to catch up.
func TestAClockGoingBackDoesNotHoldAnAlert(t *testing.T) {
	const back = -3600 // seconds
	for _, pendingFirst := range []bool{false, true} {
		s := newStore()
		a, err := newAlerter(counterT0, s, []Rule{{Name: "r", Metric: "m",
			Stat: StatMax, Op: OpGT, Value: 100, For: 30 * time.Second}})
		if err != nil {
			t.Fatal(err)
		}
		run := func(from, to int64, value float64) (fired int64) {
			for sec := from; sec <= to; sec++ {
				recordAll(t, s, "m", []at{{sec * 1000, value}})
				if sec%10 != 3 && sec%10 != -7 {
					continue
				}
				a.evaluateAll(counterT0.Add(time.Duration(sec) * time.Second))
				if a.Snapshot()[0].State == StateFiring {
					return sec
				}
			}
			return 0
		}

		_ = captureLog(t, func() {
			before := 20.0
			if pendingFirst {
				before = 900
			}
			run(0, 25, before)
			// Dropping in-memory state is not the fix (§50): it is still there.
			if fired := run(back, back+90, 900); fired == 0 {
				t.Errorf("pending first = %v: no alert 90s after the clock went back", pendingFirst)
			}
		})
	}
}

// On a real server For is measured by a clock that never goes back, while
// buckets go by the wall clock, which can. So For can run out on evidence from
// before the change. Simulated times have only one clock, so the state such a
// pass would find is written by hand.
func TestForRunningOutOnOldEvidenceStartsAgain(t *testing.T) {
	s := newStore()
	a, err := newAlerter(counterT0, s, []Rule{{Name: "r", Metric: "m",
		Stat: StatMax, Op: OpGT, Value: 100, For: 30 * time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	st := a.states["r"]
	st.State, st.Since, st.mark = StatePending, counterT0.Add(-time.Minute), counterT0.Unix()+3600

	_ = captureLog(t, func() {
		for sec := int64(0); sec <= 30; sec += 10 {
			recordAll(t, s, "m", []at{{sec * 1000, 900}})
			a.evaluateAll(counterT0.Add(time.Duration(sec) * time.Second))
			want := StatePending
			if sec == 30 {
				want = StateFiring
			}
			if got := a.Snapshot()[0].State; got != want {
				t.Errorf("%ds after the clock went back: %s, want %s", sec, got, want)
			}
		}
	})
}

// A window shorter than a bucket can hold nothing but the bucket still
// filling, which a rule on too little does not trust. It must look at the last
// finished one instead of waiting for one that never comes.
func TestTooLittleOverAShortWindowStillFires(t *testing.T) {
	for _, window := range []time.Duration{time.Second, 5 * time.Second, 9 * time.Second, 10 * time.Second} {
		for _, offset := range checkOffsets {
			r := Rule{Stat: StatCount, Op: OpLT, Value: 50, Window: window, For: 30 * time.Second}
			trickle := func(sec float64) []float64 {
				if onTheSecond(sec) {
					return []float64{1}
				}
				return nil
			}
			if at := firstIn(watch(t, r, trickle, offset, 0, 90*time.Second), StateFiring, offset); at < 0 {
				t.Errorf("count, window %s, checks at +%s: never fired", window, offset)
			}

			r.Stat = StatIncrease
			flat := counter(func(float64) float64 { return 0 })
			if at := firstIn(watch(t, r, flat, offset, 0, 90*time.Second), StateFiring, offset); at < 0 {
				t.Errorf("increase, window %s, checks at +%s: never fired", window, offset)
			}
		}
	}
}

// The same window must not turn a bucket that has only just begun into a lull.
func TestTooLittleOverAShortWindowIgnoresTheFillingBucket(t *testing.T) {
	r := Rule{Stat: StatCount, Op: OpLT, Value: 50, Window: 5 * time.Second, For: 30 * time.Second}
	healthy := func(float64) []float64 { return []float64{1} } // 100 a bucket
	for _, offset := range checkOffsets {
		if at := firstIn(watch(t, r, healthy, offset, 0, 200*time.Second), StateFiring, offset); at >= 0 {
			t.Errorf("checks at +%s: fired at %s on healthy traffic", offset, at)
		}
	}
}

// for is counted in whole buckets, and never in none: without that floor, a
// for under ten seconds would fire on the event that started it.
func TestAShortForStillNeedsANewerBucket(t *testing.T) {
	r := Rule{Stat: StatMax, Op: OpGT, Value: 100, For: 5 * time.Second}
	blip := steady(func(sec float64) float64 { return pick(sec == 75, 900, 20) })
	if at := firstIn(watch(t, r, blip, 3*time.Second, 0, 200*time.Second), StateFiring, 0); at >= 0 {
		t.Error("one sample fired a rule with for: 5s")
	}
}

// Buckets are ten seconds apart, so for: 25s asks for one 20s newer. Asking
// for 25 would really ask for 30, and so for longer than the rule did.
func TestForIsRoundedDownToWholeBuckets(t *testing.T) {
	s := newStore()
	recordAll(t, s, "m", []at{{0, 900}, {10000, 900}, {20000, 900}})
	r := Rule{Stat: StatMax, Op: OpGT, Value: 100}
	mark := counterT0.Unix()
	for hold, want := range map[time.Duration]bool{
		10 * time.Second: true, 20 * time.Second: true, 25 * time.Second: true,
		29 * time.Second: true, 30 * time.Second: false,
	} {
		r.For = hold
		if got := evidenceAt(s, "m", r, 30000).lasted(mark); got != want {
			t.Errorf("for %s with a bucket 20s newer: %v, want %v", hold, got, want)
		}
	}
}

// The guarantee behind the fix, over whole histories instead of single
// windows: however uneven the data, a window that goes on breaching fires.
func TestAWindowThatKeepsBreachingAlwaysFires(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	stats := []Stat{StatAvg, StatMax, StatMin, StatCount, StatP50, StatP90, StatP99, StatIncrease}
	ops := []Op{OpGT, OpGTE, OpLT, OpLTE}
	fired := map[Stat]int{}

	for i := 0; i < 1500; i++ {
		r := Rule{Stat: stats[i%len(stats)], Op: ops[rng.IntN(len(ops))],
			Window: time.Duration(1+rng.IntN(60)) * time.Second,
			For:    time.Duration(1+rng.IntN(45)) * time.Second}
		if r.additive() && r.wantsLess() {
			// Under ten seconds the verdict can come from a bucket that has
			// only just begun, next to a finished one with plenty in it. Not
			// firing is right there: see the short window tests.
			r.Window = max(r.Window, bucketWidth)
		}
		every := 1 + rng.IntN(80) // tenths of a second between reports
		burst := 1 + rng.IntN(5)
		thin := rng.Float64() * 0.7
		r.Value = 50
		if r.additive() {
			r.Value = float64(rng.IntN(200))
		}
		total, n := 0.0, 0
		f := func(sec float64) []float64 {
			if n++; n%every != 0 || rng.Float64() < thin {
				return nil
			}
			out := make([]float64, burst)
			for j := range out {
				out[j] = 50 + rng.NormFloat64()*20
				if r.Stat == StatIncrease {
					total += float64(rng.IntN(4))
					out[j] = total
				}
			}
			return out
		}

		// Every check needs newer evidence than the one that began it. That
		// is due once For and the whole window have passed, plus a bucket
		// for rounding at each end.
		states := watch(t, r, f, time.Duration(rng.IntN(100))*100*time.Millisecond, 0, 250*time.Second)
		limit := int((r.For+r.Window)/evalInterval) + 4
		pending := 0
		for _, st := range states {
			switch st {
			case StatePending:
				pending++
			case StateFiring:
				fired[r.Stat]++
				pending = 0
			default:
				pending = 0
			}
			if pending > limit {
				t.Fatalf("%s %s %v, window %s, for %s: still pending after %d checks\n%v",
					r.Stat, r.Op, r.Value, r.Window, r.For, pending, states)
			}
		}
	}
	for _, st := range stats {
		if fired[st] < 50 {
			t.Errorf("%s fired at only %d checks; the test proves little", st, fired[st])
		}
	}
}

package main

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

// evidenceAt is a rule's evidence some milliseconds after counterT0.
func evidenceAt(s *Store, name string, r Rule, ms int64) evidence {
	now := counterT0.Add(time.Duration(ms) * time.Millisecond)
	sh := s.shardFor(name)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return evidenceFrom(r, now, sh.aggs[name])
}

// counts plants n events of value 1 in each successive bucket.
func counts(t *testing.T, s *Store, perBucket ...int) {
	t.Helper()
	for i, n := range perBucket {
		for j := 0; j < n; j++ {
			recordAll(t, s, "m", []at{{int64(i)*10000 + int64(j)*10000/int64(n), 1}})
		}
	}
}

// Which bucket is the newest to breach alone, as an offset in seconds.
func TestNewestBreach(t *testing.T) {
	const none = -1
	cases := []struct {
		name string
		rule Rule
		data func(t *testing.T, s *Store)
		ms   int64
		want int64
	}{
		{"avg", Rule{Stat: StatAvg, Op: OpGT, Value: 5}, func(t *testing.T, s *Store) {
			recordAll(t, s, "m", []at{{0, 1}, {10000, 9}, {20000, 1}, {30000, 1}})
		}, 35000, 10},
		{"min below", Rule{Stat: StatMin, Op: OpLT, Value: 0}, func(t *testing.T, s *Store) {
			recordAll(t, s, "m", []at{{0, 1}, {10000, -9}, {20000, 1}})
		}, 25000, 10},
		{"p99", Rule{Stat: StatP99, Op: OpGT, Value: 500}, func(t *testing.T, s *Store) {
			recordAll(t, s, "m", []at{{0, 900}, {10000, 20}, {20000, 900}, {30000, 20}})
		}, 35000, 20},
		{"none", Rule{Stat: StatMax, Op: OpGT, Value: 5}, func(t *testing.T, s *Store) {
			recordAll(t, s, "m", []at{{0, 1}})
		}, 5000, none},
		{"no data", Rule{Stat: StatMax, Op: OpGT, Value: 5}, func(*testing.T, *Store) {}, 5000, none},

		// Additive stats are held to their share: 60 over four buckets is 15.
		{"count over its share", Rule{Stat: StatCount, Op: OpGT, Value: 60}, func(t *testing.T, s *Store) {
			counts(t, s, 40, 20, 10, 10)
		}, 40000, 10},
		{"the filling bucket is judged by the time it had", Rule{Stat: StatCount, Op: OpGT, Value: 50},
			func(t *testing.T, s *Store) {
				counts(t, s, 20, 20)
				recordAll(t, s, "m", []at{{20000, 1}, {20500, 1}, {20900, 1}})
			},
			21000, 20},
		{"the rise between buckets belongs to the later", Rule{Stat: StatIncrease, Op: OpGT, Value: 0},
			func(t *testing.T, s *Store) { recordAll(t, s, "m", []at{{0, 5}, {10000, 5}, {20000, 9}, {30000, 9}}) },
			35000, 20},

		// Too little: only whole buckets, and an empty one counts.
		{"the filling bucket is not a lull", Rule{Stat: StatCount, Op: OpLT, Value: 700},
			func(t *testing.T, s *Store) { counts(t, s, 200, 200, 200, 200, 200, 200, 1) }, 60100, none},
		{"an empty bucket is", Rule{Stat: StatCount, Op: OpLT, Value: 700},
			func(t *testing.T, s *Store) { counts(t, s, 200, 200, 200, 0, 200, 200, 1) }, 60100, 30},
		{"a flat counter is not rising", Rule{Stat: StatIncrease, Op: OpLT, Value: 30},
			func(t *testing.T, s *Store) {
				recordAll(t, s, "m", []at{{0, 0}, {10000, 20}, {20000, 20}, {30000, 40}, {40000, 40}})
			},
			41000, 20},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := newStore()
			c.data(t, s)
			got, ok := evidenceAt(s, "m", c.rule, c.ms).newestBreach()
			if got -= counterT0.Unix(); !ok {
				got = none
			}
			if got != c.want {
				t.Errorf("newest breach at %+ds, want %+ds", got, c.want)
			}
		})
	}
}

func TestBreachesAfter(t *testing.T) {
	s := newStore()
	recordAll(t, s, "m", []at{{0, 1}, {10000, 90}, {20000, 1}, {30000, 8}, {31000, 8}})
	r := Rule{Stat: StatAvg, Op: OpGT, Value: 5}
	for after, want := range map[int64]bool{-10: true, 0: true, 10: true, 20: true, 30: false} {
		if got := evidenceAt(s, "m", r, 35000).breachesAfter(counterT0.Unix() + after); got != want {
			t.Errorf("after +%ds: %v, want %v", after, got, want)
		}
	}
	r.Value = 6 // 1, 8 and 8 average 5.67
	if evidenceAt(s, "m", r, 35000).breachesAfter(counterT0.Unix() + 10) {
		t.Error("the data after the spike breached a threshold it is under")
	}
}

// The marked bucket is not newer than itself, for the stats that are shared
// out between buckets too.
func TestBreachesAfterLeavesOutTheMarkedBucket(t *testing.T) {
	s := newStore()
	counts(t, s, 100, 1)
	r := Rule{Stat: StatCount, Op: OpGT, Value: 60}
	for after, want := range map[int64]bool{-10: true, 0: false} {
		if got := evidenceAt(s, "m", r, 20000).breachesAfter(counterT0.Unix() + after); got != want {
			t.Errorf("after +%ds: %v, want %v", after, got, want)
		}
	}

	// Nothing newer is not a count of zero that reaches a share of zero.
	r = Rule{Stat: StatCount, Op: OpGTE, Value: 60}
	if evidenceAt(s, "m", r, 20000).breachesAfter(counterT0.Unix() + 10) {
		t.Error("no data at all breached the rule")
	}
}

// With no bucket to point at, the mark is the newest there is, and with no
// buckets either, it is the present.
func TestMarkWithoutABreachingBucket(t *testing.T) {
	r := Rule{Stat: StatMax, Op: OpGT, Value: 100}
	s := newStore()
	if got := evidenceAt(s, "m", r, 35000).mark() - counterT0.Unix(); got != 30 {
		t.Errorf("no data: mark at %+ds, want +30s", got)
	}
	recordAll(t, s, "m", []at{{0, 1}, {10000, 1}})
	if got := evidenceAt(s, "m", r, 35000).mark() - counterT0.Unix(); got != 10 {
		t.Errorf("nothing breaching: mark at %+ds, want +10s", got)
	}
}

// A sender's clock may run up to ten seconds ahead (§16), which is the next
// bucket. That one counts. Any later one predates the clock going back.
func TestEvidenceReachesTheNextBucketAndNoFurther(t *testing.T) {
	r := Rule{Stat: StatMax, Op: OpGT, Value: 100}
	s := newStore()
	recordAll(t, s, "m", []at{{0, 1}, {10000, 900}, {20000, 900}})
	if got, ok := evidenceAt(s, "m", r, 5000).newestBreach(); !ok || got-counterT0.Unix() != 10 {
		t.Errorf("newest breach at %+ds (found: %v), want +10s", got-counterT0.Unix(), ok)
	}
}

// A steady rate just over the threshold has to breach in every bucket and
// every run of buckets, wherever in a bucket the check lands. If it did not,
// a real problem would wait for the first bucket to leave the window.
func TestASteadyRateBreachesEverywhere(t *testing.T) {
	for _, ms := range []int64{60100, 63000, 65000, 69900} {
		seen := ms/100 + 1 // events so far
		s := newStore()
		for i := int64(0); i < seen; i++ {
			recordAll(t, s, "m", []at{{i * 100, 1}})
		}
		r := Rule{Stat: StatCount, Op: OpGT, Value: float64(seen) - 2}
		e := evidenceAt(s, "m", r, ms)
		if got, _ := e.newestBreach(); got != counterT0.Unix()+60 {
			t.Errorf("check at %dms: newest breach %+ds, want the bucket still filling", ms, got-counterT0.Unix())
		}
		for after := int64(0); after < 60; after += 10 {
			if !e.breachesAfter(counterT0.Unix() + after) {
				t.Errorf("check at %dms: the data after +%ds is under its share", ms, after)
			}
		}
	}
}

// The property the fix rests on: if a window breaches, so does some bucket in
// it, whatever the data. Without it a real problem might never fire.
func TestABreachingWindowHasABreachingBucket(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	stats := []Stat{StatAvg, StatMax, StatMin, StatCount, StatP50, StatP90, StatP99, StatIncrease}
	ops := []Op{OpGT, OpGTE, OpLT, OpLTE}
	breaches := map[Stat]int{}

	for i := 0; i < 20000; i++ {
		s := newStore()
		check := 60000 + rng.Int64N(10000)
		level, spread := rng.Float64()*100, rng.Float64()*100
		for n := rng.IntN(40) + 1; n > 0; n-- {
			recordAll(t, s, "m", []at{{rng.Int64N(check + 1), math.Round(level + spread*rng.NormFloat64())}})
		}

		r := Rule{Metric: "m", Stat: stats[rng.IntN(len(stats))], Op: ops[rng.IntN(len(ops))]}
		now := counterT0.Add(time.Duration(check) * time.Millisecond)
		agg, ok, _ := s.ruleWindow(r, now)
		if !ok {
			continue
		}
		v := r.statValue(agg)
		r.Value = v + float64(rng.IntN(5)-2)*rng.Float64()*10 // near, over, under and exactly on
		if !r.breached(v) {
			continue
		}
		// An average landing on the threshold is decided by float rounding,
		// which merging in another order can change.
		if r.Stat == StatAvg && math.Abs(v-r.Value) < 1e-9 {
			continue
		}
		e := evidenceAt(s, "m", r, check)
		if r.Stat == StatIncrease && r.wantsLess() && len(e.portions()) == 0 {
			continue // no finished bucket holds data yet, so there is nothing to judge
		}
		breaches[r.Stat]++

		if _, ok := e.newestBreach(); !ok {
			t.Fatalf("%s %s %v breaches at %v, but no bucket does: %+v", r.Stat, r.Op, r.Value, v, e.portions())
		}
		if !e.breachesAfter(e.cutoff - 1) {
			t.Fatalf("%s %s %v breaches at %v, but all of its buckets together do not", r.Stat, r.Op, r.Value, v)
		}
	}
	for _, st := range stats {
		if breaches[st] < 200 {
			t.Errorf("only %d breaching windows for %s; the test proves little", breaches[st], st)
		}
	}
}

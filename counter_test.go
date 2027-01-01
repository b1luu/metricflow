package main

import (
	"testing"
	"time"
)

// at is one event: a value, and when it happened in milliseconds.
type at struct {
	ms int64
	v  float64
}

// counterT0 is a bucket boundary, so an offset under 10 000 ms is in one bucket.
var counterT0 = time.Unix(1_800_000_000, 0)

// recordAll records events in the order given, which need not be time order.
func recordAll(t *testing.T, s *Store, name string, events []at) {
	t.Helper()
	for _, e := range events {
		ts := counterT0.UnixMilli() + e.ms
		if err := s.record(time.UnixMilli(ts), Event{Name: name, Value: e.v, TS: ts}); err != nil {
			t.Fatal(err)
		}
	}
}

// The ends of a bucket follow event time, not arrival.
func TestABucketKeepsItsPathInEventOrder(t *testing.T) {
	cases := []struct {
		name              string
		events            []at
		first, last, rise float64
		firstMS, lastMS   int64
	}{
		{"one event", []at{{5, 10}}, 10, 10, 0, 5, 5},
		{"climbing", []at{{1, 10}, {2, 12}, {3, 17}}, 10, 17, 7, 1, 3},
		{"flat", []at{{1, 10}, {2, 10}, {3, 10}}, 10, 10, 0, 1, 3},
		{"an older event extends the start", []at{{5, 12}, {6, 13}, {1, 10}}, 10, 13, 3, 1, 6},
		{"a late event in the middle is ignored", []at{{1, 10}, {9, 20}, {5, 15}}, 10, 20, 10, 1, 9},
		{"a higher value in the same millisecond", []at{{1, 10}, {1, 12}}, 10, 12, 2, 1, 1},
		{"a lower value in the same millisecond", []at{{1, 10}, {2, 14}, {2, 12}}, 10, 14, 4, 1, 2},
		{"a lower value in the first millisecond", []at{{1, 10}, {2, 14}, {1, 8}}, 10, 14, 4, 1, 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := newStore()
			recordAll(t, s, "c", c.events)
			p := bucketOf(s, "c", counterT0.Unix()).path
			base := counterT0.UnixMilli()
			want := path{c.first, c.last, base + c.firstMS, base + c.lastMS, c.rise}
			if p != want {
				t.Errorf("path = %+v, want %+v", p, want)
			}
		})
	}
}

// A bucket that lost its order must not claim to have found it again: the
// events that arrive next say nothing about the ones already merged.
func TestAnUnknownPathStaysUnknown(t *testing.T) {
	s := newStore()
	key := counterT0.Unix()
	seedBucket(s, "c", key, &Agg{Count: 2, Sum: 30, Min: 10, Max: 20})
	recordAll(t, s, "c", []at{{9000, 25}})

	a := bucketOf(s, "c", counterT0.Unix())
	if a.path.known() {
		t.Errorf("path = %+v, want it still unknown", a.path)
	}
	if got := a.ordered(); got.first != 10 || got.last != 25 || got.rise != 15 {
		t.Errorf("fallback = %+v, want min 10 to max 25, a rise of 15", got)
	}
}

// Ingest is the hot path, and keeping the order must not cost it an
// allocation (§40).
func TestKeepingThePathAllocatesNothing(t *testing.T) {
	s := newStore()
	name, ts := []byte("c"), counterT0.UnixMilli()
	v := 0.0
	record := func() {
		v++
		ts++
		if err := s.recordForName(counterT0, nil, name, Event{Value: 1000 + float64(int(v)%2), TS: ts}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 10; i++ {
		record()
	}
	if n := testing.AllocsPerRun(1000, record); n != 0 {
		t.Errorf("recording an existing metric allocated %v times", n)
	}
}

// increaseAt evaluates an increase rule the way the alerter does.
func increaseAt(t *testing.T, s *Store, name string, ms int64, r Rule) (State, float64) {
	t.Helper()
	r.Stat = StatIncrease
	now := counterT0.Add(time.Duration(ms) * time.Millisecond)
	r.Metric = name
	agg, ok, _ := s.ruleWindow(r, now)
	return evaluate(r, agg, ok)
}

// An increase is how far a counter climbed. A process that restarts begins
// again from zero, so its counter falling is a restart, not a rise.
func TestIncreaseSurvivesACounterReset(t *testing.T) {
	cases := []struct {
		name   string
		events []at
		want   float64
	}{
		{"no reset", []at{{0, 100}, {1000, 105}, {2000, 109}}, 9},
		{"flat", []at{{0, 5000}, {1000, 5000}, {11000, 5000}}, 0},
		{"one sample", []at{{0, 5000}}, 0},
		{"one sample per bucket", []at{{0, 100}, {10000, 130}, {20000, 160}}, 60},

		// A reset, wherever it falls.
		{"inside a bucket", []at{{0, 100000}, {1000, 100001}, {2000, 100002},
			{3000, 0}, {4000, 1}, {5000, 2}}, 4},
		{"across a bucket boundary", []at{{8000, 5000}, {9000, 5010}, {10000, 0}, {11000, 7}}, 17},
		{"one sample per bucket, with a reset", []at{{0, 100}, {10000, 130}, {20000, 4}, {30000, 9}}, 39},
		{"across a gap", []at{{0, 5000}, {40000, 3}}, 3},
		{"several", []at{{0, 500}, {1000, 0}, {2000, 40}, {3000, 1}, {12000, 6}, {21000, 2}}, 48},
		{"first seen above zero", []at{{0, 9000}, {1000, 250}, {2000, 260}}, 260},
		{"never less than zero", []at{{0, 10}, {1000, -50}, {2000, -50}}, 0},

		// Either side of half. Exactly half is not below it.
		{"just below half is a reset", []at{{0, 1000}, {1000, 499}}, 499},
		{"half is not", []at{{0, 1000}, {1000, 500}}, 0},
		{"just above half is not", []at{{0, 1000}, {1000, 501}}, 0},

		// Out-of-order data is not a reset.
		{"a small drop inside a bucket", []at{{0, 1000}, {1000, 1002}, {2000, 1001}, {3000, 1003}}, 3},
		{"an older event extending the start", []at{{3000, 1002}, {4000, 1003}, {1000, 1000}}, 3},
		{"a reset found by an older event", []at{{3000, 2}, {4000, 3}, {1000, 1000}}, 3},
		{"a late event in the middle", []at{{0, 1000}, {4000, 1004}, {2000, 1002}}, 4},
		{"a lower value in the same millisecond", []at{{0, 1000}, {1000, 1004}, {1000, 3}}, 4},
		{"buckets arriving newest first", []at{{20000, 120}, {10000, 110}, {0, 100}}, 20},

		// Known to read high, by the size of the drop: only a bucket's ends
		// are kept, so the next one cannot tell where the counter had been.
		{"a small drop across a boundary", []at{{8000, 1000}, {9000, 1002}, {10000, 1001}, {11000, 1003}}, 4},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := newStore()
			recordAll(t, s, "c", c.events)
			if _, got := increaseAt(t, s, "c", 45000, Rule{Op: OpGT}); got != c.want {
				t.Errorf("increase = %v, want %v", got, c.want)
			}
		})
	}
}

// The bug as an operator meets it, and the alert that must still arrive.
func TestARestartDoesNotFireAnIncreaseRuleButARealRiseDoes(t *testing.T) {
	r := Rule{Op: OpGT, Value: 100}

	s := newStore()
	recordAll(t, s, "c", []at{{0, 100000}, {1000, 100002}, {2000, 0}, {3000, 2}})
	if st, v := increaseAt(t, s, "c", 5000, r); st != StateOK {
		t.Errorf("a restart: %s at %v, want ok", st, v)
	}

	recordAll(t, s, "c", []at{{4000, 150}})
	if st, v := increaseAt(t, s, "c", 5000, r); st != StateFiring || v != 152 {
		t.Errorf("150 errors straight after a restart: %s at %v, want firing at 152", st, v)
	}
}

// Only the window counts, including for the rise between buckets.
func TestIncreaseStopsAtTheWindow(t *testing.T) {
	s := newStore()
	recordAll(t, s, "c", []at{{0, 0}, {10000, 1000}, {20000, 1005}, {30000, 1010}})
	if _, got := increaseAt(t, s, "c", 35000, Rule{Op: OpGT, Window: 10 * time.Second}); got != 5 {
		t.Errorf("increase over 10s = %v, want 5: the jump to 1000 was earlier", got)
	}
}

// Buckets with no order are measured from their minimum to their maximum,
// and their neighbours still see a reset between them.
func TestIncreaseWithBucketsOfUnknownOrder(t *testing.T) {
	key := counterT0.Unix()
	s := newStore()
	seedBucket(s, "c", key, &Agg{Count: 2, Sum: 5010, Min: 5000, Max: 5010})
	seedBucket(s, "c", key+10, &Agg{Count: 2, Sum: 3, Min: 0, Max: 3})
	recordAll(t, s, "c", []at{{20000, 8}, {21000, 9}})
	if _, got := increaseAt(t, s, "c", 25000, Rule{Op: OpGT}); got != 10+0+3+5+1 {
		t.Errorf("increase = %v, want 19", got)
	}
}

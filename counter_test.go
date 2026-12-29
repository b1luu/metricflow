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

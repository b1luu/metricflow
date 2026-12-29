package main

// Telling a breach that lasts from one that only lingers.
//
// A rule's window goes on breaching for as long as one bad event stays inside
// it, up to seventy seconds for a full window. So For cannot be satisfied by
// the window alone: it has to be shown newer data that is bad in its own
// right. See DESIGN.md §51.

import (
	"slices"
	"time"
)

// evidence is a rule's window, one bucket at a time.
type evidence struct {
	rule   Rule
	now    time.Time
	cutoff int64

	buckets []bucketAgg // the buckets that hold data, oldest first
}

// evidenceFrom copies what judging r bucket by bucket needs. It must be
// called with the shard locked, so that it describes the same moment as the
// merged window. Histograms are copied only for the stats that read them, and
// sorted later, once the lock is gone (§23).
func evidenceFrom(r Rule, now time.Time, series map[int64]*Agg) evidence {
	e := evidence{rule: r, now: now, cutoff: windowStart(now, r.lookback())}
	for start, a := range series {
		if start < e.cutoff {
			continue
		}
		c := *a
		c.h = nil
		if r.Stat == StatP50 || r.Stat == StatP90 || r.Stat == StatP99 {
			c.h = &hist{}
			c.h.merge(a.h)
		}
		e.buckets = append(e.buckets, bucketAgg{start: start, agg: c})
	}
	slices.SortFunc(e.buckets, func(a, b bucketAgg) int { return int(a.start - b.start) })
	return e
}

// additive reports whether a stat grows with the length of the window, so
// that one bucket has to be held to a share of the threshold, not all of it.
func (r Rule) additive() bool { return r.Stat == StatCount || r.Stat == StatIncrease }

// wantsLess reports whether a rule fires on too little rather than too much.
func (r Rule) wantsLess() bool { return r.Op == OpLT || r.Op == OpLTE }

// breachedShare is breached for part of a window: weight out of total.
func (r Rule) breachedShare(v, weight, total float64) bool {
	r.Value *= weight / total
	return r.breached(v)
}

// portion is what one bucket adds to an additive stat, and how much of a
// whole bucket's time it had to add it in.
type portion struct {
	start  int64
	v      float64
	weight float64
}

// portions splits an additive stat between buckets, oldest first. Added
// together they make the window's own value, except as noted below.
//
// The bucket still filling is weighed by how much of it has passed, or a
// steady rate would look low in it. A rule on too little leaves it out: early
// in a bucket nearly everything looks like too little.
//
// Such a rule on count also has to see the buckets that are not there. No
// events is the strongest evidence there is that traffic stopped.
func (e evidence) portions() []portion {
	width := int64(bucketWidth / time.Second)
	out := make([]portion, 0, numBuckets+2)

	value := func(i int) float64 {
		a := &e.buckets[i].agg
		if e.rule.Stat == StatCount {
			return float64(a.Count)
		}
		p := a.ordered()
		v := p.rise
		if i > 0 {
			// The rise between two buckets was seen by the later one.
			between, _ := step(e.buckets[i-1].agg.ordered().last, p.first)
			v += between
		}
		return v
	}

	if !e.rule.wantsLess() {
		for i, b := range e.buckets {
			passed := e.now.Sub(time.Unix(b.start, 0)).Seconds() / bucketWidth.Seconds()
			out = append(out, portion{b.start, value(i), min(1, max(0, passed))})
		}
		return out
	}

	i := 0
	for start := e.cutoff; start+width <= e.now.Unix(); start += width {
		for i < len(e.buckets) && e.buckets[i].start < start {
			i++
		}
		switch {
		case i < len(e.buckets) && e.buckets[i].start == start:
			out = append(out, portion{start, value(i), 1})
		case e.rule.Stat == StatCount:
			out = append(out, portion{start, 0, 1})
		}
	}
	return out
}

func sumPortions(ps []portion) (v, weight float64) {
	for _, p := range ps {
		v += p.v
		weight += p.weight
	}
	return v, weight
}

// newestBreach is the start of the newest bucket that breaches the rule on
// its own.
//
// If the window breaches, some bucket in it does: an average cannot be above
// a line that every part of it is below, and likewise for the other stats. So
// while a breach goes on, this keeps moving forward, and a rule waiting for it
// to move cannot wait for ever.
func (e evidence) newestBreach() (start int64, ok bool) {
	if e.rule.additive() {
		ps := e.portions()
		_, total := sumPortions(ps)
		for _, p := range slices.Backward(ps) {
			if total > 0 && e.rule.breachedShare(p.v, p.weight, total) {
				return p.start, true
			}
		}
		return 0, false
	}
	for _, b := range slices.Backward(e.buckets) {
		if e.rule.breached(e.rule.statValue(b.agg)) {
			return b.start, true
		}
	}
	return 0, false
}

// breachesAfter reports whether everything newer than one bucket, taken
// together, breaches the rule.
func (e evidence) breachesAfter(start int64) bool {
	if e.rule.additive() {
		ps := e.portions()
		_, total := sumPortions(ps)
		v, weight := sumPortions(slices.DeleteFunc(ps, func(p portion) bool { return p.start <= start }))
		return weight > 0 && e.rule.breachedShare(v, weight, total)
	}

	newer := make(map[int64]*Agg, len(e.buckets))
	for i := range e.buckets {
		newer[e.buckets[i].start] = &e.buckets[i].agg
	}
	merged, ok := mergeBuckets(newer, start+1)
	return ok && e.rule.breached(e.rule.statValue(merged))
}

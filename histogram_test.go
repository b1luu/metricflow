package main

import (
	"math"
	"testing"
	"time"
)

// The whole guarantee in one test: whatever magnitude you feed in, the
// value that comes back out is within relAccuracy of it. This is what
// justifies log-bucketing over the linear histogram loadgen uses - it holds
// at 0.001 and at 1e9 alike, which no fixed bucket width can manage.
func TestBucketRelativeErrorIsBounded(t *testing.T) {
	magnitudes := []float64{
		1e-9, 1e-6, 0.001, 0.05, 0.5, 1, 1.5, 9.99,
		42, 100, 512.5, 9999, 1e6, 1.23e9,
	}
	for _, v := range magnitudes {
		got := bucketValue(bucketIndex(v))
		relErr := math.Abs(got-v) / v
		if relErr > relAccuracy {
			t.Errorf("value %g -> bucket %d -> %g: relative error %.4f exceeds %.4f",
				v, bucketIndex(v), got, relErr, relAccuracy)
		}
	}
}

// Bucketing must be monotonic, or quantiles computed by walking buckets in
// index order would be walking them out of value order.
func TestBucketIndexIsMonotonic(t *testing.T) {
	prev := bucketIndex(minMagnitude)
	for v := minMagnitude * 2; v < 1e9; v *= 1.7 {
		got := bucketIndex(v)
		if got < prev {
			t.Fatalf("bucketIndex(%g) = %d, went backwards from %d", v, got, prev)
		}
		prev = got
	}
}

// Values close together should share a bucket (that's the compression);
// values far apart must not (that's the accuracy).
func TestBucketIndexSeparatesByMagnitude(t *testing.T) {
	if bucketIndex(100) != bucketIndex(100.5) {
		t.Errorf("100 and 100.5 are within 1%% but landed in different buckets")
	}
	if bucketIndex(100) == bucketIndex(200) {
		t.Errorf("100 and 200 collapsed into one bucket; accuracy would be 100%%")
	}
}

// bucketValue must invert bucketIndex: feeding a bucket's own representative
// back in has to return the same bucket, or merging and re-reading would
// drift a little further every time.
func TestBucketValueRoundTrips(t *testing.T) {
	for i := int32(-400); i <= 400; i += 7 {
		v := bucketValue(i)
		if got := bucketIndex(v); got != i {
			t.Errorf("bucket %d -> value %g -> bucket %d", i, v, got)
		}
	}
}

// --- hist: storage and quantiles ---

// within reports whether got is inside the accuracy guarantee of want.
func within(got, want float64) bool {
	if want == 0 {
		return got == 0
	}
	return math.Abs(got-want)/math.Abs(want) <= relAccuracy
}

func TestHistQuantilesOverAUniformRange(t *testing.T) {
	var h hist
	for i := 1; i <= 1000; i++ {
		h.add(float64(i))
	}

	cases := []struct{ q, want float64 }{
		{0.00, 1},
		{0.50, 501},
		{0.90, 901},
		{0.99, 991},
		{1.00, 1000},
	}
	for _, c := range cases {
		if got := h.quantile(c.q); !within(got, c.want) {
			t.Errorf("quantile(%.2f) = %g, want %g within %.0f%%",
				c.q, got, c.want, relAccuracy*100)
		}
	}
	if h.count != 1000 {
		t.Errorf("count = %d, want 1000", h.count)
	}
}

// The reason for log buckets: accuracy has to hold at every magnitude, not
// just the one the buckets were sized for.
func TestHistAccuracyAcrossMagnitudes(t *testing.T) {
	for _, scale := range []float64{1e-6, 0.01, 1, 1000, 1e8} {
		var h hist
		for i := 1; i <= 100; i++ {
			h.add(scale * float64(i))
		}
		want := scale * 51
		if got := h.quantile(0.5); !within(got, want) {
			t.Errorf("scale %g: median = %g, want %g", scale, got, want)
		}
	}
}

// Negative values are a supported case (§4), so they need real ordering:
// the median of -100..-1 is a negative number near the middle, not zero.
func TestHistHandlesNegatives(t *testing.T) {
	var h hist
	for i := 1; i <= 100; i++ {
		h.add(-float64(i))
	}

	// Ascending order is -100 .. -1, so the 51st value is -50.
	if got := h.quantile(0.5); !within(got, -50) {
		t.Errorf("median = %g, want about -50", got)
	}
	if got := h.quantile(0); !within(got, -100) {
		t.Errorf("min = %g, want about -100", got)
	}
	if got := h.quantile(1); !within(got, -1) {
		t.Errorf("max = %g, want about -1", got)
	}
	if h.pos != nil {
		t.Error("an all-negative metric allocated a positive bucket map")
	}
}

// Mixed signs must sort across the zero boundary correctly.
func TestHistOrdersNegativesZerosAndPositives(t *testing.T) {
	var h hist
	h.add(-10)
	h.add(0)
	h.add(10)

	if got := h.quantile(0); !within(got, -10) {
		t.Errorf("lowest = %g, want -10", got)
	}
	if got := h.quantile(0.5); got != 0 {
		t.Errorf("median = %g, want exactly 0", got)
	}
	if got := h.quantile(1); !within(got, 10) {
		t.Errorf("highest = %g, want 10", got)
	}
}

// Anything indistinguishable from zero is counted as zero rather than given
// a bucket, or the index range would be unbounded below.
func TestHistTreatsTinyValuesAsZero(t *testing.T) {
	var h hist
	h.add(0)
	h.add(minMagnitude / 100)
	h.add(-minMagnitude / 100)

	if h.zeros != 3 {
		t.Errorf("zeros = %d, want 3", h.zeros)
	}
	if h.pos != nil || h.neg != nil {
		t.Error("tiny values allocated magnitude buckets")
	}
}

// Merging is what lets a windowed query combine time buckets (§8), so it
// must be exact and must not depend on which side started empty.
func TestHistMergeIsExact(t *testing.T) {
	var a, b hist
	for i := 1; i <= 500; i++ {
		a.add(float64(i))
	}
	for i := 501; i <= 1000; i++ {
		b.add(float64(i))
	}
	a.merge(&b)

	var whole hist
	for i := 1; i <= 1000; i++ {
		whole.add(float64(i))
	}

	if a.count != whole.count {
		t.Fatalf("merged count = %d, want %d", a.count, whole.count)
	}
	for _, q := range []float64{0, 0.25, 0.5, 0.9, 0.99, 1} {
		if got, want := a.quantile(q), whole.quantile(q); got != want {
			t.Errorf("q%.2f: merged %g != whole %g", q, got, want)
		}
	}
}

func TestHistMergeIntoEmptyAndNil(t *testing.T) {
	var src hist
	src.add(5)
	src.add(-5)
	src.add(0)

	var dst hist
	dst.merge(&src)
	if dst.count != 3 {
		t.Errorf("merge into empty: count = %d, want 3", dst.count)
	}

	dst.merge(nil) // must not panic
	if dst.count != 3 {
		t.Errorf("merging nil changed count to %d", dst.count)
	}
}

func TestHistEmptyQuantileIsZero(t *testing.T) {
	var h hist
	if got := h.quantile(0.5); got != 0 {
		t.Errorf("empty quantile = %g, want 0", got)
	}
	var nilHist *hist
	if got := nilHist.quantile(0.5); got != 0 {
		t.Errorf("nil quantile = %g, want 0", got)
	}
}

// A skewed distribution is the realistic case - most requests fast, a few
// slow - and it's where a median alone misleads.
func TestHistCapturesATail(t *testing.T) {
	var h hist
	for i := 0; i < 990; i++ {
		h.add(10) // the bulk
	}
	for i := 0; i < 10; i++ {
		h.add(5000) // the tail
	}

	if got := h.quantile(0.5); !within(got, 10) {
		t.Errorf("median = %g, want 10 (the bulk)", got)
	}
	if got := h.quantile(0.999); !within(got, 5000) {
		t.Errorf("p99.9 = %g, want 5000 (the tail the average would hide)", got)
	}
}

// --- record populates the distribution ---

func TestRecordBuildsADistribution(t *testing.T) {
	s := newStore()
	now := time.Now()
	for i := 1; i <= 1000; i++ {
		s.record(now, Event{Name: "latency", Value: float64(i), TS: now.UnixMilli()})
	}

	a := bucketOf(s, "latency", now.Truncate(bucketWidth).Unix())

	if a.h == nil {
		t.Fatal("record did not build a histogram")
	}
	if a.h.count != int64(a.Count) {
		t.Errorf("histogram count %d != Agg.Count %d", a.h.count, a.Count)
	}
	if got := a.h.quantile(0.99); !within(got, 991) {
		t.Errorf("p99 = %g, want about 991", got)
	}
}

// A bucket seeded without a histogram must not panic when a real event
// lands in it - the summary numbers stay correct either way.
func TestRecordSurvivesASeededBucketWithNoHistogram(t *testing.T) {
	s := newStore()
	now := time.Now()
	key := now.Truncate(bucketWidth).Unix()

	seedBucket(s, "cpu.load", key, &Agg{Count: 1, Sum: 5, Min: 5, Max: 5}) // no h

	s.record(now, Event{Name: "cpu.load", Value: 7, TS: now.UnixMilli()})

	a := bucketOf(s, "cpu.load", key)
	if a.Count != 2 || a.Sum != 12 || a.Max != 7 {
		t.Errorf("summary numbers wrong after seeding: %+v", a)
	}
	if a.h == nil || a.h.count != 1 {
		t.Errorf("histogram should hold only the recorded event, got %+v", a.h)
	}
}

// --- merging across time buckets ---

// The windowed query has to combine several 10s buckets (§8). Percentiles
// over the merge must match percentiles over the same data recorded into a
// single bucket, or the window boundary would change the answer.
func TestMergeBucketsCombinesDistributions(t *testing.T) {
	s := newStore()
	base := time.Now().Truncate(bucketWidth)

	// 300 values spread across three consecutive time buckets.
	for i := 1; i <= 300; i++ {
		at := base.Add(time.Duration((i-1)/100) * bucketWidth)
		s.record(at, Event{Name: "latency", Value: float64(i), TS: at.UnixMilli()})
	}

	got, ok := mergeAll(s, "latency")
	if !ok {
		t.Fatal("no data")
	}

	var whole hist
	for i := 1; i <= 300; i++ {
		whole.add(float64(i))
	}

	if got.h.count != 300 {
		t.Errorf("merged count = %d, want 300", got.h.count)
	}
	for _, q := range []float64{0, 0.5, 0.9, 0.99, 1} {
		if a, b := got.h.quantile(q), whole.quantile(q); a != b {
			t.Errorf("q%.2f across buckets = %g, single bucket = %g", q, a, b)
		}
	}
}

// The aliasing hazard the pointer field exists to guard. A merge result
// escapes while the store's buckets stay live; if it shared their
// histogram, writing to the result would corrupt the store.
func TestMergeBucketsDoesNotAliasStoredHistograms(t *testing.T) {
	s := newStore()
	now := time.Now()
	s.record(now, Event{Name: "cpu.load", Value: 1, TS: now.UnixMilli()})

	stored := bucketOf(s, "cpu.load", now.Truncate(bucketWidth).Unix())
	got, _ := mergeAll(s, "cpu.load")

	if got.h == stored.h {
		t.Fatal("merge returned the stored histogram itself, not a copy")
	}

	// Mutating the result must leave the store untouched.
	got.h.add(999)
	if stored.h.count != 1 {
		t.Errorf("writing to the merge result changed the store: count = %d, want 1",
			stored.h.count)
	}
}

// Merging must tolerate buckets that carry no histogram at all.
func TestMergeBucketsHandlesHistogramlessBuckets(t *testing.T) {
	s := newStore()
	seedBucket(s, "m", bucketAt(0), &Agg{Count: 5, Sum: 25, Min: 5, Max: 5}) // no h

	got, ok := mergeAll(s, "m")

	if !ok || got.Count != 5 {
		t.Fatalf("summary merge broke: %+v ok=%v", got, ok)
	}
	if got.h == nil || got.h.count != 0 {
		t.Errorf("expected an empty histogram, got %+v", got.h)
	}
}

// --- /stats reports percentiles ---

func TestStatsHandlerReportsPercentiles(t *testing.T) {
	s := newStore()
	now := time.Now()

	// A skewed shape: mostly fast, with a slow tail. This is exactly the
	// case an average hides and a p99 exposes.
	for i := 0; i < 990; i++ {
		s.record(now, Event{Name: "http.latency_ms", Value: 10, TS: now.UnixMilli()})
	}
	for i := 0; i < 10; i++ {
		s.record(now, Event{Name: "http.latency_ms", Value: 5000, TS: now.UnixMilli()})
	}

	m := getStats(t, s, "").Metrics["http.latency_ms"]

	if !within(m.P50, 10) {
		t.Errorf("p50 = %g, want about 10", m.P50)
	}
	if !within(m.P90, 10) {
		t.Errorf("p90 = %g, want about 10", m.P90)
	}
	if !within(m.P99, 5000) {
		t.Errorf("p99 = %g, want about 5000 - the tail is the point", m.P99)
	}
	// The average is dragged up by the tail without describing either part.
	if m.Avg < 50 || m.Avg > 70 {
		t.Errorf("avg = %g, expected it stranded between the two modes", m.Avg)
	}
}

// Percentiles must respect the query window like every other statistic.
func TestStatsPercentilesRespectTheWindow(t *testing.T) {
	s := newStore()
	now := time.Now()

	// Old, slow values; recent, fast ones.
	old := now.Add(-40 * time.Second)
	for i := 0; i < 100; i++ {
		s.record(old, Event{Name: "latency", Value: 9000, TS: old.UnixMilli()})
	}
	for i := 0; i < 100; i++ {
		s.record(now, Event{Name: "latency", Value: 10, TS: now.UnixMilli()})
	}

	wide := getStats(t, s, "").Metrics["latency"]
	if !within(wide.P99, 9000) {
		t.Errorf("full window p99 = %g, want about 9000", wide.P99)
	}

	narrow := getStats(t, s, "?window=20s").Metrics["latency"]
	if !within(narrow.P99, 10) {
		t.Errorf("20s window p99 = %g, want about 10 - the old values are outside it", narrow.P99)
	}
}

// A metric whose buckets were seeded without histograms still answers, with
// zeros rather than a panic.
func TestStatsPercentilesWithoutADistribution(t *testing.T) {
	s := newStore()
	seedBucket(s, "m", bucketAt(0), &Agg{Count: 3, Sum: 30, Min: 10, Max: 10})

	m := getStats(t, s, "").Metrics["m"]
	if m.Count != 3 {
		t.Fatalf("count = %d, want 3", m.Count)
	}
	if m.P50 != 0 || m.P99 != 0 {
		t.Errorf("percentiles = %g/%g, want 0 with no distribution recorded", m.P50, m.P99)
	}
}

// --- alerting on percentiles ---

// The case that motivates percentile rules: a slow tail that a max rule
// over-reports and an avg rule under-reports, but p99 gets right.
func TestAlertOnPercentileSeesTheTail(t *testing.T) {
	s := newStore()
	now := time.Now()

	// 99% of requests are fast; 1% are slow. p99 should sit in the tail.
	for i := 0; i < 990; i++ {
		s.record(now, Event{Name: "http.latency_ms", Value: 20, TS: now.UnixMilli()})
	}
	for i := 0; i < 10; i++ {
		s.record(now, Event{Name: "http.latency_ms", Value: 900, TS: now.UnixMilli()})
	}

	agg, ok := mergeAll(s, "http.latency_ms")
	if !ok {
		t.Fatal("no data")
	}

	p99 := Rule{Name: "p99", Metric: "http.latency_ms", Stat: StatP99, Op: OpGT, Value: 500}
	if state, v := evaluate(p99, agg, true); state != StateFiring {
		t.Errorf("p99 rule: state = %q value = %g, want firing", state, v)
	}

	// The average is ~28.8 - far below the threshold, so an avg rule would
	// stay quiet while 1% of users wait nearly a second.
	avg := Rule{Name: "avg", Metric: "http.latency_ms", Stat: StatAvg, Op: OpGT, Value: 500}
	if state, _ := evaluate(avg, agg, true); state != StateOK {
		t.Errorf("avg rule: state = %q, expected it to miss the tail", state)
	}
}

func TestPercentileStatsAreValidRuleStats(t *testing.T) {
	for _, stat := range []Stat{StatP50, StatP90, StatP99} {
		r := Rule{Name: string(stat), Metric: "m", Stat: stat, Op: OpGT, Value: 1}
		if err := r.Validate(); err != nil {
			t.Errorf("stat %q rejected: %v", stat, err)
		}
	}
}

// A rule reading a percentile off an Agg with no distribution must not
// panic - it reads as zero, the same as any other absent measurement.
func TestPercentileRuleWithoutADistribution(t *testing.T) {
	agg := Agg{Count: 3, Sum: 30, Min: 10, Max: 10} // no h
	r := Rule{Name: "p99", Metric: "m", Stat: StatP99, Op: OpGT, Value: 1}

	state, v := evaluate(r, agg, true)
	if v != 0 || state != StateOK {
		t.Errorf("got state=%q value=%g, want ok/0", state, v)
	}
}

// --- bounding one histogram (§47) ---

// A histogram must not grow without limit. bucketIndex spans 36 525
// buckets per sign, so a client reporting across the float64 range could
// make one metric hold a megabyte - which is what §27's cap on *names*
// does not bound.
func TestAHistogramIsBounded(t *testing.T) {
	h := &hist{}

	// Values across the whole usable range, positive and negative.
	for v := minMagnitude; v < 1e30; v *= 1.05 {
		h.add(v)
		h.add(-v)
	}

	if len(h.pos) > maxHistBuckets {
		t.Errorf("pos holds %d buckets, over the cap of %d", len(h.pos), maxHistBuckets)
	}
	if len(h.neg) > maxHistBuckets {
		t.Errorf("neg holds %d buckets, over the cap of %d", len(h.neg), maxHistBuckets)
	}
}

// Nothing is lost when a bucket collapses - the count moves, it does not
// disappear. An observation the histogram forgot would make every
// percentile a guess about a different distribution.
func TestCollapsingKeepsEveryObservation(t *testing.T) {
	h := &hist{}

	n := 0
	for v := minMagnitude; v < 1e30; v *= 1.05 {
		h.add(v)
		n++
	}

	var held int64
	for _, c := range h.pos {
		held += c
	}
	if held != int64(n) {
		t.Errorf("histogram holds %d observations, want the %d added", held, n)
	}
	if h.count != int64(n) {
		t.Errorf("count = %d, want %d", h.count, n)
	}
}

// The cap is generous enough that a realistic metric never reaches it, so
// §23's 1% promise holds unqualified for the data anyone actually has.
func TestARealisticSpreadNeverCollapses(t *testing.T) {
	h := &hist{}

	// A microsecond to ten seconds, which is wider than most latency
	// metrics ever get.
	for v := 1e-6; v < 10; v *= 1.02 {
		h.add(v)
	}

	if len(h.pos) >= maxHistBuckets {
		t.Errorf("a 1us..10s spread used %d buckets and hit the cap of %d; "+
			"the cap is too tight for real data", len(h.pos), maxHistBuckets)
	}

	// And the quantiles are still accurate, not merely present. Compared
	// against the same values held in an uncapped histogram rather than
	// against a number guessed by hand - the first version of this test
	// guessed, and guessed wrong.
	exact := &hist{}
	for v := 1e-6; v < 10; v *= 1.02 {
		exact.pos = addUncapped(exact.pos, bucketIndex(v))
		exact.count++
	}

	got, want := h.quantiles(0.99)[0], exact.quantiles(0.99)[0]
	if rel := (got - want) / want; rel > relAccuracy || rel < -relAccuracy {
		t.Errorf("p99 = %g against an uncapped %g, a %.1f%% difference; the cap "+
			"changed an answer it was supposed to leave alone", got, want, rel*100)
	}
}

// addUncapped puts an index in without the cap, so a test can compare
// against what the histogram would have held.
func addUncapped(m map[int32]int64, i int32) map[int32]int64 {
	if m == nil {
		m = map[int32]int64{}
	}
	m[i]++
	return m
}

// Collapsing sacrifices the fast end, never the slow one. Percentiles are
// asked for to find out how bad the tail is, so blurring the top would
// blur the only number anything alerts on.
func TestCollapsingSacrificesTheFastEndNotTheTail(t *testing.T) {
	h := &hist{}

	// Enough spread to force collapsing, with a clear slow tail.
	for v := minMagnitude; v < 1e20; v *= 1.05 {
		h.add(v)
	}
	for i := 0; i < 100; i++ {
		h.add(1e20) // the tail everyone cares about
	}

	p99 := h.quantiles(0.99)[0]
	if p99 < 1e19 {
		t.Errorf("p99 = %g, want the slow tail near 1e20; collapsing blurred "+
			"the end that matters", p99)
	}
}

func TestBucketValueExtremeIndicesStayFinite(t *testing.T) {
	maxIdx := bucketIndex(math.MaxFloat64)
	v := bucketValue(maxIdx)
	if math.IsNaN(v) || math.IsInf(v, 0) {
		t.Fatalf("bucketValue(bucketIndex(MaxFloat64)=%d) = %v, want finite", maxIdx, v)
	}
	if !within(v, math.MaxFloat64) {
		t.Errorf("bucketValue(%d) = %g, outside relAccuracy of MaxFloat64", maxIdx, v)
	}

	if got := bucketValue(math.MaxInt32); got != math.MaxFloat64 {
		t.Errorf("bucketValue(MaxInt32) = %v, want MaxFloat64", got)
	}
	if got := bucketValue(math.MinInt32); math.IsNaN(got) || math.IsInf(got, 0) || got < 0 {
		t.Errorf("bucketValue(MinInt32) = %v, want finite non-negative", got)
	}
}

func TestHistAddIgnoresNonFiniteValues(t *testing.T) {
	var h hist
	h.add(math.NaN())
	h.add(math.Inf(1))
	h.add(math.Inf(-1))

	if h.count != 0 || h.zeros != 0 || h.pos != nil || h.neg != nil {
		t.Fatalf("non-finite adds mutated hist: %+v", h)
	}

	h.add(42)
	h.add(math.NaN())
	h.add(math.Inf(1))
	if h.count != 1 {
		t.Errorf("count = %d, want 1", h.count)
	}
	if got := h.quantile(0.5); !within(got, 42) {
		t.Errorf("quantile(0.5) = %g, want ~42", got)
	}
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"
)

// The store is sharded by metric name (§24), so tests reach its internals
// through these helpers rather than a single lock. They exist so that a test
// asserting on aggregation never has to know which shard a name landed in.

// withMetric runs fn holding the lock for the shard owning name, passing that
// shard's series map for the metric (nil if the metric is unknown).
func withMetric(s *Store, name string, fn func(series map[int64]*Agg)) {
	sh := s.shardFor(name)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	fn(sh.aggs[name])
}

// mergeAll folds every bucket for a metric, ignoring the time window.
// Used by tests that check record()'s output regardless of wall-clock timing.
func mergeAll(s *Store, name string) (Agg, bool) {
	var (
		agg Agg
		ok  bool
	)
	withMetric(s, name, func(series map[int64]*Agg) {
		agg, ok = mergeBuckets(series, 0)
	})
	return agg, ok
}

// bucketOf returns one stored bucket, or nil.
func bucketOf(s *Store, name string, key int64) *Agg {
	var a *Agg
	withMetric(s, name, func(series map[int64]*Agg) { a = series[key] })
	return a
}

// setSeries replaces a metric's whole series, for tests that need to move
// the data underneath a running alerter.
func setSeries(s *Store, name string, buckets map[int64]*Agg) {
	sh := s.shardFor(name)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.aggs[name] = buckets
}

// seedBucket injects a bucket straight into a metric's series, so a test
// can place data at a chosen age without waiting on the clock.
func seedBucket(s *Store, name string, key int64, a *Agg) {
	sh := s.shardFor(name)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.aggs[name] == nil {
		sh.aggs[name] = map[int64]*Agg{}
	}
	sh.aggs[name][key] = a
}

// metricCount is how many distinct metrics the store holds, across every
// shard. Tests use it to assert nothing was recorded.
func metricCount(s *Store) int {
	n := 0
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		n += len(sh.aggs)
		sh.mu.Unlock()
	}
	return n
}

// bucketAt returns the bucket key for "d ago" (d >= 0).
func bucketAt(d time.Duration) int64 {
	return time.Now().Add(-d).Truncate(bucketWidth).Unix()
}

// ingestJSON builds an /ingest body with a fresh (now) timestamp.
func ingestJSON(name string, value float64) string {
	return fmt.Sprintf(`{"name":%q,"value":%v,"ts":%d}`, name, value, time.Now().UnixMilli())
}

// recordNow records an event stamped and clocked at time.Now() - the common
// case for tests that don't care about event-time mechanics.
func recordNow(s *Store, name string, value float64) {
	now := time.Now()
	s.record(now, Event{Name: name, Value: value, TS: now.UnixMilli()})
}

// postIngest runs handleIngest with the given raw body and returns the recorder.
func postIngest(s *Store, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	s.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body)))
	return rec
}

// getStats calls s.handleStats with the given query ("" or "?window=30s")
// and decodes the JSON response, failing the test on a non-200 or bad JSON.
func getStats(t *testing.T, s *Store, query string) StatsResponse {
	t.Helper()
	rec := httptest.NewRecorder()
	s.handleStats(rec, httptest.NewRequest(http.MethodGet, "/stats"+query, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("stats %q: status = %d, want 200", query, rec.Code)
	}
	var resp StatsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("stats %q: invalid JSON: %v (body %q)", query, err, rec.Body.String())
	}
	return resp
}

// --- unit test: the aggregation logic, no HTTP involved ---

func TestRecordAggregates(t *testing.T) {
	s := newStore()

	for _, v := range []float64{0.8, 0.9, 0.3} {
		recordNow(s, "cpu.load", v)
	}

	// Events may land in one or two buckets depending on timing;
	// mergeBuckets recombines them so the assertions hold either way.
	a, ok := mergeAll(s, "cpu.load")
	if !ok {
		t.Fatal("expected data for cpu.load, got none")
	}
	if a.Count != 3 {
		t.Errorf("Count = %d, want 3", a.Count)
	}
	if a.Sum != 2.0 {
		t.Errorf("Sum = %v, want 2.0", a.Sum)
	}
	if a.Min != 0.3 {
		t.Errorf("Min = %v, want 0.3", a.Min)
	}
	if a.Max != 0.9 {
		t.Errorf("Max = %v, want 0.9", a.Max)
	}
}

func TestRecordSeedsMinMaxFromFirstValue(t *testing.T) {
	s := newStore()

	// All values are positive; a buggy seed of 0 would make Min stay 0.
	recordNow(s, "latency", 5)
	recordNow(s, "latency", 8)

	a, ok := mergeAll(s, "latency")
	if !ok {
		t.Fatal("expected data for latency, got none")
	}
	if a.Min != 5 {
		t.Errorf("Min = %v, want 5 (seeded from first value, not 0)", a.Min)
	}
}

func TestRecordKeepsMetricsSeparate(t *testing.T) {
	s := newStore()

	recordNow(s, "cpu.load", 1)
	recordNow(s, "memory.used", 512)

	cpu, cpuOK := mergeAll(s, "cpu.load")
	mem, memOK := mergeAll(s, "memory.used")
	if !cpuOK || !memOK || cpu.Count != 1 || mem.Count != 1 {
		t.Errorf("metrics bled into each other: %+v", storeDump(s))
	}
}

// --- handler tests: exercise the HTTP layer with httptest ---

func TestIngestHandlerValid(t *testing.T) {
	s := newStore()

	rec := postIngest(s, ingestJSON("cpu.load", 0.8))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	a, ok := mergeAll(s, "cpu.load")
	if !ok || a.Count != 1 {
		t.Errorf("event was not recorded: %+v", storeDump(s))
	}
}

// value and type stay optional (zero-value is fine); ts and name do not.
func TestIngestHandlerOptionalFieldsDefault(t *testing.T) {
	s := newStore()

	body := fmt.Sprintf(`{"name":"cpu.load","ts":%d}`, time.Now().UnixMilli())
	rec := postIngest(s, body)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (value/type optional)", rec.Code)
	}
	if a, ok := mergeAll(s, "cpu.load"); !ok || a.Count != 1 || a.Sum != 0 {
		t.Errorf("got %+v, want Count=1 Sum=0", a)
	}
}

func TestIngestHandlerRejectsMissingTS(t *testing.T) {
	s := newStore()

	for _, body := range []string{
		`{"name":"cpu.load","value":1}`,        // ts absent
		`{"name":"cpu.load","value":1,"ts":0}`, // ts explicitly zero
	} {
		rec := postIngest(s, body)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400", body, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "ts is required") {
			t.Errorf("%s: body = %q, want ts-required error", body, rec.Body.String())
		}
	}
	if metricCount(s) != 0 {
		t.Errorf("nothing should have been recorded, got %+v", storeDump(s))
	}
}

func TestIngestHandlerRejectsTooOldTS(t *testing.T) {
	s := newStore()

	body := fmt.Sprintf(`{"name":"cpu.load","value":1,"ts":%d}`,
		time.Now().Add(-5*time.Minute).UnixMilli())
	rec := postIngest(s, body)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "too old") {
		t.Errorf("body = %q, want too-old error", rec.Body.String())
	}
	if metricCount(s) != 0 {
		t.Errorf("nothing should have been recorded, got %+v", storeDump(s))
	}
}

func TestIngestHandlerAcceptsRecentTS(t *testing.T) {
	s := newStore()

	body := fmt.Sprintf(`{"name":"cpu.load","value":1,"ts":%d}`,
		time.Now().Add(-10*time.Second).UnixMilli())
	rec := postIngest(s, body)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (ts within window)", rec.Code)
	}
	if a, ok := mergeAll(s, "cpu.load"); !ok || a.Count != 1 {
		t.Errorf("recent event not recorded: %+v", storeDump(s))
	}
}

func TestIngestHandlerRejectsFutureTS(t *testing.T) {
	s := newStore()

	body := fmt.Sprintf(`{"name":"cpu.load","value":1,"ts":%d}`,
		time.Now().Add(5*time.Minute).UnixMilli())
	rec := postIngest(s, body)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "future") {
		t.Errorf("body = %q, want future-ts error", rec.Body.String())
	}
	if metricCount(s) != 0 {
		t.Errorf("nothing should have been recorded, got %+v", storeDump(s))
	}
}

// A few seconds of clock skew (within one bucketWidth) is tolerated.
func TestIngestHandlerAcceptsSmallClockSkew(t *testing.T) {
	s := newStore()

	body := fmt.Sprintf(`{"name":"cpu.load","value":1,"ts":%d}`,
		time.Now().Add(3*time.Second).UnixMilli())
	rec := postIngest(s, body)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (small skew tolerated)", rec.Code)
	}
}

func TestIngestHandlerInvalidJSON(t *testing.T) {
	s := newStore()

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"name":`))
	rec := httptest.NewRecorder()

	s.handleIngest(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if metricCount(s) != 0 {
		t.Errorf("nothing should have been recorded, got %+v", storeDump(s))
	}
}

// The io.ReadAll error branch: a request body that fails mid-read.
func TestIngestHandlerBodyReadError(t *testing.T) {
	s := newStore()

	body := iotest.ErrReader(errors.New("connection reset"))
	req := httptest.NewRequest(http.MethodPost, "/ingest", body)
	rec := httptest.NewRecorder()

	s.handleIngest(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if metricCount(s) != 0 {
		t.Errorf("nothing should have been recorded, got %+v", storeDump(s))
	}
}

// A body past maxIngestBody is refused with 413 before any parsing.
func TestIngestHandlerRejectsOversizedBody(t *testing.T) {
	s := newStore()

	// valid JSON, but a huge "type" pads it past the limit
	body := fmt.Sprintf(`{"name":"cpu.load","value":1,"ts":%d,"type":%q}`,
		time.Now().UnixMilli(), strings.Repeat("x", maxIngestBody))

	rec := postIngest(s, body)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
	if metricCount(s) != 0 {
		t.Errorf("nothing should have been recorded, got %+v", storeDump(s))
	}
}

// An empty body is not valid JSON ("unexpected end of JSON input").
func TestIngestHandlerEmptyBody(t *testing.T) {
	s := newStore()

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(""))
	rec := httptest.NewRecorder()

	s.handleIngest(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

// "null" is valid JSON and unmarshals to a zero Event - which the name
// check must then reject, not the JSON check.
func TestIngestHandlerNullBody(t *testing.T) {
	s := newStore()

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader("null"))
	rec := httptest.NewRecorder()

	s.handleIngest(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "name is required") {
		t.Errorf("body = %q, want the name-required error (not the JSON error)", rec.Body.String())
	}
}

func TestStatsHandlerOutput(t *testing.T) {
	s := newStore()
	recordNow(s, "cpu.load", 0.8)
	recordNow(s, "cpu.load", 0.4)

	m := getStats(t, s, "").Metrics["cpu.load"]
	if m.Count != 2 || m.Min != 0.4 || m.Max != 0.8 {
		t.Errorf("got %+v, want count=2 min=0.4 max=0.8", m)
	}
	if d := m.Avg - 0.6; d < -1e-9 || d > 1e-9 {
		t.Errorf("avg = %v, want ~0.6", m.Avg)
	}
}

func TestStatsHandlerContentType(t *testing.T) {
	s := newStore()
	rec := httptest.NewRecorder()
	s.handleStats(rec, httptest.NewRequest(http.MethodGet, "/stats", nil))

	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
}

// A valid ?window= is accepted, echoed back, and returns the metric.
func TestStatsHandlerAcceptsWindowParam(t *testing.T) {
	s := newStore()
	recordNow(s, "cpu.load", 1)

	resp := getStats(t, s, "?window=30s")
	if resp.Window != "30s" {
		t.Errorf("Window = %q, want %q", resp.Window, "30s")
	}
	if resp.Metrics["cpu.load"].Count != 1 {
		t.Errorf("cpu.load count = %d, want 1", resp.Metrics["cpu.load"].Count)
	}
}

func TestStatsHandlerRejectsBadWindow(t *testing.T) {
	s := newStore()

	for _, q := range []string{"window=abc", "window=0s", "window=-5s", "window=10m"} {
		req := httptest.NewRequest(http.MethodGet, "/stats?"+q, nil)
		rec := httptest.NewRecorder()

		s.handleStats(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400", q, rec.Code)
		}
	}
}

// --- windowing through the handler (deterministic, no sleeping) ---

// A bucket older than the default window must not show up in /stats,
// even though it's still physically in the map until the next write evicts it.
func TestStatsHandlerExcludesStaleBuckets(t *testing.T) {
	s := newStore()
	seedBucket(s, "cpu.load", bucketAt(0), &Agg{Count: 2, Sum: 4, Min: 2, Max: 2})
	seedBucket(s, "cpu.load", bucketAt(2*time.Minute), &Agg{Count: 9, Sum: 900, Min: 100, Max: 100})

	m := getStats(t, s, "").Metrics["cpu.load"]
	if m.Count != 2 || m.Avg != 2 || m.Min != 2 || m.Max != 2 {
		t.Errorf("stale bucket leaked: got %+v, want count=2 avg/min/max=2", m)
	}
}

// A metric whose every bucket is out of the window (not yet evicted,
// since eviction is on-write) is omitted from /stats entirely.
func TestStatsHandlerOmitsFullyStaleMetric(t *testing.T) {
	s := newStore()
	seedBucket(s, "cpu.load", bucketAt(3*time.Minute), &Agg{Count: 9, Sum: 900, Min: 100, Max: 100})

	resp := getStats(t, s, "")
	if _, present := resp.Metrics["cpu.load"]; present {
		t.Errorf("fully-stale metric appeared in stats: %+v", resp.Metrics)
	}
}

// A shorter ?window= must actually narrow the result, dropping buckets
// that the default window would have included.
func TestStatsHandlerWindowParamNarrows(t *testing.T) {
	s := newStore()
	seedBucket(s, "m", bucketAt(0), &Agg{Count: 1, Sum: 1, Min: 1, Max: 1})
	seedBucket(s, "m", bucketAt(30*time.Second), &Agg{Count: 1, Sum: 5, Min: 5, Max: 5})

	if got := getStats(t, s, "").Metrics["m"].Count; got != 2 {
		t.Errorf("default window: count = %d, want 2", got)
	}
	narrowed := getStats(t, s, "?window=15s").Metrics["m"]
	if narrowed.Count != 1 || narrowed.Avg != 1 {
		t.Errorf("15s window: got %+v, want count=1 avg=1 (30s-old bucket excluded)", narrowed)
	}
}

// --- /stats shape: empty and multi-metric ---

func TestStatsHandlerEmpty(t *testing.T) {
	s := newStore()

	resp := getStats(t, s, "")
	if len(resp.Metrics) != 0 {
		t.Errorf("Metrics = %+v, want empty", resp.Metrics)
	}
}

func TestStatsHandlerMultipleMetrics(t *testing.T) {
	s := newStore()
	recordNow(s, "cpu.load", 1)
	recordNow(s, "memory.used", 512)

	m := getStats(t, s, "").Metrics
	if m["cpu.load"].Count != 1 || m["memory.used"].Count != 1 {
		t.Errorf("got %+v, want both metrics at count=1", m)
	}
}

// --- health ---

func TestHealthHandler(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()

	handleHealth(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != "ok" {
		t.Errorf("body = %q, want %q", got, "ok")
	}
}

// --- documented edge behaviors ---

// Name has no sane zero-value default (DESIGN.md §12) - an event with no
// name, or an explicitly empty one, is rejected before the ts check.
func TestIngestHandlerRejectsMissingName(t *testing.T) {
	s := newStore()

	for _, body := range []string{`{"value":1}`, `{"name":"","value":1}`} {
		rec := postIngest(s, body)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("body %s: status = %d, want 400", body, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "name is required") {
			t.Errorf("body %s: %q, want name-required error", body, rec.Body.String())
		}
	}
	if metricCount(s) != 0 {
		t.Errorf("nothing should have been recorded, got %+v", storeDump(s))
	}
}

// Min/Max must track real extremes even when every value is negative -
// a seed of 0 would leave Max wrongly at 0 (DESIGN.md §4).
func TestRecordAllNegativeValues(t *testing.T) {
	s := newStore()

	for _, v := range []float64{-5, -2, -9} {
		recordNow(s, "temp.delta", v)
	}

	a, ok := mergeAll(s, "temp.delta")
	if !ok {
		t.Fatal("expected data for temp.delta, got none")
	}
	if a.Min != -9 || a.Max != -2 {
		t.Errorf("Min/Max = %v/%v, want -9/-2", a.Min, a.Max)
	}
}

// --- mergeBuckets in isolation ---

func TestMergeBucketsEmpty(t *testing.T) {
	if _, ok := mergeBuckets(nil, 0); ok {
		t.Error("mergeBuckets(nil) ok = true, want false")
	}
	if _, ok := mergeBuckets(map[int64]*Agg{}, 0); ok {
		t.Error("mergeBuckets(empty) ok = true, want false")
	}
}

// The real point of Change 1: an aggregate spread across several buckets
// must recombine correctly. Buckets are injected directly so the test
// doesn't depend on wall-clock timing.
func TestMergeBucketsAcrossBuckets(t *testing.T) {
	series := map[int64]*Agg{
		100: {Count: 2, Sum: 3, Min: 1, Max: 2},
		110: {Count: 1, Sum: 10, Min: 10, Max: 10},
		120: {Count: 3, Sum: -6, Min: -4, Max: 0},
	}

	m, ok := mergeBuckets(series, 0) // cutoff 0 -> every bucket
	if !ok {
		t.Fatal("ok = false, want true")
	}
	if m.Count != 6 {
		t.Errorf("Count = %d, want 6", m.Count)
	}
	if m.Sum != 7 {
		t.Errorf("Sum = %v, want 7", m.Sum)
	}
	if m.Min != -4 {
		t.Errorf("Min = %v, want -4 (smallest across all buckets)", m.Min)
	}
	if m.Max != 10 {
		t.Errorf("Max = %v, want 10 (largest across all buckets)", m.Max)
	}
}

// Change 2: buckets older than the cutoff are excluded from the merge.
func TestMergeBucketsRespectsCutoff(t *testing.T) {
	series := map[int64]*Agg{
		100: {Count: 5, Sum: 50, Min: 1, Max: 20}, // before cutoff - ignored
		110: {Count: 2, Sum: 6, Min: 2, Max: 4},
		120: {Count: 1, Sum: 9, Min: 9, Max: 9},
	}

	m, ok := mergeBuckets(series, 110)
	if !ok {
		t.Fatal("ok = false, want true")
	}
	if m.Count != 3 {
		t.Errorf("Count = %d, want 3 (bucket 100 excluded)", m.Count)
	}
	if m.Sum != 15 {
		t.Errorf("Sum = %v, want 15", m.Sum)
	}
	if m.Min != 2 || m.Max != 9 {
		t.Errorf("Min/Max = %v/%v, want 2/9 (bucket 100's 1 and 20 excluded)", m.Min, m.Max)
	}
}

// When every bucket is older than the cutoff, the metric has no data
// in the window and ok is false.
func TestMergeBucketsAllStale(t *testing.T) {
	series := map[int64]*Agg{
		100: {Count: 5, Sum: 50, Min: 1, Max: 20},
		110: {Count: 2, Sum: 6, Min: 2, Max: 4},
	}
	if _, ok := mergeBuckets(series, 200); ok {
		t.Error("ok = true, want false (all buckets stale)")
	}
}

// --- eviction (Change 3) ---

// evict removes buckets older than cutoff and leaves the rest untouched.
// A bucket exactly at the cutoff is kept (the test uses < , not <=).
func TestEvict(t *testing.T) {
	series := map[int64]*Agg{
		100: {Count: 1}, // older than cutoff - dropped
		109: {Count: 1}, // older than cutoff - dropped
		110: {Count: 1}, // exactly at cutoff - kept
		120: {Count: 1}, // newer - kept
	}

	evict(series, 110)

	if _, ok := series[100]; ok {
		t.Error("bucket 100 still present, should be evicted")
	}
	if _, ok := series[109]; ok {
		t.Error("bucket 109 still present, should be evicted")
	}
	if _, ok := series[110]; !ok {
		t.Error("bucket 110 evicted, should be kept (at cutoff)")
	}
	if _, ok := series[120]; !ok {
		t.Error("bucket 120 evicted, should be kept")
	}
}

// record() itself evicts aged-out buckets for the metric it touches.
// An ancient bucket is injected, then one live event is recorded; the
// ancient bucket should be gone and only the current one should remain.
func TestRecordEvictsStaleBuckets(t *testing.T) {
	s := newStore()

	setSeries(s, "cpu.load", map[int64]*Agg{
		1000: {Count: 99, Sum: 99, Min: 1, Max: 1}, // ancient
	})

	recordNow(s, "cpu.load", 0.5)

	withMetric(s, "cpu.load", func(series map[int64]*Agg) {
		if _, ok := series[1000]; ok {
			t.Error("ancient bucket 1000 survived a record() call")
		}
		if got := len(series); got != 1 {
			t.Errorf("series has %d buckets, want 1 (just the current one)", got)
		}
	})
}

// The end-to-end windowing story, driven by a synthetic clock: as time
// advances, older events roll out of the query window, and a write
// physically evicts the buckets that have aged past retention.
// Here each event's ts matches its wall-clock moment; out-of-order
// bucketing is covered separately by TestRecordBucketsByEventTime.
func TestWindowRollsAsClockAdvances(t *testing.T) {
	s := newStore()
	base := time.Now().Truncate(bucketWidth)

	// happen records an event whose event-time and wall clock are both `at`.
	happen := func(at time.Time, value float64) {
		s.record(at, Event{Name: "cpu.load", Value: value, TS: at.UnixMilli()})
	}
	countAt := func(now time.Time) (int, bool) {
		var (
			m  Agg
			ok bool
		)
		withMetric(s, "cpu.load", func(series map[int64]*Agg) {
			m, ok = mergeBuckets(series, windowStart(now, window))
		})
		return m.Count, ok
	}

	// t=0: two events land in the base bucket.
	happen(base, 1)
	happen(base, 3)
	if c, ok := countAt(base); !ok || c != 2 {
		t.Fatalf("t=0: count=%d ok=%v, want 2", c, ok)
	}

	// t=30s: a third event, new bucket, all three still in the 60s window.
	t30 := base.Add(30 * time.Second)
	happen(t30, 5)
	if c, _ := countAt(t30); c != 3 {
		t.Errorf("t=30s: count=%d, want 3", c)
	}

	// t=75s: the base bucket (starts at t=0) is now past the 60s window
	// once the cutoff is truncated to a bucket boundary -> excluded from
	// the query, even though no write has evicted it yet.
	t75 := base.Add(75 * time.Second)
	if c, ok := countAt(t75); !ok || c != 1 {
		t.Errorf("t=75s: count=%d ok=%v, want 1 (only the t=30s event)", c, ok)
	}

	// A write at t=75s evicts the stale base bucket from the map.
	happen(t75, 9)
	stale := bucketOf(s, "cpu.load", base.Unix()) != nil
	if stale {
		t.Error("t=75s write did not evict the aged-out base bucket")
	}

	// t=150s: every remaining bucket is older than 60s -> no data.
	if _, ok := countAt(base.Add(150 * time.Second)); ok {
		t.Error("t=150s: ok=true, want false (all data aged out)")
	}
}

// An event is bucketed by ev.TS (when it happened), not by when record()
// runs - so a late arrival lands in the past bucket it belongs to.
func TestRecordBucketsByEventTime(t *testing.T) {
	s := newStore()
	now := time.Now().Truncate(bucketWidth)
	past := now.Add(-30 * time.Second) // still in window, different bucket

	// arrives now, but happened 30s ago
	s.record(now, Event{Name: "cpu.load", Value: 5, TS: past.UnixMilli()})

	withMetric(s, "cpu.load", func(series map[int64]*Agg) {
		if _, ok := series[past.Unix()]; !ok {
			t.Errorf("event not in its event-time bucket %d; series=%v", past.Unix(), series)
		}
		if _, ok := series[now.Unix()]; ok {
			t.Error("event landed in the arrival-time bucket instead")
		}
	})
}

// Two events with the same event-time recorded at different wall-clock
// moments merge into one bucket.
func TestRecordMergesSameEventTime(t *testing.T) {
	s := newStore()
	happened := time.Now().Truncate(bucketWidth).Add(-20 * time.Second)

	s.record(time.Now().Add(-12*time.Second), Event{Name: "m", Value: 2, TS: happened.UnixMilli()})
	s.record(time.Now(), Event{Name: "m", Value: 8, TS: happened.UnixMilli()})

	a := bucketOf(s, "m", happened.Unix())
	if a == nil || a.Count != 2 || a.Sum != 10 {
		t.Errorf("got %+v, want Count=2 Sum=10 in bucket %d", a, happened.Unix())
	}
}

// --- concurrency: the project's core claim ---

// N goroutines hammering record() on the same metric must not lose a
// single increment. Without the mutex this either miscounts (lost a.Count++)
// or panics on concurrent map writes; with it, the total is exact.
// Run with `go test -race` for true data-race detection.
func TestRecordConcurrent(t *testing.T) {
	s := newStore()

	const goroutines, perGoroutine = 50, 200

	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perGoroutine; j++ {
				recordNow(s, "cpu.load", 1)
			}
		}()
	}
	wg.Wait()

	want := goroutines * perGoroutine
	m, ok := mergeAll(s, "cpu.load")
	if !ok || m.Count != want {
		t.Errorf("Count = %d, want %d (lost updates - mutex not protecting?)", m.Count, want)
	}
}

// Readers (handleStats) running against writers (record) must not panic.
// Go's runtime detects concurrent map iteration + write and crashes the
// process even without -race, so this fails hard if handleStats drops the
// lock. The final count must still be exact.
func TestRecordAndStatsConcurrent(t *testing.T) {
	s := newStore()

	const writers, perWriter, readers, perReader = 20, 100, 5, 200

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				recordNow(s, "cpu.load", 1)
			}
		}()
	}
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perReader; j++ {
				rec := httptest.NewRecorder()
				s.handleStats(rec, httptest.NewRequest(http.MethodGet, "/stats", nil))
			}
		}()
	}
	wg.Wait()

	want := writers * perWriter
	m, ok := mergeAll(s, "cpu.load")
	if !ok || m.Count != want {
		t.Errorf("Count = %d, want %d", m.Count, want)
	}
}

// --- small helpers, edge cases ---

// windowStart must return a bucketWidth-aligned key exactly d back from
// now (rounded down to a bucket boundary).
func TestWindowStartAligned(t *testing.T) {
	now := time.Now()
	d := 30 * time.Second
	got := windowStart(now, d)

	widthSec := int64(bucketWidth / time.Second)
	if got%widthSec != 0 {
		t.Errorf("windowStart = %d, not aligned to %ds", got, widthSec)
	}
	if want := now.Add(-d).Truncate(bucketWidth).Unix(); got != want {
		t.Errorf("windowStart = %d, want %d", got, want)
	}
}

// evict on a nil or empty series is a no-op, not a panic.
func TestEvictEmpty(t *testing.T) {
	evict(nil, 100)
	evict(map[int64]*Agg{}, 100)
}

// Avg is served raw (exact Sum/Count), not rounded - the caller formats it.
func TestStatsHandlerAvgIsRaw(t *testing.T) {
	s := newStore()
	for _, v := range []float64{1, 2, 2} { // sum 5 / 3 = 1.666...
		recordNow(s, "cpu.load", v)
	}

	avg := getStats(t, s, "").Metrics["cpu.load"].Avg
	if want := 5.0 / 3.0; avg != want {
		t.Errorf("avg = %v, want %v (exact, unrounded)", avg, want)
	}
}

// --- method enforcement ---

// A wrong method gets 405 plus the Allow header the HTTP spec requires.
func TestAllowRejectsWrongMethod(t *testing.T) {
	s := newStore()
	cases := []struct {
		name          string
		handler       http.HandlerFunc
		allowed, sent string
	}{
		{"health", handleHealth, http.MethodGet, http.MethodPost},
		{"ingest", s.handleIngest, http.MethodPost, http.MethodGet},
		{"stats", s.handleStats, http.MethodGet, http.MethodDelete},
	}

	for _, c := range cases {
		h := allow(c.allowed, c.handler)
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(c.sent, "/"+c.name, nil))

		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s: status = %d, want 405", c.name, rec.Code)
		}
		if got := rec.Header().Get("Allow"); got != c.allowed {
			t.Errorf("%s: Allow = %q, want %q", c.name, got, c.allowed)
		}
	}
}

// The allowed method passes straight through to the wrapped handler.
func TestAllowPassesThroughCorrectMethod(t *testing.T) {
	called := false
	h := allow(http.MethodGet, func(http.ResponseWriter, *http.Request) { called = true })

	h(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))

	if !called {
		t.Error("wrapped handler was not called for the allowed method")
	}
}

// --- server wiring & shutdown ---

// routes() maps each path to its handler with the right method gate.
func TestRoutesWireHandlers(t *testing.T) {
	a, err := newAlerter(time.Now(), newStore(), defaultRules())
	if err != nil {
		t.Fatal(err)
	}
	h := routes(newStore(), a, newLimiter(maxInFlight), newClients())

	cases := []struct {
		method, path string
		wantStatus   int
	}{
		{http.MethodGet, "/health", http.StatusOK},
		{http.MethodGet, "/stats", http.StatusOK},
		{http.MethodGet, "/alerts", http.StatusOK},
		{http.MethodPost, "/ingest", http.StatusBadRequest}, // empty body, but it reached the handler
		{http.MethodGet, "/ingest", http.StatusMethodNotAllowed},
		{http.MethodPost, "/stats", http.StatusMethodNotAllowed},
		{http.MethodPost, "/alerts", http.StatusMethodNotAllowed},
		{http.MethodGet, "/nope", http.StatusNotFound},
	}
	for _, c := range cases {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, nil))
		if rec.Code != c.wantStatus {
			t.Errorf("%s %s: status = %d, want %d", c.method, c.path, rec.Code, c.wantStatus)
		}
	}
}

// run serves while its context is live and returns cleanly once cancelled -
// the whole lifecycle main() drives on a signal.
func TestRunServesThenStopsOnCancel(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, ln) }()

	// It's actually serving.
	resp, err := http.Get("http://" + ln.Addr().String() + "/health")
	if err != nil {
		t.Fatalf("server not reachable: %v", err)
	}
	resp.Body.Close()

	cancel() // simulate the signal

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("run returned %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("run did not return after context cancel")
	}
}

// A connection that is opened and then says nothing must not consume the
// shutdown budget.
//
// This is the bug the snapshot restart tests kept tripping over, and it took
// a -count=15 run to see it: shutdown failed with a deadline error after
// exactly readHeaderTimeout, with nothing in flight. Shutdown waits for every
// connection to become idle, and a connection that has been accepted but has
// sent no bytes is not idle - it is new, and Shutdown will not close it.
// While the grace period equalled readHeaderTimeout the two raced.
//
// The socket below is the cheapest possible attack on a restart, and the
// assertion is that a clean shutdown is still clean and still fast.
func TestASilentConnectionDoesNotEatTheShutdownBudget(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, ln) }()

	resp, err := http.Get("http://" + ln.Addr().String() + "/health")
	if err != nil {
		t.Fatalf("server not reachable: %v", err)
	}
	resp.Body.Close()

	// Connect, send nothing, and leave it there. No request, no headers,
	// not even a byte.
	silent, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()

	start := time.Now()
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("shutdown returned %v; a silent socket made a clean "+
				"shutdown look like a failed drain", err)
		}
		// The socket still costs a restart something: Shutdown cannot let
		// go of it until readHeaderTimeout does, so the honest claim is not
		// "free" but "bounded, and nowhere near the whole budget". Anything
		// approaching the full grace period means the drain budget is being
		// spent on a connection with no request in it.
		if elapsed := time.Since(start); elapsed >= shutdownGrace {
			t.Errorf("shutdown took %s, the entire %s budget", elapsed, shutdownGrace)
		}
	case <-time.After(shutdownGrace + 5*time.Second):
		t.Fatal("run did not return")
	}
}

// storeDump renders every metric in the store for a failure message. The
// store is sharded, so a plain %+v of one shard would show only part of it.
func storeDump(s *Store) map[string]map[int64]*Agg {
	out := map[string]map[int64]*Agg{}
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for name, series := range sh.aggs {
			out[name] = series
		}
		sh.mu.Unlock()
	}
	return out
}

// --- validateEvent ---

// validateEvent is the ingest contract as a pure function, so it is tested
// directly rather than only through the handler. The boundaries matter most:
// the ts range uses strict Before/After, so an event landing exactly on
// either edge is accepted, and a test that only checks "way too old" would
// not notice the comparison flipping to inclusive.
func TestValidateEvent(t *testing.T) {
	now := time.Now()
	ms := func(d time.Duration) int64 { return now.Add(d).UnixMilli() }

	cases := []struct {
		name    string
		ev      Event
		wantErr string // "" means it must be accepted
	}{
		{"valid", Event{Name: "cpu.load", Value: 0.5, TS: ms(0)}, ""},
		{"zero value is fine", Event{Name: "cpu.load", Value: 0, TS: ms(0)}, ""},
		{"negative value is fine", Event{Name: "temp.delta", Value: -12.5, TS: ms(0)}, ""},
		{"missing name", Event{Value: 1, TS: ms(0)}, "name is required"},
		{"empty name", Event{Name: "", Value: 1, TS: ms(0)}, "name is required"},
		{"missing ts", Event{Name: "cpu.load", Value: 1}, "ts is required"},
		{"too old", Event{Name: "cpu.load", TS: ms(-window - time.Second)}, "event too old"},
		{"too far future", Event{Name: "cpu.load", TS: ms(bucketWidth + time.Second)}, "too far in the future"},

		// The edges themselves. The future edge is accepted, as a strict
		// After requires. The *old* edge is not, and that is worth pinning
		// rather than glossing: ts is unix MILLISECONDS while now carries
		// nanoseconds, so UnixMilli(now-window) truncates to a moment
		// strictly before now-window and loses by a fraction of a
		// millisecond. A client computing "exactly one window ago" is
		// therefore rejected, depending on sub-millisecond noise in the
		// server clock. Harmless - it is 1 ms of fuzz on a 60 s window, and
		// it errs toward rejecting data that is aging out anyway - but it
		// is real, and a test claiming the edge is accepted would be lying.
		{"exactly at the old edge, lost to ms truncation", Event{Name: "cpu.load", TS: ms(-window)}, "event too old"},
		{"exactly at the future edge", Event{Name: "cpu.load", TS: ms(bucketWidth)}, ""},
		{"just inside the old edge", Event{Name: "cpu.load", TS: ms(-window + time.Millisecond)}, ""},
		{"just outside the old edge", Event{Name: "cpu.load", TS: ms(-window - time.Millisecond)}, "event too old"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := validateEvent(now, c.ev)
			switch {
			case c.wantErr == "" && err != nil:
				t.Errorf("validateEvent(%+v) = %v, want accepted", c.ev, err)
			case c.wantErr != "" && err == nil:
				t.Errorf("validateEvent(%+v) = nil, want error containing %q", c.ev, c.wantErr)
			case c.wantErr != "" && !strings.Contains(err.Error(), c.wantErr):
				t.Errorf("validateEvent(%+v) = %q, want it to contain %q", c.ev, err, c.wantErr)
			}
		})
	}
}

// The handler's rejections must be validateEvent's, not a second copy that
// can drift from it. Same event, both paths, same verdict and same message.
func TestIngestHandlerReportsValidateEventsMessage(t *testing.T) {
	now := time.Now()
	bad := []Event{
		{Value: 1, TS: now.UnixMilli()},
		{Name: "cpu.load", Value: 1},
		{Name: "cpu.load", TS: now.Add(-window - time.Second).UnixMilli()},
		{Name: "cpu.load", TS: now.Add(bucketWidth + time.Second).UnixMilli()},
	}

	for _, ev := range bad {
		err := validateEvent(now, ev)
		if err == nil {
			t.Fatalf("validateEvent(%+v) accepted an event the test expects rejected", ev)
		}

		body, mErr := json.Marshal(ev)
		if mErr != nil {
			t.Fatal(mErr)
		}
		rec := postIngest(newStore(), string(body))

		if rec.Code != http.StatusBadRequest {
			t.Errorf("POST %s: status = %d, want 400", body, rec.Code)
		}
		if got := strings.TrimSpace(rec.Body.String()); got != err.Error() {
			t.Errorf("POST %s: body = %q, want validateEvent's %q", body, got, err)
		}
	}
}

func TestValidateEventNumericBounds(t *testing.T) {
	now := time.Now()
	ts := now.UnixMilli()

	cases := []struct {
		name    string
		value   float64
		wantErr string
	}{
		{"exact positive limit", maxEventValue, ""},
		{"exact negative limit", -maxEventValue, ""},
		{"zero", 0, ""},
		{"NaN", math.NaN(), "value must be finite"},
		{"+Inf", math.Inf(1), "value must be finite"},
		{"-Inf", math.Inf(-1), "value must be finite"},
		{"just above positive limit", math.Nextafter(maxEventValue, math.Inf(1)), "value magnitude exceeds"},
		{"just below negative limit", -math.Nextafter(maxEventValue, math.Inf(1)), "value magnitude exceeds"},
		{"1e101", 1e101, "value magnitude exceeds"},
		{"-1e101", -1e101, "value magnitude exceeds"},
		{"1e308", 1e308, "value magnitude exceeds"},
		{"-1e308", -1e308, "value magnitude exceeds"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ev := Event{Name: "cpu.load", Value: c.value, TS: ts}
			errStr := validateEvent(now, ev)
			errBytes := validateEventName(now, []byte(ev.Name), ev)

			if (errStr == nil) != (errBytes == nil) || (errStr != nil && errStr.Error() != errBytes.Error()) {
				t.Fatalf("string and bytes forms disagree: %v vs %v", errStr, errBytes)
			}
			switch {
			case c.wantErr == "" && errStr != nil:
				t.Errorf("value %v: got error %v, want accepted", c.value, errStr)
			case c.wantErr != "" && errStr == nil:
				t.Errorf("value %v: accepted, want error containing %q", c.value, c.wantErr)
			case c.wantErr != "" && !strings.Contains(errStr.Error(), c.wantErr):
				t.Errorf("value %v: error = %q, want substring %q", c.value, errStr, c.wantErr)
			}
		})
	}
}

func TestIngestRejectsExtremeValuesOverHTTP(t *testing.T) {
	s := newStore()
	ts := time.Now().UnixMilli()

	for _, bad := range []string{
		fmt.Sprintf(`{"name":"x","value":1e308,"ts":%d}`, ts),
		fmt.Sprintf(`{"name":"x","value":-1e101,"ts":%d}`, ts),
	} {
		rec := postIngest(s, bad)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("POST %s: status = %d, want 400 (body %q)", bad, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "value magnitude exceeds") {
			t.Errorf("POST %s: body = %q, want magnitude error", bad, rec.Body.String())
		}
	}
	if metricCount(s) != 0 {
		t.Fatalf("extreme values polluted the store: %d metrics", metricCount(s))
	}

	// Exact boundary is accepted and marshals cleanly on /stats.
	okBody := fmt.Sprintf(`{"name":"x","value":1e100,"ts":%d}`, ts)
	if rec := postIngest(s, okBody); rec.Code != http.StatusOK {
		t.Fatalf("exact boundary 1e100 got %d (%s), want 200", rec.Code, rec.Body.String())
	}
	stats := getStats(t, s, "?name=x")
	if stats.Metrics["x"].Max != maxEventValue {
		t.Errorf("max = %g, want %g", stats.Metrics["x"].Max, maxEventValue)
	}
}

func TestIngestRejectsNonJSONTrailingWhitespace(t *testing.T) {
	valid := ingestJSON("cpu.load", 1)

	for name, trail := range map[string]string{
		"space":         " ",
		"tab":           "\t",
		"crlf":          "\r\n",
		"mixed json ws": " \t\r\n ",
	} {
		t.Run("accept_"+name, func(t *testing.T) {
			s := newStore()
			rec := postIngest(s, valid+trail)
			if rec.Code != http.StatusOK {
				t.Errorf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
			}
		})
	}

	for name, trail := range map[string]string{
		"vertical tab": "\v",
		"form feed":    "\f",
		"nbsp":         "\u00a0",
		"bom":          "\ufeff",
	} {
		t.Run("reject_"+name, func(t *testing.T) {
			s := newStore()
			rec := postIngest(s, valid+trail)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400 for trailing %q", rec.Code, trail)
			}
			if metricCount(s) != 0 {
				t.Errorf("store recorded event despite non-JSON trailing bytes %q", trail)
			}
		})
	}
}

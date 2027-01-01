package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// --- round trip ---

// sameAgg compares two aggregates exactly, histogram included. Percentiles
// are the reason the histogram is in the file at all, so a round trip that
// lost it would look fine on count and avg and be wrong where it matters.
func sameAgg(t *testing.T, where string, got, want *Agg) {
	t.Helper()

	if got.Count != want.Count || got.Sum != want.Sum ||
		got.Min != want.Min || got.Max != want.Max {
		t.Errorf("%s: summary = %+v, want %+v", where, *got, *want)
	}

	gh, wh := got.h, want.h
	if wh == nil {
		return
	}
	if gh == nil {
		t.Errorf("%s: histogram was lost", where)
		return
	}
	if gh.zeros != wh.zeros || gh.count != wh.count {
		t.Errorf("%s: hist zeros/count = %d/%d, want %d/%d",
			where, gh.zeros, gh.count, wh.zeros, wh.count)
	}
	for _, side := range []struct {
		name      string
		got, want map[int32]int64
	}{{"pos", gh.pos, wh.pos}, {"neg", gh.neg, wh.neg}} {
		if len(side.got) != len(side.want) {
			t.Errorf("%s: %s has %d buckets, want %d",
				where, side.name, len(side.got), len(side.want))
			continue
		}
		for k, v := range side.want {
			if side.got[k] != v {
				t.Errorf("%s: %s[%d] = %d, want %d", where, side.name, k, side.got[k], v)
			}
		}
	}
}

// A store built the way a running server builds one - through record, so the
// histograms are real - must come back identical.
func TestSnapshotRoundTripsAStore(t *testing.T) {
	s := newStore()
	now := time.Now()

	// Values chosen to reach every part of the histogram: positive,
	// negative, and small enough to land in the zero bucket (§23).
	for i := 0; i < 500; i++ {
		name := fmt.Sprintf("svc.metric.%d", i%40)
		for _, v := range []float64{float64(i%17) + 0.5, -float64(i % 9), 0, 1e-12} {
			if err := s.record(now, Event{Name: name, Value: v, TS: now.UnixMilli()}); err != nil {
				t.Fatal(err)
			}
		}
	}

	before := storeDump(s)
	data := s.snapshot(now)

	metrics, hdr, err := decodeSnapshot(data)
	if err != nil {
		t.Fatalf("decoding what we just encoded: %v", err)
	}
	if got := hdr.written.UnixMilli(); got != now.UnixMilli() {
		t.Errorf("written-at = %d, want %d", got, now.UnixMilli())
	}
	if len(metrics) != len(before) {
		t.Fatalf("snapshot holds %d metrics, store had %d", len(metrics), len(before))
	}

	restored := newStore()
	res := restored.load(metrics, now)
	if res.loaded != len(before) || res.stale+res.overCap+res.reserved != 0 {
		t.Fatalf("load = %+v, want all %d loaded and none dropped", res, len(before))
	}

	after := storeDump(restored)
	for name, series := range before {
		got, ok := after[name]
		if !ok {
			t.Errorf("%s was lost", name)
			continue
		}
		if len(got) != len(series) {
			t.Errorf("%s: %d buckets, want %d", name, len(got), len(series))
			continue
		}
		for key, a := range series {
			g, ok := got[key]
			if !ok {
				t.Errorf("%s: bucket %d was lost", name, key)
				continue
			}
			sameAgg(t, fmt.Sprintf("%s bucket %d", name, key), g, a)
		}
	}
}

// The percentiles have to survive, not just the summary numbers - they are
// the reason the histogram is in the file.
func TestSnapshotPreservesPercentiles(t *testing.T) {
	s := newStore()
	now := time.Now()

	// 990 fast requests and 10 slow ones: the distribution §23 was built
	// for, where avg and p99 disagree completely.
	for i := 0; i < 990; i++ {
		recordNow(s, "http.latency_ms", 20)
	}
	for i := 0; i < 10; i++ {
		recordNow(s, "http.latency_ms", 900)
	}

	want, ok := mergeAll(s, "http.latency_ms")
	if !ok {
		t.Fatal("nothing recorded")
	}
	wantQ := want.h.quantiles(0.50, 0.90, 0.99)

	metrics, _, err := decodeSnapshot(s.snapshot(now))
	if err != nil {
		t.Fatal(err)
	}
	restored := newStore()
	restored.load(metrics, now)

	got, ok := mergeAll(restored, "http.latency_ms")
	if !ok {
		t.Fatal("the metric did not survive")
	}
	gotQ := got.h.quantiles(0.50, 0.90, 0.99)

	for i, q := range []string{"p50", "p90", "p99"} {
		if gotQ[i] != wantQ[i] {
			t.Errorf("%s = %v after a round trip, want %v", q, gotQ[i], wantQ[i])
		}
	}
	// And the one that makes the point: p99 must still see the slow tail.
	if gotQ[2] < 500 {
		t.Errorf("p99 = %v after restore; the slow tail was lost", gotQ[2])
	}
}

func TestSnapshotOfAnEmptyStore(t *testing.T) {
	s := newStore()
	now := time.Now()

	metrics, _, err := decodeSnapshot(s.snapshot(now))
	if err != nil {
		t.Fatalf("an empty snapshot did not decode: %v", err)
	}
	if len(metrics) != 0 {
		t.Errorf("an empty store produced %d metrics", len(metrics))
	}
}

// --- what is deliberately left out ---

// Self-metrics describe one process, and the process that loads the file is
// a different one. Carrying a predecessor's counters forward would make a
// counter appear to fall the moment the new process starts its own at zero -
// the one thing a counter must never do (§31).
func TestSnapshotExcludesTheReservedNamespace(t *testing.T) {
	s := newStore()
	now := time.Now()

	recordNow(s, "svc.real", 1)
	if err := s.record(now, Event{Name: selfShed, Value: 99, TS: now.UnixMilli()}); err != nil {
		t.Fatal(err)
	}

	metrics, _, err := decodeSnapshot(s.snapshot(now))
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range metrics {
		if reserved(m.name) {
			t.Errorf("%s was written to the snapshot", m.name)
		}
	}
	if len(metrics) != 1 {
		t.Errorf("snapshot holds %d metrics, want only the real one", len(metrics))
	}

	// And a file that does contain one was not written by this server, so
	// loading it must refuse rather than trust it.
	forged := []snapshotMetric{{
		name:    selfShed,
		buckets: map[int64]*Agg{bucketAt(0): {Count: 1, Sum: 0, Min: 0, Max: 0}},
	}}
	restored := newStore()
	if got, want := restored.load(forged, now), (loadResult{reserved: 1}); got != want {
		t.Errorf("load of a reserved name = %+v, want %+v", got, want)
	}
}

// Buckets that aged out while the server was down are not restored. That is
// not data loss, it is what retention means (§10).
func TestLoadDropsWhatAgedOutWhileDown(t *testing.T) {
	s := newStore()
	now := time.Now()

	seedBucket(s, "half.stale", bucketAt(window+time.Minute), &Agg{Count: 3, Sum: 3, Min: 1, Max: 1})
	seedBucket(s, "half.stale", bucketAt(0), &Agg{Count: 7, Sum: 7, Min: 1, Max: 1})
	seedBucket(s, "all.stale", bucketAt(window+time.Minute), &Agg{Count: 9, Sum: 9, Min: 1, Max: 1})

	// Snapshotting already drops the stale ones, so the file is smaller too.
	metrics, _, err := decodeSnapshot(s.snapshot(now))
	if err != nil {
		t.Fatal(err)
	}
	if len(metrics) != 1 || metrics[0].name != "half.stale" {
		t.Fatalf("snapshot holds %d metrics (%+v), want only half.stale", len(metrics), metrics)
	}
	if len(metrics[0].buckets) != 1 {
		t.Errorf("half.stale kept %d buckets, want only the live one", len(metrics[0].buckets))
	}

	restored := newStore()
	restored.load(metrics, now)
	got, ok := mergeAll(restored, "half.stale")
	if !ok || got.Count != 7 {
		t.Errorf("half.stale = %+v (ok=%v), want Count=7", got, ok)
	}
	if _, ok := mergeAll(restored, "all.stale"); ok {
		t.Error("an entirely stale metric was restored")
	}
}

// A snapshot older than the whole window restores nothing, and that is the
// correct outcome rather than a failure.
func TestAnEntirelyStaleSnapshotLoadsNothing(t *testing.T) {
	s := newStore()
	then := time.Now().Add(-2 * window)

	if err := s.record(then, Event{Name: "old.metric", Value: 1, TS: then.UnixMilli()}); err != nil {
		t.Fatal(err)
	}

	metrics, _, err := decodeSnapshot(s.snapshot(then))
	if err != nil {
		t.Fatal(err)
	}

	restored := newStore()
	got := restored.load(metrics, time.Now())
	if want := (loadResult{stale: 1}); got != want {
		t.Errorf("load of a snapshot older than the window = %+v, want %+v", got, want)
	}
}

// The cardinality cap still applies (§27): a snapshot taken under a larger
// cap, or restored onto a server configured with a smaller one, must not be
// able to exceed it just because the data used to fit.
func TestLoadRespectsTheCardinalityCap(t *testing.T) {
	now := time.Now()

	s := newStore()
	metrics := make([]snapshotMetric, 0, maxMetricsPerShard+50)
	for _, name := range namesForShard(t, s, 0, maxMetricsPerShard+50) {
		metrics = append(metrics, snapshotMetric{
			name:    name,
			buckets: map[int64]*Agg{bucketAt(0): {Count: 1, Sum: 1, Min: 1, Max: 1}},
		})
	}

	res := s.load(metrics, now)

	want := loadResult{loaded: maxMetricsPerShard, buckets: maxMetricsPerShard, overCap: 50}
	if res != want {
		t.Errorf("load = %+v, want %+v", res, want)
	}
	if got := metricCount(s); got != maxMetricsPerShard {
		t.Errorf("store holds %d metrics, past the cap", got)
	}
}

// --- a damaged file ---

// A snapshot that has been corrupted must be refused, not misread. Every
// single-byte change has to be caught, or a flipped bit becomes a wrong
// number an operator has no way to question.
func TestEveryCorruptionIsRejected(t *testing.T) {
	s := newStore()
	now := time.Now()
	recordNow(s, "svc.metric", 12.5)
	recordNow(s, "other.metric", -3)

	good := s.snapshot(now)
	if _, _, err := decodeSnapshot(good); err != nil {
		t.Fatalf("the undamaged snapshot did not decode: %v", err)
	}

	// Flip a bit in every byte in turn.
	for i := range good {
		bad := append([]byte(nil), good...)
		bad[i] ^= 0x01

		if _, _, err := decodeSnapshot(bad); err == nil {
			t.Fatalf("a snapshot with byte %d of %d flipped was accepted", i, len(good))
		}
	}

	// And every truncation.
	for n := 0; n < len(good); n++ {
		if _, _, err := decodeSnapshot(good[:n]); err == nil {
			t.Fatalf("a snapshot truncated to %d of %d bytes was accepted", n, len(good))
		}
	}
}

func TestSnapshotHeaderIsChecked(t *testing.T) {
	s := newStore()
	recordNow(s, "svc.metric", 1)
	good := s.snapshot(time.Now())

	cases := map[string][]byte{
		"empty":             {},
		"too short":         []byte("MF"),
		"wrong magic":       append([]byte("NOTASNAP"), good[len(snapMagic):]...),
		"header only":       []byte(snapMagic),
		"plausible garbage": make([]byte, 512),
	}
	for name, in := range cases {
		if _, _, err := decodeSnapshot(in); err == nil {
			t.Errorf("%s was accepted as a snapshot", name)
		}
	}
}

// A length prefix is the dangerous field in any binary format: a damaged one
// claiming four billion buckets must be an error rather than an allocation.
// The checksum would normally catch it, so it is recomputed here - this is
// the case where an attacker, or a bug in the writer, produces a consistent
// file that is still nonsense.
func TestAbsurdLengthsAreRefusedRatherThanAllocated(t *testing.T) {
	s := newStore()
	now := time.Now()
	recordNow(s, "svc.metric", 1)
	good := s.snapshot(now)

	// The metric count sits after the magic, the timestamp, the bucket
	// grid (§42) and the shard key (§24).
	countAt := keyAt() + shardKeySize

	for _, claim := range []uint32{1 << 20, 1 << 28, math.MaxUint32} {
		bad := append([]byte(nil), good...)
		binary.LittleEndian.PutUint32(bad[countAt:], claim)

		// Re-checksum, so this tests the bounds checks rather than the CRC.
		body := bad[:len(bad)-4]
		binary.LittleEndian.PutUint32(bad[len(bad)-4:], crc32.Checksum(body, crcTable))

		_, _, err := decodeSnapshot(bad)
		if err == nil {
			t.Errorf("a snapshot claiming %d metrics was accepted", claim)
			continue
		}
		if !strings.Contains(err.Error(), "remaining bytes") {
			t.Errorf("claiming %d metrics gave %q, want a bounds complaint", claim, err)
		}
	}
}

// Trailing bytes mean the file is not what it says it is, even with a valid
// checksum - two snapshots concatenated, say.
func TestTrailingBytesAreRejected(t *testing.T) {
	s := newStore()
	recordNow(s, "svc.metric", 1)
	good := s.snapshot(time.Now())

	bad := append(append([]byte(nil), good[:len(good)-4]...), 0, 0, 0)
	bad = append(bad, make([]byte, 4)...)
	binary.LittleEndian.PutUint32(bad[len(bad)-4:], crc32.Checksum(bad[:len(bad)-4], crcTable))

	if _, _, err := decodeSnapshot(bad); err == nil {
		t.Error("a snapshot with trailing bytes was accepted")
	}
}

// A file cut short and then given a valid checksum gets past everything
// above, so it is the only way to reach the bounds checks inside a record -
// and the reader's sticky error, which lets a record be decoded without
// checking every field. Cut at every length, so the failure lands on every
// field in turn.
func TestResealedTruncationsAreRejected(t *testing.T) {
	s := newStore()
	for i, v := range []float64{12.5, -3, 0, 7} {
		recordNow(s, fmt.Sprintf("svc.metric.%d", i%3), v)
	}
	good := s.snapshot(time.Now())
	body := good[:len(good)-4]

	for n := 0; n < len(body); n++ {
		bad := append([]byte(nil), body[:n]...)
		bad = binary.LittleEndian.AppendUint32(bad, crc32.Checksum(bad, crcTable))

		if _, _, err := decodeSnapshot(bad); err == nil {
			t.Fatalf("a snapshot cut to %d of %d bytes and re-checksummed was accepted",
				n, len(body))
		}
	}
}

// --- on disk ---

func TestWriteAndReadSnapshotFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snap.bin")

	s := newStore()
	now := time.Now()
	for i := 0; i < 50; i++ {
		recordNow(s, fmt.Sprintf("svc.metric.%d", i), float64(i))
	}

	if err := newSnapshotter(s, path).write(now); err != nil {
		t.Fatal(err)
	}

	restored := newStore()
	res := newSnapshotter(restored, path).restore(now)
	if len(res.problems) != 0 {
		t.Fatalf("problems restoring: %v", res.problems)
	}
	if want := (loadResult{loaded: 50, buckets: 50}); res.loadResult != want {
		t.Errorf("load = %+v, want %+v", res.loadResult, want)
	}
	if got := metricCount(restored); got != 50 {
		t.Errorf("restored store holds %d metrics, want 50", got)
	}
}

// A first start has nothing to restore, and that must not be an error -
// persistence should start working rather than need setting up.
func TestReadingAMissingSnapshotIsNotAnError(t *testing.T) {
	s := newStore()
	path := filepath.Join(t.TempDir(), "does-not-exist.bin")

	res := newSnapshotter(s, path).restore(time.Now())
	if len(res.problems) != 0 {
		t.Errorf("a missing snapshot produced problems: %v", res.problems)
	}
	if res.loadResult != (loadResult{}) {
		t.Errorf("load = %+v from a missing file", res.loadResult)
	}
}

// A corrupt file on disk is an error rather than a silent empty start: an
// operator who has persistence configured should be told it failed, not left
// wondering where the data went.
func TestReadingACorruptSnapshotIsAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")
	if err := os.WriteFile(path, []byte("this is not a snapshot"), 0o600); err != nil {
		t.Fatal(err)
	}

	s := newStore()
	res := newSnapshotter(s, path).restore(time.Now())
	if len(res.problems) == 0 {
		t.Error("a corrupt snapshot file loaded without complaint")
	}
	if res.from != "" {
		t.Errorf("a corrupt snapshot was loaded from %q", res.from)
	}
}

// Writing must replace the previous snapshot rather than append to it or
// leave a partial file where a good one was.
func TestWritingReplacesThePreviousSnapshot(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snap.bin")
	now := time.Now()

	first := newStore()
	recordNow(first, "first.metric", 1)
	if err := newSnapshotter(first, path).write(now); err != nil {
		t.Fatal(err)
	}

	second := newStore()
	recordNow(second, "second.metric", 2)
	if err := newSnapshotter(second, path).write(now); err != nil {
		t.Fatal(err)
	}

	restored := newStore()
	if res := newSnapshotter(restored, path).restore(now); res.from == "" {
		t.Fatalf("nothing restored: %v", res.problems)
	}
	if _, ok := mergeAll(restored, "second.metric"); !ok {
		t.Error("the second snapshot was not the one on disk")
	}
	if _, ok := mergeAll(restored, "first.metric"); ok {
		t.Error("the first snapshot's data is still there; the write appended rather than replaced")
	}

	// And no temporary files were left behind.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		// snap.bin.prev is expected once a second write has rotated one.
		if e.Name() != "snap.bin" && e.Name() != "snap.bin.prev" {
			t.Errorf("left %q behind in the snapshot directory", e.Name())
		}
	}
}

func BenchmarkSnapshot(b *testing.B) {
	s := storeWithMetrics(2000)
	now := time.Now()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if len(s.snapshot(now)) == 0 {
			b.Fatal("empty snapshot")
		}
	}
}

func BenchmarkDecodeSnapshot(b *testing.B) {
	s := storeWithMetrics(2000)
	data := s.snapshot(time.Now())

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := decodeSnapshot(data); err != nil {
			b.Fatal(err)
		}
	}
}

// --- the whole lifecycle ---

// runUntil starts a server on its own listener and returns a stop function.
func runUntil(t *testing.T, snapPath string) (addr string, stop func() error) {
	t.Helper()
	t.Setenv("METRICFLOW_SNAPSHOT", snapPath)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- run(ctx, ln) }()

	// A server that refuses to start returns before it ever calls Serve,
	// which leaves the listener open with nobody accepting - so a request to
	// it connects and then waits forever rather than being refused. Caught
	// here, because otherwise every caller hangs until its client gives up,
	// and a test that takes ten minutes to fail is a test nobody runs.
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-errc:
		cancel()
		ln.Close()
		t.Fatalf("the server failed to start: %v", err)
	default:
	}

	deadline := time.After(20 * time.Second)
	for {
		resp, err := testClient.Get("http://" + ln.Addr().String() + "/health")
		if err == nil {
			resp.Body.Close()
			break
		}
		select {
		case <-deadline:
			cancel()
			ln.Close()
			t.Fatal("the server never became healthy")
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}

	return ln.Addr().String(), func() error {
		cancel()
		select {
		case err := <-errc:
			return err
		case <-time.After(20 * time.Second):
			return errors.New("the server did not shut down")
		}
	}
}

// testClient has a timeout, so a server that stops answering fails a test in
// seconds rather than hanging it. http.DefaultClient has none.
//
// Keep-alives are off to stop the transport leaving pooled connections
// behind. A connection it opened and did not end up using is, from the
// server's side, a socket that has never sent a byte - which Shutdown will
// not close until readHeaderTimeout does, adding five seconds to a restart
// test that is otherwise instant.
//
// It makes that rarer rather than impossible: a run of these tests still
// occasionally takes the five seconds, so something else opens one too. That
// is a slow test and not a wrong one, because the server now survives it -
// which is the only reason this is a comment and not a bug.
var testClient = &http.Client{
	Timeout:   10 * time.Second,
	Transport: &http.Transport{DisableKeepAlives: true},
}

func postEvent(t *testing.T, addr, name string, value float64) {
	t.Helper()
	body := fmt.Sprintf(`{"name":%q,"value":%v,"ts":%d}`, name, value, time.Now().UnixMilli())

	resp, err := testClient.Post("http://"+addr+"/ingest", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ingest returned %d", resp.StatusCode)
	}
}

func fetchStats(t *testing.T, addr, query string) StatsResponse {
	t.Helper()
	resp, err := testClient.Get("http://" + addr + "/stats" + query)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var out StatsResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

// The claim §32 exists to make: a planned restart loses nothing. Driven
// through the real lifecycle - a real listener, real HTTP, a real shutdown -
// because every part of this is in run() rather than in the store.
func TestDataSurvivesAGracefulRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")

	addr, stop := runUntil(t, path)
	for i := 0; i < 100; i++ {
		postEvent(t, addr, "svc.api.latency", float64(10+i%5))
	}
	postEvent(t, addr, "svc.api.errors", 3)

	before := fetchStats(t, addr, "")
	if err := stop(); err != nil {
		t.Fatalf("shutting down: %v", err)
	}

	// A different process, as far as the store is concerned.
	addr2, stop2 := runUntil(t, path)
	defer stop2()

	after := fetchStats(t, addr2, "")

	for _, name := range []string{"svc.api.latency", "svc.api.errors"} {
		b, ok := before.Metrics[name]
		if !ok {
			t.Fatalf("%s was missing before the restart", name)
		}
		a, ok := after.Metrics[name]
		if !ok {
			t.Errorf("%s did not survive the restart", name)
			continue
		}
		if a.Count != b.Count || a.Avg != b.Avg || a.Min != b.Min || a.Max != b.Max {
			t.Errorf("%s: count/avg = %d/%v after, %d/%v before",
				name, a.Count, a.Avg, b.Count, b.Avg)
		}
		// The percentiles are the part a lossy format would flatten.
		if a.P99 != b.P99 {
			t.Errorf("%s: p99 = %v after, %v before", name, a.P99, b.P99)
		}
	}
}

// Self-metrics are the exception, and must be: they describe a process, and
// this is a new one (§31).
func TestSelfMetricsDoNotSurviveARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")

	addr, stop := runUntil(t, path)
	postEvent(t, addr, "svc.real", 1)

	// Wait for the reporter's first sample to be visible.
	deadline := time.After(10 * time.Second)
	for len(fetchStats(t, addr, "?prefix="+selfPrefix).Metrics) == 0 {
		select {
		case <-deadline:
			t.Fatal("no self-metrics before the restart")
		default:
			time.Sleep(10 * time.Millisecond)
		}
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}

	// The file must not contain them at all.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	metrics, _, err := decodeSnapshot(data)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range metrics {
		if reserved(m.name) {
			t.Errorf("%s was persisted", m.name)
		}
	}

	// And the real metric did survive, or this test proves nothing about
	// the exclusion being selective.
	addr2, stop2 := runUntil(t, path)
	defer stop2()
	if _, ok := fetchStats(t, addr2, "").Metrics["svc.real"]; !ok {
		t.Error("svc.real did not survive; the snapshot carried nothing")
	}
}

// Persistence is off unless asked for, so a server that was never configured
// for it behaves exactly as it did before §32 - including leaving no files
// behind.
func TestPersistenceIsOffByDefault(t *testing.T) {
	dir := t.TempDir()

	addr, stop := runUntil(t, "")
	postEvent(t, addr, "svc.api", 1)
	if err := stop(); err != nil {
		t.Fatal(err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("an unconfigured server wrote %d files", len(entries))
	}
}

// A path the operator got wrong is found at startup rather than at the first
// tick, and is fatal: it is certainly wrong, and nothing is lost by refusing
// to start.
//
// This is the contrast with TestACorruptSnapshotDoesNotStopStartup, and the
// distinction §33 turns on: a bad path is a configuration error that only
// refusing can make visible, while a file that will not decode is a data
// problem the server can survive. Both used to be fatal.
func TestAnUnwritableSnapshotPathStopsStartup(t *testing.T) {
	t.Setenv("METRICFLOW_SNAPSHOT", filepath.Join(t.TempDir(), "no-such-dir", "snap.bin"))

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
			t.Fatal("the server started with an unwritable snapshot path")
		}
		if !strings.Contains(err.Error(), "snap.bin") {
			t.Errorf("error = %q, want it to name the path", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the server neither started nor failed")
	}
}

// A corrupt snapshot must NOT stop the server from starting, which reverses
// what §32 did here.
//
// The two failures are different. A path the operator got wrong is a
// configuration error, found before anything has been served, and refusing to
// start is the only way to make it visible. A file that will not decode is a
// data problem: the configuration is fine. Refusing to start on that turns a
// damaged cache into a permanent outage, because the server cannot come back
// until somebody deletes the file by hand.
func TestACorruptSnapshotDoesNotStopStartup(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snap.bin")

	// Both generations damaged, so there is nothing to fall back to.
	for _, p := range []string{path, path + ".prev"} {
		if err := os.WriteFile(p, []byte("definitely not a snapshot"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	addr, stop := runUntil(t, path)

	// It is serving, which is the whole claim.
	postEvent(t, addr, "svc.after.corruption", 1)
	if _, ok := fetchStats(t, addr, "").Metrics["svc.after.corruption"]; !ok {
		t.Error("the server started but is not recording")
	}

	if err := stop(); err != nil {
		t.Fatalf("shutting down: %v", err)
	}

	// And it replaced the damaged file rather than leaving it to fail again
	// on every future start.
	restored := newStore()
	if res := newSnapshotter(restored, path).restore(time.Now()); res.from == "" {
		t.Errorf("the damaged snapshot is still there: %v", res.problems)
	}
}

// --- under concurrency ---

// A snapshot is taken from a live server, so it is read while ingest writes,
// the sweeper deletes and /stats walks. It takes the same per-shard locks as
// everything else (§24), and this says so rather than assuming it.
//
// Two things are checked. Every snapshot must decode - a torn write would
// produce a file that fails its own checksum or its own bounds - and every
// metric inside one must be internally consistent, because each metric's
// buckets are read under a single lock hold.
//
// Consistency is checkable because every event for a metric carries that
// metric's own constant value, so min, max and sum/count must all equal it.
// A metric captured half-updated would not satisfy that.
func TestSnapshottingWhileEverythingElseRuns(t *testing.T) {
	const (
		writers   = 8
		perWriter = 3000
		snappers  = 2
	)

	s := newStore()

	// Stable metrics, each with its own constant value.
	value := map[string]float64{}
	for i := 0; i < 24; i++ {
		value[fmt.Sprintf("stable.%02d", i)] = float64(i + 1)
	}

	var (
		wgWork   sync.WaitGroup
		wgBg     sync.WaitGroup
		done     atomic.Bool
		taken    atomic.Int64
		failures = make(chan string, 32)
	)
	fail := func(msg string) {
		select {
		case failures <- msg:
		default:
		}
	}

	// Writers: half to the stable set, half creating names the sweeper will
	// reclaim, so the shards' own maps are under constant write. Reusing a
	// handful of names would leave the snapshot walk with nothing to race
	// against - the lesson §31's concurrency test had to learn.
	stale := time.Now().Add(-window - time.Minute)
	names := make([]string, 0, len(value))
	for n := range value {
		names = append(names, n)
	}

	for w := 0; w < writers; w++ {
		wgWork.Add(1)
		go func(w int) {
			defer wgWork.Done()
			for i := 0; i < perWriter; i++ {
				now := time.Now()
				if i%2 == 0 {
					n := names[i%len(names)]
					_ = s.record(now, Event{Name: n, Value: value[n], TS: now.UnixMilli()})
				} else {
					_ = s.record(stale, Event{
						Name:  fmt.Sprintf("churn.%d.%d", w, i),
						Value: 1, TS: stale.UnixMilli()})
				}
			}
		}(w)
	}

	for sn := 0; sn < snappers; sn++ {
		wgBg.Add(1)
		go func() {
			defer wgBg.Done()
			for !done.Load() {
				data := s.snapshot(time.Now())

				metrics, _, err := decodeSnapshot(data)
				if err != nil {
					fail(fmt.Sprintf("a snapshot taken under load did not decode: %v", err))
					return
				}
				taken.Add(1)

				for _, m := range metrics {
					v, ok := value[m.name]
					if !ok {
						continue // one of the churn metrics
					}
					for key, a := range m.buckets {
						if a.Count <= 0 {
							fail(fmt.Sprintf("%s bucket %d has Count=%d", m.name, key, a.Count))
							continue
						}
						if a.Min != v || a.Max != v || a.Sum != v*float64(a.Count) {
							fail(fmt.Sprintf(
								"%s bucket %d is torn: count=%d sum=%v min=%v max=%v, every value is %v",
								m.name, key, a.Count, a.Sum, a.Min, a.Max, v))
						}
					}
				}
			}
		}()
	}

	wgBg.Add(1)
	go func() {
		defer wgBg.Done()
		for !done.Load() {
			s.sweep(time.Now())
		}
	}()

	wgWork.Wait()
	done.Store(true)
	wgBg.Wait()
	close(failures)

	for msg := range failures {
		t.Error(msg)
	}
	if taken.Load() == 0 {
		t.Fatal("no snapshot completed; nothing here overlapped")
	}
}

// Writing to disk under load has the same requirement, plus one more: the
// file left behind must be a whole snapshot rather than whichever bytes the
// last writer happened to flush.
func TestWritingSnapshotsToDiskUnderLoad(t *testing.T) {
	const (
		writers   = 8
		perWriter = 2000
	)

	path := filepath.Join(t.TempDir(), "snap.bin")
	s := newStore()
	sn := newSnapshotter(s, path)

	var (
		wgWork sync.WaitGroup
		wgBg   sync.WaitGroup
		done   atomic.Bool
		wrote  atomic.Int64
		errs   = make(chan error, 8)
	)

	stale := time.Now().Add(-window - time.Minute)
	for w := 0; w < writers; w++ {
		wgWork.Add(1)
		go func(w int) {
			defer wgWork.Done()
			for i := 0; i < perWriter; i++ {
				now := time.Now()
				if i%2 == 0 {
					_ = s.record(now, Event{
						Name: fmt.Sprintf("live.%02d", i%16), Value: 2, TS: now.UnixMilli()})
				} else {
					_ = s.record(stale, Event{
						Name:  fmt.Sprintf("churn.%d.%d", w, i),
						Value: 1, TS: stale.UnixMilli()})
				}
			}
		}(w)
	}

	// Writer and reader of the same file at once, which is what a restart
	// racing a snapshot would look like.
	wgBg.Add(1)
	go func() {
		defer wgBg.Done()
		for !done.Load() {
			if err := sn.write(time.Now()); err != nil {
				select {
				case errs <- err:
				default:
				}
				return
			}
			wrote.Add(1)

			// Read it straight back: the rename is what guarantees this
			// sees a whole file rather than a partial one.
			restored := newStore()
			if res := newSnapshotter(restored, path).restore(time.Now()); len(res.problems) > 0 {
				select {
				case errs <- fmt.Errorf("reading back a snapshot written under load: %v", res.problems):
				default:
				}
				return
			}
		}
	}()

	wgWork.Wait()
	done.Store(true)
	wgBg.Wait()
	close(errs)

	for err := range errs {
		t.Error(err)
	}
	if wrote.Load() == 0 {
		t.Fatal("no snapshot was written")
	}

	// One more now that everything has stopped, and assert on that rather
	// than on whatever the loop last managed. The writers finish in a
	// couple of milliseconds while a write-and-read-back takes longer, so
	// the loop can legitimately get exactly one snapshot in - the empty one
	// it took before any writer had recorded anything. Asserting on that
	// was a flake, and it failed on the second run rather than the first.
	if err := sn.write(time.Now()); err != nil {
		t.Fatal(err)
	}

	restored := newStore()
	res := newSnapshotter(restored, path).restore(time.Now())
	if len(res.problems) > 0 {
		t.Fatalf("problems: %v", res.problems)
	}
	if res.loaded == 0 {
		t.Error("a snapshot of the final state held nothing")
	}
}

// --- keeping the previous generation ---

func snapshotOf(t *testing.T, names ...string) *Store {
	t.Helper()
	s := newStore()
	for _, n := range names {
		recordNow(s, n, 1)
	}
	return s
}

// The second write keeps the first, which is the whole point: a snapshot that
// turns out to be unreadable must not be the only copy.
func TestWritingRotatesThePreviousGeneration(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snap.bin")
	now := time.Now()

	sn := newSnapshotter(snapshotOf(t, "first.metric"), path)
	if err := sn.write(now); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sn.prev()); !errors.Is(err, os.ErrNotExist) {
		t.Error("the first write created a previous generation out of nothing")
	}

	// A second write through the same snapshotter promotes the first file.
	sn.store = snapshotOf(t, "second.metric")
	if err := sn.write(now); err != nil {
		t.Fatal(err)
	}

	current := newStore()
	if res := newSnapshotter(current, path).restore(now); res.from != path {
		t.Fatalf("restored from %q, want the current file", res.from)
	}
	if _, ok := mergeAll(current, "second.metric"); !ok {
		t.Error("the current file does not hold the newest data")
	}

	// And the previous generation holds what the current one replaced.
	prev := newStore()
	prevSnap := newSnapshotter(prev, sn.prev())
	if res := prevSnap.restore(now); res.from == "" {
		t.Fatalf("the previous generation is not loadable: %v", res.problems)
	}
	if _, ok := mergeAll(prev, "first.metric"); !ok {
		t.Error("the previous generation does not hold the older data")
	}
}

// The fallback §32 asked for: a corrupt current file must not cost the data,
// because there is a copy behind it.
func TestRestoreFallsBackToThePreviousGeneration(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snap.bin")
	now := time.Now()

	sn := newSnapshotter(snapshotOf(t, "older.metric"), path)
	if err := sn.write(now); err != nil {
		t.Fatal(err)
	}
	sn.store = snapshotOf(t, "newer.metric")
	if err := sn.write(now); err != nil {
		t.Fatal(err)
	}

	// Damage the current file, leaving the previous one intact.
	if err := os.WriteFile(path, []byte("shredded"), 0o600); err != nil {
		t.Fatal(err)
	}

	restored := newStore()
	res := newSnapshotter(restored, path).restore(now)

	if res.from != sn.prev() {
		t.Fatalf("restored from %q, want the previous generation", res.from)
	}
	if len(res.problems) != 1 {
		t.Errorf("problems = %v, want exactly one - the corrupt current file", res.problems)
	}
	if _, ok := mergeAll(restored, "older.metric"); !ok {
		t.Error("the fallback did not bring the older data back")
	}
	// The data that was lost is the newest, which is the cost of the
	// fallback and worth being explicit about.
	if _, ok := mergeAll(restored, "newer.metric"); ok {
		t.Error("the corrupt current file was loaded after all")
	}
}

// The subtle one. On startup the file on disk may be the corrupt one that
// just failed to load; rotating it would overwrite a good previous
// generation with a known-bad file, turning one damaged copy into two. Only
// a file this process wrote is ever promoted.
func TestAKnownBadCurrentFileIsNeverPromoted(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snap.bin")
	now := time.Now()

	// Build a good previous generation the way a running server would.
	sn := newSnapshotter(snapshotOf(t, "precious.metric"), path)
	if err := sn.write(now); err != nil {
		t.Fatal(err)
	}
	sn.store = snapshotOf(t, "newer.metric")
	if err := sn.write(now); err != nil {
		t.Fatal(err)
	}
	if _, ok := mergeAll(mustRestore(t, sn.prev(), now), "precious.metric"); !ok {
		t.Fatal("setup: the previous generation is not what was expected")
	}

	// Now a restart: the current file is corrupt, and a fresh snapshotter
	// has no memory of having written anything.
	if err := os.WriteFile(path, []byte("shredded"), 0o600); err != nil {
		t.Fatal(err)
	}

	restarted := newStore()
	fresh := newSnapshotter(restarted, path)
	if res := fresh.restore(now); res.from != fresh.prev() {
		t.Fatalf("restored from %q, want the previous generation", res.from)
	}

	// The startup write must replace the corrupt file without promoting it.
	if err := fresh.write(now); err != nil {
		t.Fatal(err)
	}

	if _, ok := mergeAll(mustRestore(t, fresh.prev(), now), "precious.metric"); !ok {
		t.Error("the corrupt current file was rotated over the good previous one")
	}
	if _, ok := mergeAll(mustRestore(t, path, now), "precious.metric"); !ok {
		t.Error("the new current file does not hold what was restored")
	}
}

func mustRestore(t *testing.T, path string, now time.Time) *Store {
	t.Helper()
	s := newStore()
	res := newSnapshotter(s, path).restore(now)
	if res.from == "" {
		t.Fatalf("%s is not loadable: %v", path, res.problems)
	}
	return s
}

// Both copies gone is the only case with nothing to fall back to, and it has
// to be reported rather than looking like a clean first start.
func TestBothGenerationsUnusableIsReported(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snap.bin")

	for _, p := range []string{path, path + ".prev"} {
		if err := os.WriteFile(p, []byte("shredded"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	res := newSnapshotter(newStore(), path).restore(time.Now())
	if res.from != "" {
		t.Errorf("restored from %q, want nothing", res.from)
	}
	if len(res.problems) != 2 {
		t.Errorf("problems = %v, want one per unusable file", res.problems)
	}
}

// A first start has neither file, which is not a problem and must not be
// reported as one.
func TestNeitherGenerationPresentIsSilent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")

	res := newSnapshotter(newStore(), path).restore(time.Now())
	if res.from != "" || len(res.problems) != 0 {
		t.Errorf("from = %q, problems = %v; want a silent empty start", res.from, res.problems)
	}
}

// A crash between the two renames leaves no current file and a good previous
// one. That window is real, so the fallback has to cover it.
func TestACrashBetweenRenamesIsRecoverable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snap.bin")
	now := time.Now()

	sn := newSnapshotter(snapshotOf(t, "survivor.metric"), path)
	if err := sn.write(now); err != nil {
		t.Fatal(err)
	}
	sn.store = snapshotOf(t, "newer.metric")
	if err := sn.write(now); err != nil {
		t.Fatal(err)
	}

	// The state a crash between the renames leaves behind.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	restored := newStore()
	res := newSnapshotter(restored, path).restore(now)
	if res.from != sn.prev() {
		t.Fatalf("restored from %q, want the previous generation", res.from)
	}
	if len(res.problems) != 0 {
		t.Errorf("problems = %v; a missing current file is not an error", res.problems)
	}
	if _, ok := mergeAll(restored, "survivor.metric"); !ok {
		t.Error("the previous generation did not carry the data")
	}
}

// The wiring, end to end: a server that started with a damaged snapshot says
// so in its own metrics.
//
// This is the assertion the previous commit deferred. Checking that the
// counter increments when the increment method is called proves nothing -
// what matters is that the startup path calls it, and that the number
// reaches a client through the ordinary query path, because that is the only
// form in which anybody will ever see it.
func TestACorruptSnapshotIsVisibleInStats(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snap.bin")
	for _, p := range []string{path, path + ".prev"} {
		if err := os.WriteFile(p, []byte("shredded"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	addr, stop := runUntil(t, path)
	defer stop()

	// The reporter samples once at startup, but on its own goroutine, so
	// the first sample may not have landed yet.
	// Both files were unusable, so both are counted...
	if got := awaitSelfMetric(t, addr, selfSnapLoadFail); got.Max != 2 {
		t.Errorf("%s = %v, want both damaged files counted", selfSnapLoadFail, got.Max)
	}
	// ...and this is the one that means data was actually lost.
	if got := awaitSelfMetric(t, addr, selfSnapEmptyStart); got.Max != 1 {
		t.Errorf("%s = %v, want 1", selfSnapEmptyStart, got.Max)
	}
}

// The case the live demo exposed. A damaged current generation that the
// previous one rescued loses nothing - and would therefore look exactly like
// a healthy restart if the only counter were "started empty". The newest
// snapshot being broken is worth seeing while there is still a second copy
// left to lose.
func TestAFallbackIsVisibleEvenThoughNothingWasLost(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")

	// A run that leaves two good generations behind it.
	addr, stop := runUntil(t, path)
	postEvent(t, addr, "svc.requests", 1)
	if err := stop(); err != nil {
		t.Fatalf("shutting down: %v", err)
	}
	addr, stop = runUntil(t, path)
	if err := stop(); err != nil {
		t.Fatalf("shutting down: %v", err)
	}
	if _, err := os.Stat(path + ".prev"); err != nil {
		t.Fatalf("setup: no previous generation to fall back to: %v", err)
	}

	// Damage only the current one.
	if err := os.WriteFile(path, []byte("shredded"), 0o600); err != nil {
		t.Fatal(err)
	}

	addr, stop = runUntil(t, path)
	defer stop()

	// Nothing was lost...
	if _, ok := fetchStats(t, addr, "").Metrics["svc.requests"]; !ok {
		t.Error("the fallback did not bring the data back")
	}
	if got := awaitSelfMetric(t, addr, selfSnapEmptyStart); got.Max != 0 {
		t.Errorf("%s = %v, want 0 - the fallback succeeded", selfSnapEmptyStart, got.Max)
	}
	// ...and the damage is still reported.
	if got := awaitSelfMetric(t, addr, selfSnapLoadFail); got.Max != 1 {
		t.Errorf("%s = %v, want the damaged current generation counted",
			selfSnapLoadFail, got.Max)
	}
}

// The other side of it: a server that restored cleanly must report no
// failures, or the metric is just a constant and an alert on it would fire
// on every healthy restart.
func TestACleanRestartReportsNoLoadFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")

	addr, stop := runUntil(t, path)
	postEvent(t, addr, "svc.requests", 1)
	if err := stop(); err != nil {
		t.Fatalf("shutting down: %v", err)
	}

	addr, stop = runUntil(t, path)
	defer stop()

	if _, ok := fetchStats(t, addr, "").Metrics["svc.requests"]; !ok {
		t.Fatal("setup: the restart did not restore the data")
	}

	// Waiting for the metric to be present first, because "absent" would
	// satisfy a check for zero without proving anything at all.
	for _, name := range []string{selfSnapLoadFail, selfSnapEmptyStart} {
		if got := awaitSelfMetric(t, addr, name); got.Max != 0 {
			t.Errorf("%s = %v after a clean restart, want 0", name, got.Max)
		}
	}
}

// awaitSelfMetric waits for the reporter's first sample to land. It runs on
// its own goroutine, so a metric may legitimately not be there yet.
func awaitSelfMetric(t *testing.T, addr, name string) MetricStats {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for {
		if got, ok := fetchStats(t, addr, "").Metrics[name]; ok {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s was never published", name)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// --- the bucket grid (§42) ---

// rechecksum fixes up the trailing CRC after a snapshot has been edited, so
// a test exercises the check it means to rather than the checksum.
func rechecksum(b []byte) []byte {
	binary.LittleEndian.PutUint32(b[len(b)-4:], crc32.Checksum(b[:len(b)-4], crcTable))
	return b
}

// gridAt is where the bucket grid sits in the header: after the magic and
// the written-at timestamp.
func gridAt() int { return len(snapMagic) + 8 }

// A snapshot written on a different bucket grid must be refused.
//
// Bucket keys are absolute unix seconds, so a 15-second bucket and a
// 10-second one look identical from the key alone. Restoring across a
// change used to succeed in silence and leave one metric with buckets on
// two grids at once.
func TestASnapshotFromADifferentGridIsRefused(t *testing.T) {
	s := newStore()
	recordNow(s, "svc.metric", 1)

	bad := append([]byte(nil), s.snapshot(time.Now())...)
	binary.LittleEndian.PutUint32(bad[gridAt():], 15) // a 15s grid
	bad = rechecksum(bad)

	_, _, err := decodeSnapshot(bad)
	if err == nil {
		t.Fatal("a snapshot from a 15s grid was accepted by a 10s server")
	}
	if !strings.Contains(err.Error(), "grid") {
		t.Errorf("error = %q; it should say the grid was the problem", err)
	}
}

// And the grid a snapshot records has to be the one it was written on, or
// the check above is comparing against a lie.
func TestASnapshotRecordsItsOwnGrid(t *testing.T) {
	s := newStore()
	recordNow(s, "svc.metric", 1)
	blob := s.snapshot(time.Now())

	got := binary.LittleEndian.Uint32(blob[gridAt():])
	if want := uint32(bucketWidth / time.Second); got != want {
		t.Errorf("snapshot records a %ds grid, want %ds", got, want)
	}

	// And it round-trips, which the rest of the suite would catch but is
	// worth stating next to the two negative cases.
	if _, _, err := decodeSnapshot(blob); err != nil {
		t.Errorf("a snapshot this server wrote did not decode: %v", err)
	}
}

// A file can disagree with its own header: a key corrupted into a valid
// checksum, or a snapshot assembled by something that is not this code. A
// key off the grid is the one kind of damage that survives restore and
// surfaces later as a chart with points at intervals the server says are
// impossible, so it is refused at decode.
func TestABucketKeyOffTheGridIsRefused(t *testing.T) {
	s := newStore()
	now := time.Now()
	recordNow(s, "svc.metric", 1)
	good := s.snapshot(now)

	// Find the key and nudge it off the grid. It is the first 8 bytes of
	// the single metric's single bucket, after the header, the name and
	// the bucket count.
	bucketKeyAt := keyAt() + shardKeySize + 4 + 2 + len("svc.metric") + 4
	key := int64(binary.LittleEndian.Uint64(good[bucketKeyAt:]))
	if key%int64(bucketWidth/time.Second) != 0 {
		t.Fatalf("setup: located %d, which is not a bucket key", key)
	}

	bad := append([]byte(nil), good...)
	binary.LittleEndian.PutUint64(bad[bucketKeyAt:], uint64(key+1))
	bad = rechecksum(bad)

	_, _, err := decodeSnapshot(bad)
	if err == nil {
		t.Fatal("a bucket key off the grid was accepted")
	}
	if !strings.Contains(err.Error(), "grid") {
		t.Errorf("error = %q; it should say the key is off the grid", err)
	}
}

// The whole point, end to end: a snapshot the server cannot trust leaves it
// starting empty and saying so, rather than serving a store whose buckets
// sit on two grids. §33's machinery handles it unchanged, because the grid
// mismatch is reported as a decode failure like any other.
func TestAGridMismatchStartsEmptyAndSaysSo(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snap.bin")

	s := newStore()
	recordNow(s, "svc.metric", 1)
	bad := append([]byte(nil), s.snapshot(time.Now())...)
	binary.LittleEndian.PutUint32(bad[gridAt():], 15)
	bad = rechecksum(bad)

	for _, p := range []string{path, path + ".prev"} {
		if err := os.WriteFile(p, bad, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	restored := newStore()
	res := newSnapshotter(restored, path).restore(time.Now())
	if res.from != "" {
		t.Errorf("restored from %q; a grid mismatch must not be loaded", res.from)
	}
	if len(res.problems) != 2 {
		t.Errorf("problems = %v, want one per unusable file", res.problems)
	}
	for _, p := range res.problems {
		if !strings.Contains(p, "grid") {
			t.Errorf("problem %q does not mention the grid", p)
		}
	}
}

func TestDecodeSnapshotRejectsNonFiniteFloats(t *testing.T) {
	if !isFinite(0) || !isFinite(-1.5) || !isFinite(math.MaxFloat64) {
		t.Error("isFinite rejected a finite float")
	}
	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if isFinite(bad) {
			t.Errorf("isFinite(%v) = true, want false", bad)
		}
	}

	s := newStore()
	recordNow(s, "svc.metric", 42)
	good := s.snapshot(time.Now())

	// Layout after header, metric name, and bucket count:
	// key (8) | count (8) | sum (8) | min (8) | max (8)
	bucketKeyAt := keyAt() + shardKeySize + 4 + 2 + len("svc.metric") + 4
	fields := []struct {
		name   string
		offset int
	}{
		{"sum", bucketKeyAt + 16},
		{"min", bucketKeyAt + 24},
		{"max", bucketKeyAt + 32},
	}
	badVals := []struct {
		name string
		val  float64
	}{
		{"NaN", math.NaN()},
		{"+Inf", math.Inf(1)},
		{"-Inf", math.Inf(-1)},
	}

	for _, f := range fields {
		for _, bv := range badVals {
			t.Run(f.name+"_"+bv.name, func(t *testing.T) {
				bad := append([]byte(nil), good...)
				binary.LittleEndian.PutUint64(bad[f.offset:], math.Float64bits(bv.val))
				bad = rechecksum(bad)

				_, _, err := decodeSnapshot(bad)
				if err == nil {
					t.Fatalf("snapshot with %s=%v was accepted", f.name, bv.val)
				}
				if !strings.Contains(err.Error(), "non-finite float") {
					t.Errorf("error = %q, want 'non-finite float'", err)
				}
			})
		}
	}
}

// --- the shard key (§24) ---

// keyAt is where the shard key sits in a v3 header: after the bucket grid.
func keyAt() int { return gridAt() + 4 }

// otherShardKey is any fixed key that is not testShardKey.
var otherShardKey = shardKey{k0: 0x1111111111111111, k1: 0x2222222222222222}

func TestSnapshotCarriesTheShardKey(t *testing.T) {
	s := newStore()
	s.key = testShardKey
	recordNow(s, "svc.metric", 1)
	blob := s.snapshot(time.Now())

	// The bytes themselves, not just a round trip: reading and writing in
	// the same wrong order would cancel out.
	for i := 0; i < shardKeySize; i++ {
		if got := blob[keyAt()+i]; got != byte(i) {
			t.Fatalf("key byte %d in the file = %#x, want %#x", i, got, i)
		}
	}

	_, hdr, err := decodeSnapshot(blob)
	if err != nil {
		t.Fatal(err)
	}
	if hdr.key != testShardKey {
		t.Error("the decoded key is not the one that was written")
	}
}

func TestAnAllZeroShardKeyIsRefused(t *testing.T) {
	s := newStore()
	recordNow(s, "svc.metric", 1)
	bad := s.snapshot(time.Now())
	clear(bad[keyAt() : keyAt()+shardKeySize])

	_, _, err := decodeSnapshot(rechecksum(bad))
	if err == nil || !strings.Contains(err.Error(), "shard key") {
		t.Errorf("error = %v, want a complaint about the shard key", err)
	}
}

// The checksum has to cover the key. A damaged one would still look like a
// key, and would move every name.
func TestADamagedShardKeyIsRefusedAndNotAdopted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")
	now := time.Now()

	s := newStore()
	recordNow(s, "svc.metric", 1)
	bad := s.snapshot(now)
	bad[keyAt()] ^= 0x01
	if err := os.WriteFile(path, bad, 0o600); err != nil {
		t.Fatal(err)
	}

	restored := newStore()
	before := restored.key
	res := newSnapshotter(restored, path).restore(now)
	if res.from != "" || len(res.problems) != 1 {
		t.Errorf("from = %q, problems = %v; want the file refused", res.from, res.problems)
	}
	if restored.key != before {
		t.Error("the store's key changed although no file was loaded")
	}
}

// The two generations can hold different keys, such as after a start that
// found nothing usable. The key has to come from the file that was loaded.
func TestFallbackAdoptsThePreviousGenerationsKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")
	now := time.Now()

	older := snapshotOf(t, "older.metric")
	newer := snapshotOf(t, "newer.metric")
	if older.key == newer.key {
		t.Fatal("setup: the two generations share a key")
	}
	if err := os.WriteFile(path+".prev", older.snapshot(now), 0o600); err != nil {
		t.Fatal(err)
	}

	// With both intact, the current file's key is used.
	if err := os.WriteFile(path, newer.snapshot(now), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := mustRestore(t, path, now); got.key != newer.key {
		t.Error("the current file was loaded without its key")
	}

	// A resealed file with its last metric cut short gets past the checksum
	// and has a readable key, but must still not be the one that is used.
	body := newer.snapshot(now)
	body = body[:len(body)-5]
	cut := binary.LittleEndian.AppendUint32(body, crc32.Checksum(body, crcTable))
	if err := os.WriteFile(path, cut, 0o600); err != nil {
		t.Fatal(err)
	}

	restored := newStore()
	res := newSnapshotter(restored, path).restore(now)
	if res.from != path+".prev" {
		t.Fatalf("restored from %q, want the previous generation", res.from)
	}
	if restored.key != older.key {
		t.Error("the previous generation was loaded without its own key")
	}
	if _, ok := mergeAll(restored, "older.metric"); !ok {
		t.Error("the restored metric cannot be found under the adopted key")
	}
}

// Changing the key under existing metrics would hide them, so it is refused
// and the store is left exactly as it was.
func TestTheShardKeyCannotChangeOnceMetricsExist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")
	now := time.Now()
	if err := newSnapshotter(snapshotOf(t, "saved.metric"), path).write(now); err != nil {
		t.Fatal(err)
	}

	s := snapshotOf(t, "existing.metric")
	before := s.key
	res := newSnapshotter(s, path).restore(now)
	if res.from != "" || len(res.problems) != 1 {
		t.Errorf("from = %q, problems = %v; want the restore refused", res.from, res.problems)
	}
	if s.key != before {
		t.Error("the key changed under a store that already held metrics")
	}
	if _, ok := mergeAll(s, "existing.metric"); !ok {
		t.Error("the existing metric can no longer be found")
	}
}

// --- v2 files, which have no key ---

// v2Written is when testdata/snapshot-v2.bin was written.
var v2Written = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// readV2 returns a real v2 file, written by the code on main at f10046c (the
// last version to write v2) rather than by this encoder. A fixture built
// here would share any mistake the decoder makes about the old layout.
func readV2(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "snapshot-v2.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if string(b[:len(snapMagicV2)]) != snapMagicV2 {
		t.Fatal("setup: the fixture is not a v2 snapshot")
	}
	return b
}

// Upgrading keeps the window: the old file is read, the store keeps its own
// new key, and the next write saves that key as v4.
func TestAV2SnapshotIsRestoredThenSavedAsV4(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")
	if err := os.WriteFile(path, readV2(t), 0o600); err != nil {
		t.Fatal(err)
	}

	s := newStore()
	key := s.key
	sn := newSnapshotter(s, path)
	res := sn.restore(v2Written)
	if res.from != path || len(res.problems) != 0 {
		t.Fatalf("from = %q, problems = %v; want the v2 file loaded", res.from, res.problems)
	}
	if s.key != key || s.key == (shardKey{}) {
		t.Error("restoring a v2 file changed the store's key")
	}

	// The same events the fixture was made from.
	want := newStore()
	for _, ev := range []Event{
		{Name: "svc.latency_ms", Value: 12.5}, {Name: "svc.latency_ms", Value: 40},
		{Name: "svc.latency_ms", Value: 900},
		{Name: "svc.delta", Value: -3}, {Name: "svc.delta", Value: 0}, {Name: "svc.delta", Value: 7},
		{Name: "svc.errors", Value: 1},
	} {
		ev.TS = v2Written.UnixMilli()
		if err := want.record(v2Written, ev); err != nil {
			t.Fatal(err)
		}
	}
	sameStore(t, "after the v2 restore", s, want)

	if err := sn.write(v2Written); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data[:len(snapMagic)]) != snapMagic {
		t.Error("the file was not rewritten as v4")
	}
	again := mustRestore(t, path, v2Written)
	if again.key != key {
		t.Error("the key was not saved by the first v4 write")
	}
	sameStore(t, "after the v4 restore", again, want)
}

// --- v3 files, which do not record the order of values ---

// v3Written is when testdata/snapshot-v3.bin was written.
var v3Written = time.Date(2026, 1, 2, 3, 4, 25, 0, time.UTC)

// readV3 returns a real v3 file, written by the code on main at d659033 (the
// last version to write v3), for the reason readV2 gives.
func readV3(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "snapshot-v3.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if string(b[:len(snapMagicV3)]) != snapMagicV3 {
		t.Fatal("setup: the fixture is not a v3 snapshot")
	}
	return b
}

// v3Events are the events the fixture was made from. svc.requests is a
// counter that climbs by 18 over three buckets.
func v3Events(t *testing.T) *Store {
	t.Helper()
	s := newStore()
	for _, e := range []struct {
		name  string
		value float64
		ago   int64 // seconds
	}{
		{"svc.latency_ms", 12.5, 0}, {"svc.latency_ms", 40, 0}, {"svc.latency_ms", 900, 0},
		{"svc.delta", -3, 0}, {"svc.delta", 0, 0}, {"svc.delta", 7, 0},
		{"svc.requests", 100, 20}, {"svc.requests", 105, 18},
		{"svc.requests", 111, 10}, {"svc.requests", 118, 2},
	} {
		ev := Event{Name: e.name, Value: e.value, TS: v3Written.UnixMilli() - e.ago*1000}
		if err := s.record(v3Written, ev); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func increaseOf(t *testing.T, s *Store, name string, now time.Time) float64 {
	t.Helper()
	r := Rule{Metric: name, Stat: StatIncrease}
	agg, ok, _ := s.ruleWindow(r, now)
	if !ok {
		t.Fatalf("%s has no data", name)
	}
	return r.statValue(agg)
}

func pathsKnown(s *Store) (known, unknown int) {
	for _, series := range storeDump(s) {
		for _, a := range series {
			if a.path.known() {
				known++
			} else {
				unknown++
			}
		}
	}
	return known, unknown
}

// Upgrading keeps the window and the key. The old buckets never said what
// order their values came in, and that has to stay true however many times
// they are saved, or a guess would be read back as a fact.
func TestAV3SnapshotIsRestoredThenSavedAsV4(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")
	data := readV3(t)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	_, hdr, err := decodeSnapshot(data)
	if err != nil {
		t.Fatal(err)
	}

	want := v3Events(t)
	s := newStore()
	sn := newSnapshotter(s, path)
	if res := sn.restore(v3Written); res.from != path || len(res.problems) != 0 {
		t.Fatalf("from = %q, problems = %v; want the v3 file loaded", res.from, res.problems)
	}
	check := func(when string, s *Store) {
		t.Helper()
		sameStore(t, when, s, want)
		if s.key != hdr.key || s.key == (shardKey{}) {
			t.Errorf("%s: the file's shard key was not kept", when)
		}
		if known, unknown := pathsKnown(s); known != 0 || unknown == 0 {
			t.Errorf("%s: %d buckets claim an order the file never recorded", when, known)
		}
		if got := increaseOf(t, s, "svc.requests", v3Written); got != 18 {
			t.Errorf("%s: increase = %v, want 18", when, got)
		}
	}
	check("after the v3 restore", s)

	if err := sn.write(v3Written); err != nil {
		t.Fatal(err)
	}
	if data, err = os.ReadFile(path); err != nil {
		t.Fatal(err)
	}
	if string(data[:len(snapMagic)]) != snapMagic || snapMagic == snapMagicV3 {
		t.Error("the file was not rewritten as v4")
	}
	check("after the v4 restore", mustRestore(t, path, v3Written))
}

// Counting carries on across the upgrade, in the bucket that was open when
// the file was written and in the ones after it.
func TestCountersCarryOnAfterAV3Restore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")
	if err := os.WriteFile(path, readV3(t), 0o600); err != nil {
		t.Fatal(err)
	}
	s := mustRestore(t, path, v3Written)
	send := func(after time.Duration, v float64) time.Time {
		now := v3Written.Add(after)
		if err := s.record(now, Event{Name: "svc.requests", Value: v, TS: now.UnixMilli()}); err != nil {
			t.Fatal(err)
		}
		return now
	}

	if got := increaseOf(t, s, "svc.requests", send(time.Second, 120)); got != 20 {
		t.Errorf("same bucket: increase = %v, want 20", got)
	}
	if got := increaseOf(t, s, "svc.requests", send(6*time.Second, 125)); got != 25 {
		t.Errorf("next bucket: increase = %v, want 25", got)
	}
	if got := increaseOf(t, s, "svc.requests", send(7*time.Second, 1)); got != 26 {
		t.Errorf("a reset after the upgrade: increase = %v, want 26", got)
	}

	// Once the old buckets age out, nothing is left to guess about.
	later := send(82*time.Second, 9)
	s.sweep(later)
	series := storeDump(s)["svc.requests"]
	for key, a := range series {
		if !a.path.known() {
			t.Errorf("bucket %d is still of unknown order after 82s", key)
		}
	}
}

// What a restart is for: the same answer before and after it.
func TestTheOrderOfValuesSurvivesARestart(t *testing.T) {
	now := time.Now()
	s := newStore()
	for i, v := range []float64{5000, 5010, 0, 7} {
		ev := Event{Name: "c", Value: v, TS: now.UnixMilli() + int64(i)}
		if err := s.record(now, ev); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "snap.bin")
	if err := newSnapshotter(s, path).write(now); err != nil {
		t.Fatal(err)
	}

	again := mustRestore(t, path, now)
	if got := increaseOf(t, again, "c", now); got != 17 {
		t.Errorf("increase = %v after a restart, want 17 as before it", got)
	}
	before, after := storeDump(s)["c"], storeDump(again)["c"]
	for key, a := range before {
		if b := after[key]; b == nil || b.path != a.path {
			t.Errorf("bucket %d came back as %+v, want path %+v", key, b, a.path)
		}
	}
}

// A path that could not have been recorded is refused, even with a valid
// checksum: it would otherwise reach an alert as a rise that never happened.
func TestAnImpossiblePathIsRefused(t *testing.T) {
	key := time.Now().Truncate(bucketWidth).Unix()
	ms := key * 1000
	good := path{first: 2, last: 8, firstTS: ms + 10, lastTS: ms + 9999, rise: 6}
	encode := func(p path) []byte {
		s := newStore()
		seedBucket(s, "c", key, &Agg{Count: 3, Sum: 12, Min: 2, Max: 8, path: p})
		return s.snapshot(time.Now())
	}
	if _, _, err := decodeSnapshot(encode(good)); err != nil {
		t.Fatalf("setup: a possible path was refused: %v", err)
	}
	// The first and last milliseconds belong to the bucket.
	edges := good
	edges.firstTS = ms
	if _, _, err := decodeSnapshot(encode(edges)); err != nil {
		t.Fatalf("a path filling its bucket was refused: %v", err)
	}
	if _, _, err := decodeSnapshot(encode(path{})); err != nil {
		t.Fatalf("an unknown order was refused: %v", err)
	}

	// One event has nowhere to climb from.
	one := newStore()
	seedBucket(one, "c", key, &Agg{Count: 1, Sum: 5, Min: 5, Max: 5,
		path: path{first: 5, last: 5, firstTS: ms, lastTS: ms, rise: 1e6}})
	if _, _, err := decodeSnapshot(one.snapshot(time.Now())); err == nil {
		t.Error("a single event that climbed: accepted")
	}

	nan, inf := math.NaN(), math.Inf(1)
	for why, change := range map[string]func(*path){
		"first is NaN":              func(p *path) { p.first = nan },
		"last is infinite":          func(p *path) { p.last = inf },
		"rise is NaN":               func(p *path) { p.rise = nan },
		"rise is infinite":          func(p *path) { p.rise = inf },
		"rise is negative":          func(p *path) { p.rise = -1 },
		"first below the minimum":   func(p *path) { p.first = 1 },
		"last above the maximum":    func(p *path) { p.last = 9 },
		"starts before the bucket":  func(p *path) { p.firstTS = ms - 1 },
		"ends after the bucket":     func(p *path) { p.lastTS = ms + 10000 },
		"ends before it starts":     func(p *path) { p.firstTS, p.lastTS = ms+20, ms+10 },
		"unknown, but with a rise":  func(p *path) { *p = path{rise: 1} },
		"unknown, but with a start": func(p *path) { p.lastTS = 0 },
		"unknown, but with a value": func(p *path) { *p = path{last: 5} },
	} {
		p := good
		change(&p)
		if _, _, err := decodeSnapshot(encode(p)); err == nil {
			t.Errorf("%s: accepted", why)
		}
	}
}

// Reading v3 must not mean reading it less carefully, as for v2.
func TestADamagedV3SnapshotIsRefused(t *testing.T) {
	good := readV3(t)
	for i := range good {
		bad := append([]byte(nil), good...)
		bad[i] ^= 0x01
		if _, _, err := decodeSnapshot(bad); err == nil {
			t.Fatalf("a v3 snapshot with byte %d flipped was accepted", i)
		}
	}
	for n := 0; n < len(good)-4; n++ {
		bad := append([]byte(nil), good[:n]...)
		bad = binary.LittleEndian.AppendUint32(bad, crc32.Checksum(bad, crcTable))
		if _, _, err := decodeSnapshot(bad); err == nil {
			t.Fatalf("a v3 snapshot cut to %d bytes and re-checksummed was accepted", n)
		}
	}

	zeroKey := append([]byte(nil), good...)
	copy(zeroKey[keyAt():], make([]byte, shardKeySize))
	if _, _, err := decodeSnapshot(rechecksum(zeroKey)); err == nil {
		t.Error("a v3 snapshot with an all-zero key was accepted")
	}
}

// sameStore checks that two stores hold exactly the same metrics.
func sameStore(t *testing.T, when string, got, want *Store) {
	t.Helper()
	g, w := storeDump(got), storeDump(want)
	if len(g) != len(w) {
		t.Errorf("%s: %d metrics, want %d", when, len(g), len(w))
	}
	for name, series := range w {
		if len(g[name]) != len(series) {
			t.Errorf("%s: %s has %d buckets, want %d", when, name, len(g[name]), len(series))
			continue
		}
		for key, a := range series {
			b, ok := g[name][key]
			if !ok {
				t.Errorf("%s: %s bucket %d was lost", when, name, key)
				continue
			}
			sameAgg(t, fmt.Sprintf("%s: %s bucket %d", when, name, key), b, a)
		}
	}
}

// Reading the old layout must not mean reading it less carefully.
func TestADamagedV2SnapshotIsRefused(t *testing.T) {
	good := readV2(t)
	if _, hdr, err := decodeSnapshot(good); err != nil || hdr.key != (shardKey{}) {
		t.Fatalf("the v2 fixture: err = %v, has a key = %v", err, hdr.key != (shardKey{}))
	}

	for i := range good {
		bad := append([]byte(nil), good...)
		bad[i] ^= 0x01
		if _, _, err := decodeSnapshot(bad); err == nil {
			t.Fatalf("a v2 snapshot with byte %d flipped was accepted", i)
		}
	}
	for n := 0; n < len(good)-4; n++ {
		bad := append([]byte(nil), good[:n]...)
		bad = binary.LittleEndian.AppendUint32(bad, crc32.Checksum(bad, crcTable))
		if _, _, err := decodeSnapshot(bad); err == nil {
			t.Fatalf("a v2 snapshot cut to %d bytes and re-checksummed was accepted", n)
		}
	}
}

// Only v2, v3 and v4 are read. \x01 has no grid, and a later version may use the
// key with a different hash.
func TestOtherSnapshotVersionsAreRefused(t *testing.T) {
	s := newStore()
	recordNow(s, "svc.metric", 1)
	good := s.snapshot(time.Now())

	for _, version := range []byte{0, 1, 5} {
		bad := append([]byte(nil), good...)
		bad[len(snapMagic)-1] = version
		_, _, err := decodeSnapshot(rechecksum(bad))
		if err == nil || !strings.Contains(err.Error(), "different version") {
			t.Errorf("version %d: error = %v, want a version complaint", version, err)
		}
	}
}

// A snapshot holds the shard key, so only its owner may read it. Both files
// start out readable by everyone, as if left by a copy or a restored backup:
// two writes have to replace both, not inherit their permissions.
func TestSnapshotFilesAreOnlyReadableByTheirOwner(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no permission bits; the directory's ACL applies")
	}

	path := filepath.Join(t.TempDir(), "snap.bin")
	for _, p := range []string{path, path + ".prev"} {
		if err := os.WriteFile(p, []byte("old"), 0o644); err != nil {
			t.Fatal(err)
		}
		// WriteFile's mode is reduced by the umask; this is not.
		if err := os.Chmod(p, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	check := func(p string) {
		t.Helper()
		info, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Errorf("%s has mode %o, want 600", filepath.Base(p), got)
		}
	}

	sn := newSnapshotter(snapshotOf(t, "svc.metric"), path)
	if err := sn.write(time.Now()); err != nil {
		t.Fatal(err)
	}
	check(path)

	if err := sn.write(time.Now()); err != nil {
		t.Fatal(err)
	}
	check(path)
	check(path + ".prev")
}

// --- a full store across restarts (§24, §27) ---

// Every shard is exactly at its cap, so one name moving to another shard
// means a dropped metric. That is what a key lost across a restart does, and
// a store with room to spare cannot show it.
//
// Two restarts through run(), because the first only proves the key can be
// read: the second fails unless the first process saved it again.
func TestAFullStoreSurvivesRestartsWithNothingDropped(t *testing.T) {
	const perShard = 10
	const total = perShard * shardCount
	t.Setenv("METRICFLOW_MAX_METRICS", fmt.Sprint(total))
	path := filepath.Join(t.TempDir(), "snap.bin")

	// Fixed keys, so the store is exactly full and the control below always
	// drops the same names. The file is written directly because over HTTP
	// the server's own metrics would take some of the slots.
	src := newStore()
	src.key = testShardKey
	src.maxPerShard = perShard
	now := time.Now()
	want := map[string]float64{}
	for shard := 0; shard < shardCount; shard++ {
		names := namesForShard(t, src, shard, perShard+1)
		for _, name := range names[:perShard] {
			v := float64(len(want) + 1)
			if err := src.record(now, Event{Name: name, Value: v, TS: now.UnixMilli()}); err != nil {
				t.Fatal(err)
			}
			want[name] = v
		}
		err := src.record(now, Event{Name: names[perShard], Value: 1, TS: now.UnixMilli()})
		if !errors.Is(err, errCardinality) {
			t.Fatalf("setup: shard %d is not full (err = %v)", shard, err)
		}
	}
	if err := newSnapshotter(src, path).write(now); err != nil {
		t.Fatal(err)
	}

	// The control: the same metrics under a different key do not all fit.
	// Without this, the checks below could pass on a store that had room.
	metrics, _, err := decodeSnapshot(src.snapshot(now))
	if err != nil {
		t.Fatal(err)
	}
	other := newStore()
	other.key = otherShardKey
	other.maxPerShard = perShard
	if res := other.load(metrics, now); res.overCap == 0 || res.loaded+res.overCap != total {
		t.Fatalf("control: load = %+v of %d under a different key, want some over the cap",
			res, total)
	}

	for restart := 1; restart <= 2; restart++ {
		addr, stop := runUntil(t, path)

		got := fetchStats(t, addr, "?prefix=card.").Metrics
		if len(got) != total {
			t.Errorf("restart %d: %d metrics, want all %d", restart, len(got), total)
		}
		for name, v := range want {
			m, ok := got[name]
			if !ok {
				t.Errorf("restart %d: %s was dropped", restart, name)
				continue
			}
			if m.Count != 1 || m.Min != v || m.Max != v || m.Avg != v {
				t.Errorf("restart %d: %s = %+v, want one observation of %v", restart, name, m, v)
			}
		}

		// The server's own metrics are let in past the cap. Wait for them,
		// so the next snapshot is taken with some shards over their cap.
		deadline := time.Now().Add(10 * time.Second)
		for len(fetchStats(t, addr, "?prefix="+selfPrefix).Metrics) == 0 {
			if time.Now().After(deadline) {
				t.Fatal("no self-metrics were recorded")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}

		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		saved, hdr, err := decodeSnapshot(data)
		if err != nil {
			t.Fatal(err)
		}
		if hdr.key != testShardKey {
			t.Errorf("restart %d: the saved shard key changed", restart)
		}
		if len(saved) != total {
			t.Errorf("restart %d: the file holds %d metrics, want %d", restart, len(saved), total)
		}
	}
}

// The log has to say why a metric was not restored. Everything used to be
// called stale, which is harmless, so one refused by the cap went unnoticed.
func TestTheRestoreLogSaysWhyMetricsWereDropped(t *testing.T) {
	for _, tc := range []struct {
		name   string
		live   int // metrics on one shard, under a cap of 2
		future int // metrics dated after now
		want   string
		warned bool
	}{
		{"all fit", 2, 0, "restored 2 metrics (2 buckets) from %s; dropped: 1 stale, 0 over cap, 0 reserved", false},
		{"some over the cap", 5, 0, "restored 2 metrics (2 buckets) from %s; dropped: 1 stale, 3 over cap, 0 reserved", true},
		{"some from the future", 2, 3, "restored 2 metrics (2 buckets) from %s; dropped: 1 stale, 0 over cap, 0 reserved", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("METRICFLOW_MAX_METRICS", fmt.Sprint(2*shardCount))
			path := filepath.Join(t.TempDir(), "snap.bin")

			// Written as of two windows ago so that the old metric is still
			// in the file. The live ones are stamped now, which is inside
			// any later cutoff.
			src := newStore()
			now := time.Now()
			then := now.Add(-2 * window)
			seedBucket(src, "old.metric", then.Truncate(bucketWidth).Unix(),
				&Agg{Count: 1, Sum: 1, Min: 1, Max: 1})
			for _, name := range namesForShard(t, src, 0, tc.live) {
				if err := src.record(now, Event{Name: name, Value: 1, TS: now.UnixMilli()}); err != nil {
					t.Fatal(err)
				}
			}
			for i := range tc.future {
				seedBucket(src, fmt.Sprintf("future.%d", i), now.Add(time.Hour).Truncate(bucketWidth).Unix(),
					&Agg{Count: 1, Sum: 1, Min: 1, Max: 1})
			}
			if err := os.WriteFile(path, src.snapshot(then), 0o600); err != nil {
				t.Fatal(err)
			}

			// Read only after the server has stopped, because it logs from
			// other goroutines.
			var buf bytes.Buffer
			old := log.Writer()
			log.SetOutput(&buf)
			defer log.SetOutput(old)
			_, stop := runUntil(t, path)
			if err := stop(); err != nil {
				t.Fatal(err)
			}
			log.SetOutput(old)

			got := buf.String()
			if want := fmt.Sprintf(tc.want, path); !strings.Contains(got, want) {
				t.Errorf("log does not contain %q:\n%s", want, got)
			}
			warning := fmt.Sprintf("WARNING: %d metrics did not fit under the cap of 2 per shard", tc.live-2)
			if strings.Contains(got, "did not fit") != tc.warned ||
				tc.warned && !strings.Contains(got, warning) {
				t.Errorf("over-cap warning wanted = %v; log:\n%s", tc.warned, got)
			}
			warning = fmt.Sprintf("WARNING: %d metrics held data dated after now", tc.future)
			if strings.Contains(got, "dated after now") != (tc.future > 0) ||
				tc.future > 0 && !strings.Contains(got, warning) {
				t.Errorf("want a warning for %d future metrics; log:\n%s", tc.future, got)
			}

			// The server stopped cleanly, and must not say otherwise.
			if strings.Contains(got, "snapshot at shutdown failed") {
				t.Errorf("a successful shutdown snapshot was logged as failed:\n%s", got)
			}

			// No log line may contain the key, in hex or as numbers.
			key := src.key.bytes()
			for _, secret := range []string{
				fmt.Sprintf("%x", key[:]),
				fmt.Sprint(src.key.k0), fmt.Sprint(src.key.k1),
				fmt.Sprintf("%x", src.key.k0), fmt.Sprintf("%x", src.key.k1),
			} {
				if strings.Contains(got, secret) {
					t.Error("the shard key was written to the log")
				}
			}
		})
	}
}

// Write and restore have to agree about size. A snapshot restore would refuse
// used to be written anyway, with a fresh age and no failures, over the last
// one that could be read (§49).
func TestASnapshotTooLargeToRestoreIsNotWritten(t *testing.T) {
	now := time.Now()
	s := newStore()
	add := func(name string) {
		if err := s.record(now, Event{Name: name, Value: 1, TS: now.UnixMilli()}); err != nil {
			t.Fatal(err)
		}
	}
	add("a")

	sn := newSnapshotter(s, filepath.Join(t.TempDir(), "snap.bin"))
	if sn.maxBytes != maxSnapshotBytes {
		t.Fatalf("write allows %d bytes, restore %d", sn.maxBytes, maxSnapshotBytes)
	}

	// Exactly at the limit is allowed, as it is on the way back in.
	sn.maxBytes = len(s.snapshot(now))
	for i := 0; i < 2; i++ {
		if err := sn.write(now); err != nil {
			t.Fatalf("a snapshot of exactly the limit: %v", err)
		}
	}

	add("b")
	later := now.Add(time.Second)
	if err := sn.write(later); !errors.Is(err, errSnapshotTooLarge) {
		t.Fatalf("err = %v, want errSnapshotTooLarge", err)
	}
	if age, _, failures, _ := sn.stats(later); failures != 1 || age != time.Second {
		t.Errorf("failures %d, age %s; want 1 and 1s, so an alert can see it", failures, age)
	}

	// Both generations are untouched, and nothing was left beside them.
	entries, err := os.ReadDir(filepath.Dir(sn.path))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Errorf("the directory holds %v, want the two generations", entries)
	}
	for _, p := range []string{sn.path, sn.prev()} {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if got, _, err := decodeSnapshot(data); err != nil || len(got) != 1 {
			t.Errorf("%s: %d metrics, %v; want the one it held", p, len(got), err)
		}
	}
}

// `docker stop` kills after ten seconds, and one slow upload can hold the
// drain for longer. What was accepted before the signal has to reach the disk
// without waiting for that (§49).
func TestShutdownSavesBeforeTheDrainFinishes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.bin")
	addr, stop := runUntil(t, path)
	postEvent(t, addr, "early", 1)

	// An upload that never finishes on its own. The accepted event in it
	// proves the handler is running rather than still queued.
	slow, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	event := fmt.Sprintf(`{"name":"slow","value":1,"ts":%d}`+"\n", time.Now().UnixMilli())
	fmt.Fprintf(slow, "POST /ingest/batch HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n%s",
		len(event)+1, event)
	deadline := time.Now().Add(10 * time.Second)
	for fetchStats(t, addr, "?name=slow").Matched == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the slow upload was never read")
		}
		time.Sleep(5 * time.Millisecond)
	}

	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()

	saved := func() bool {
		data, err := os.ReadFile(path)
		if err != nil {
			return false // between the two renames
		}
		metrics, _, err := decodeSnapshot(data)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range metrics {
			if m.name == "early" {
				return true
			}
		}
		return false
	}
	// Well inside the periodic interval, so only shutdown can have written it.
	for deadline = time.Now().Add(5 * time.Second); !saved(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the event was not on disk while the drain was still waiting")
		}
	}
	select {
	case err := <-stopped:
		t.Fatalf("run returned (%v) with the upload open; this proved nothing about the drain", err)
	default:
	}

	// Let the upload finish: the drain ends cleanly, and the final snapshot
	// still runs after it.
	fmt.Fprint(slow, "\n")
	if err := <-stopped; err != nil {
		t.Errorf("shutdown: %v", err)
	}
	if !saved() {
		t.Error("the final snapshot lost what the first one had")
	}
}

// A snapshot written while the clock was fast holds buckets from the future.
// Ingest refuses such data because it stays visible until the clock catches
// up (§16), and restore has to refuse it for the same reason (§50).
func TestLoadDropsBucketsFromTheFuture(t *testing.T) {
	now := time.Now()
	agg := func(n int) *Agg { return &Agg{Count: n, Sum: float64(n), Min: 1, Max: 1} }
	grid := func(d time.Duration) int64 { return now.Add(d).Truncate(bucketWidth).Unix() }

	metrics := []snapshotMetric{
		{"all.future", map[int64]*Agg{grid(24 * time.Hour): agg(1)}},
		{"mixed", map[int64]*Agg{grid(0): agg(2), grid(time.Hour): agg(4)}},
		// The far edge of what ingest accepts, which must survive.
		{"skewed", map[int64]*Agg{grid(bucketWidth): agg(8)}},
		{"just.past", map[int64]*Agg{grid(2 * bucketWidth): agg(16)}},
		{"stale", map[int64]*Agg{grid(-2 * window): agg(32)}},
	}

	s := newStore()
	res := s.load(metrics, now)
	if want := (loadResult{loaded: 2, buckets: 2, future: 3, stale: 1}); res != want {
		t.Errorf("load = %+v, want %+v", res, want)
	}
	for name, want := range map[string]int{
		"all.future": 0, "mixed": 2, "skewed": 8, "just.past": 0, "stale": 0,
	} {
		if got, _ := mergeAll(s, name); got.Count != want {
			t.Errorf("%s: %d events restored, want %d", name, got.Count, want)
		}
	}
}

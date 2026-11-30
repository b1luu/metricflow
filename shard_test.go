package main

import (
	"fmt"
	"testing"
	"unsafe"
)

// The one property the whole scheme rests on: a metric always resolves to the
// same shard. If it didn't, a metric's buckets would scatter across shards and
// no single lock would cover them.
func TestShardIndexIsDeterministic(t *testing.T) {
	names := []string{"cpu.load", "http.latency_ms", "", "a", "metric.with.dots.and-dashes"}
	for _, n := range names {
		first := shardIndex(n)
		for i := 0; i < 100; i++ {
			if got := shardIndex(n); got != first {
				t.Fatalf("shardIndex(%q) returned %d then %d", n, first, got)
			}
		}
	}
}

func TestShardIndexIsInRange(t *testing.T) {
	for i := 0; i < 5000; i++ {
		n := fmt.Sprintf("metric.%d", i)
		if got := shardIndex(n); got < 0 || got >= shardCount {
			t.Fatalf("shardIndex(%q) = %d, outside [0,%d)", n, got, shardCount)
		}
	}
}

// shardCount must stay a power of two: the index uses a mask, which is only
// equivalent to a modulo when it is.
func TestShardCountIsAPowerOfTwo(t *testing.T) {
	if shardCount <= 0 || shardCount&(shardCount-1) != 0 {
		t.Fatalf("shardCount = %d, must be a positive power of two", shardCount)
	}
}

// Names that differ only in their last character are the realistic case -
// metric.0, metric.1, ... - and are exactly where a weak hash would pile
// everything into one shard and rebuild the bottleneck being removed.
func TestShardIndexSpreadsSimilarNames(t *testing.T) {
	const names = 2000

	counts := make([]int, shardCount)
	for i := 0; i < names; i++ {
		counts[shardIndex(fmt.Sprintf("metric.%d", i))]++
	}

	ideal := names / shardCount
	for i, c := range counts {
		if c == 0 {
			t.Errorf("shard %d got nothing; the hash is not spreading", i)
		}
		// Generous: this checks for pathology, not statistical perfection.
		if c > ideal*2 {
			t.Errorf("shard %d holds %d of %d names (ideal ~%d) - too lumpy",
				i, c, names, ideal)
		}
	}
}

// Realistic metric names share long prefixes, which is the other way a hash
// can collapse. hash/maphash mixes every byte, so the suffix still matters.
func TestShardIndexSpreadsSharedPrefixes(t *testing.T) {
	names := []string{
		"service.api.request.latency_ms",
		"service.api.request.count",
		"service.api.request.errors",
		"service.api.response.latency_ms",
		"service.worker.queue.depth",
		"service.worker.queue.latency_ms",
		"service.db.query.latency_ms",
		"service.db.query.errors",
	}

	seen := map[int]bool{}
	for _, n := range names {
		seen[shardIndex(n)] = true
	}
	// Eight names should not all collide; even a few collisions are fine.
	if len(seen) < 4 {
		t.Errorf("%d names landed in only %d shards", len(names), len(seen))
	}
}

// Adversarial case: distinct names that differ only in bit 5 (ASCII case flips)
// share identical low-5-bit byte values. Under FNV-1a masked with & 31, bits
// 5-7 never influence the shard index, so all 1024 variants collapse onto one
// shard - enough to exhaust a shard's per-shard cardinality cap on its own.
func TestShardIndexSpreadsCaseFlippedNames(t *testing.T) {
	const base = "abcdefghij.load"
	const variants = 1 << 10 // 1024 distinct names differing only in ASCII case

	seen := make(map[int]int)
	buf := []byte(base)
	for mask := 0; mask < variants; mask++ {
		copy(buf, base)
		for bit := 0; bit < 10; bit++ {
			if mask&(1<<bit) != 0 {
				buf[bit] ^= 0x20 // flip bit 5: 'a'..'j' <-> 'A'..'J'
			}
		}
		seen[shardIndex(string(buf))]++
	}

	if len(seen) < shardCount/2 {
		t.Errorf("%d case-flipped names collapsed into %d of %d shards (distribution: %v)",
			variants, len(seen), shardCount, seen)
	}
}

// The ingest hot path passes metric names as []byte from the read buffer,
// while query and alert paths pass string. Both forms must resolve to the
// exact same shard for equal bytes, or writes and reads would look in
// different shards.
func TestShardIndexStringAndBytesAgree(t *testing.T) {
	names := []string{
		"",
		"a",
		"A",
		"cpu.load",
		"CPU.LOAD",
		"svc.checkout.latency_ms",
		"metric.with.dots.and-dashes_123",
		"utf8.métric.名前",
		// Longer than hash/maphash's internal 128-byte chunk size so multi-chunk
		// hashing is exercised across both String and Bytes paths.
		string(make([]byte, 200)),
	}
	for i := 0; i < 200; i++ {
		names = append(names, fmt.Sprintf("svc.pool.%03d.request_latency_ms", i))
	}

	for _, s := range names {
		b := []byte(s)
		gotStr := shardIndex(s)
		gotBytes := shardIndex(b)
		if gotStr != gotBytes {
			t.Fatalf("shardIndex(%q) = %d for string, %d for []byte", s, gotStr, gotBytes)
		}
	}
}

// The hash runs on the ingest hot path, where record() is allocation-free.
// Neither the string nor []byte path may allocate.
func TestShardIndexDoesNotAllocate(t *testing.T) {
	name := "http.latency_ms"
	if got := testing.AllocsPerRun(1000, func() { _ = shardIndex(name) }); got != 0 {
		t.Errorf("shardIndex(string) allocated %v times per call, want 0", got)
	}
	nameBytes := []byte(name)
	if got := testing.AllocsPerRun(1000, func() { _ = shardIndex(nameBytes) }); got != 0 {
		t.Errorf("shardIndex([]byte) allocated %v times per call, want 0", got)
	}
}

// Padding is invisible at runtime - nothing fails if it silently goes away,
// the throughput just drops back. So assert the layout directly: a shard
// owns exactly one cache line, and shards sit one per line in the array.
func TestShardOwnsOneCacheLine(t *testing.T) {
	if got := unsafe.Sizeof(shard{}); got != cacheLine {
		t.Errorf("sizeof(shard) = %d, want %d - padding is wrong, so shards share cache lines", got, cacheLine)
	}

	var s Store
	if len(s.shards) < 2 {
		t.Fatal("need at least two shards to check the stride")
	}
	stride := uintptr(unsafe.Pointer(&s.shards[1])) - uintptr(unsafe.Pointer(&s.shards[0]))
	if stride != cacheLine {
		t.Errorf("adjacent shards are %d bytes apart, want %d", stride, cacheLine)
	}
}

// The shard's real fields must actually fit in a line; if they ever don't,
// the padding expression goes negative and stops compiling. This documents
// the headroom that assumption is running on.
func TestShardStateFitsInACacheLine(t *testing.T) {
	if got := unsafe.Sizeof(shardState{}); got > cacheLine {
		t.Errorf("sizeof(shardState) = %d, exceeds a %d-byte cache line", got, cacheLine)
	}
}

var shardBenchSink int

func BenchmarkShardIndex(b *testing.B) {
	name := "svc.checkout.latency_ms"
	nameBytes := []byte(name)

	b.Run("string", func(b *testing.B) {
		b.ReportAllocs()
		var idx int
		for i := 0; i < b.N; i++ {
			idx = shardIndex(name)
		}
		shardBenchSink = idx
	})

	b.Run("bytes", func(b *testing.B) {
		b.ReportAllocs()
		var idx int
		for i := 0; i < b.N; i++ {
			idx = shardIndex(nameBytes)
		}
		shardBenchSink = idx
	})
}

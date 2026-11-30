package main

import (
	"fmt"
	"testing"
	"unsafe"
)

// testShardKey is the reference implementation's key: bytes 00 to 0f. Fixed,
// so a test that needs a particular spread gets the same one every run.
var testShardKey = shardKeyFromBytes([shardKeySize]byte{
	0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
})

// sipVectors are the SipHash-2-4 64-bit outputs from the reference
// implementation (vectors_sip64 in github.com/veorq/SipHash, vectors.h), read
// as little-endian words. Entry n is the hash of the n bytes 00, 01, ... n-1
// under testShardKey.
var sipVectors = [64]uint64{
	0x726fdb47dd0e0e31, 0x74f839c593dc67fd, 0x0d6c8009d9a94f5a, 0x85676696d7fb7e2d,
	0xcf2794e0277187b7, 0x18765564cd99a68d, 0xcbc9466e58fee3ce, 0xab0200f58b01d137,
	0x93f5f5799a932462, 0x9e0082df0ba9e4b0, 0x7a5dbbc594ddb9f3, 0xf4b32f46226bada7,
	0x751e8fbc860ee5fb, 0x14ea5627c0843d90, 0xf723ca908e7af2ee, 0xa129ca6149be45e5,
	0x3f2acc7f57c29bdb, 0x699ae9f52cbe4794, 0x4bc1b3f0968dd39c, 0xbb6dc91da77961bd,
	0xbed65cf21aa2ee98, 0xd0f2cbb02e3b67c7, 0x93536795e3a33e88, 0xa80c038ccd5ccec8,
	0xb8ad50c6f649af94, 0xbce192de8a85b8ea, 0x17d835b85bbb15f3, 0x2f2e6163076bcfad,
	0xde4daaaca71dc9a5, 0xa6a2506687956571, 0xad87a3535c49ef28, 0x32d892fad841c342,
	0x7127512f72f27cce, 0xa7f32346f95978e3, 0x12e0b01abb051238, 0x15e034d40fa197ae,
	0x314dffbe0815a3b4, 0x027990f029623981, 0xcadcd4e59ef40c4d, 0x9abfd8766a33735c,
	0x0e3ea96b5304a7d0, 0xad0c42d6fc585992, 0x187306c89bc215a9, 0xd4a60abcf3792b95,
	0xf935451de4f21df2, 0xa9538f0419755787, 0xdb9acddff56ca510, 0xd06c98cd5c0975eb,
	0xe612a3cb9ecba951, 0xc766e62cfcadaf96, 0xee64435a9752fe72, 0xa192d576b245165a,
	0x0a8787bf8ecb74b2, 0x81b3e73d20b49b6f, 0x7fa8220ba3b2ecea, 0x245731c13ca42499,
	0xb78dbfaf3a8d83bd, 0xea1ad565322a1a0b, 0x60e61c23a3795013, 0x6606d7e446282b93,
	0x6ca4ecb15c5f91e1, 0x9f626da15c9625f3, 0xe51b38608ef25f57, 0x958a324ceb064572,
}

// Spread tests pass for many functions that are not SipHash. These vectors
// only pass for the real one, and cover every tail length several times.
func TestSipHashReferenceVectors(t *testing.T) {
	in := make([]byte, len(sipVectors))
	for i := range in {
		in[i] = byte(i)
	}
	for n, want := range sipVectors {
		if got := sipHash(testShardKey, in[:n]); got != want {
			t.Errorf("%d bytes: got %016x, want %016x", n, got, want)
		}
		if got := sipHash(testShardKey, string(in[:n])); got != want {
			t.Errorf("%d bytes as a string: got %016x, want %016x", n, got, want)
		}
	}
}

// A key shared by every store would be the old unseeded hash again, with a
// different constant.
func TestEachStoreGetsItsOwnShardKey(t *testing.T) {
	a, b := newStore(), newStore()
	if a.key == (shardKey{}) || b.key == (shardKey{}) {
		t.Error("a new store has an all-zero key")
	}
	if a.key == b.key {
		t.Error("two new stores share a key")
	}
}

// The one property the whole scheme rests on: a metric always resolves to the
// same shard. If it didn't, a metric's buckets would scatter across shards and
// no single lock would cover them.
func TestShardIndexIsDeterministic(t *testing.T) {
	names := []string{"cpu.load", "http.latency_ms", "", "a", "metric.with.dots.and-dashes"}
	for _, n := range names {
		first := shardIndex(testShardKey, n)
		for i := 0; i < 100; i++ {
			if got := shardIndex(testShardKey, n); got != first {
				t.Fatalf("shardIndex(%q) returned %d then %d", n, first, got)
			}
		}
	}
}

func TestShardIndexIsInRange(t *testing.T) {
	for i := 0; i < 5000; i++ {
		n := fmt.Sprintf("metric.%d", i)
		if got := shardIndex(testShardKey, n); got < 0 || got >= shardCount {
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
		counts[shardIndex(testShardKey, fmt.Sprintf("metric.%d", i))]++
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
// can collapse. SipHash mixes every byte, so the suffix still matters.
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
		seen[shardIndex(testShardKey, n)] = true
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
		seen[shardIndex(testShardKey, string(buf))]++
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
		// Many eight-byte words, so the main loop runs repeatedly for both forms.
		string(make([]byte, 200)),
	}
	for i := 0; i < 200; i++ {
		names = append(names, fmt.Sprintf("svc.pool.%03d.request_latency_ms", i))
	}

	for _, s := range names {
		b := []byte(s)
		gotStr := shardIndex(testShardKey, s)
		gotBytes := shardIndex(testShardKey, b)
		if gotStr != gotBytes {
			t.Fatalf("shardIndex(%q) = %d for string, %d for []byte", s, gotStr, gotBytes)
		}
	}
}

// The hash runs on the ingest hot path, where record() is allocation-free.
// Neither the string nor []byte path may allocate.
func TestShardIndexDoesNotAllocate(t *testing.T) {
	name := "http.latency_ms"
	if got := testing.AllocsPerRun(1000, func() { _ = shardIndex(testShardKey, name) }); got != 0 {
		t.Errorf("shardIndex(string) allocated %v times per call, want 0", got)
	}
	nameBytes := []byte(name)
	if got := testing.AllocsPerRun(1000, func() { _ = shardIndex(testShardKey, nameBytes) }); got != 0 {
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
			idx = shardIndex(testShardKey, name)
		}
		shardBenchSink = idx
	})

	b.Run("bytes", func(b *testing.B) {
		b.ReportAllocs()
		var idx int
		for i := 0; i < b.N; i++ {
			idx = shardIndex(testShardKey, nameBytes)
		}
		shardBenchSink = idx
	})
}

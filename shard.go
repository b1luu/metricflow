package main

import "hash/maphash"

// Sharding the store's lock.
//
// DESIGN §5 measured the ceiling and named the fix: one mutex over the whole
// map serialises every ingest, so writes to *different* metrics - which touch
// entirely disjoint data - still queue behind each other. Splitting the map
// into independently-locked shards keyed by metric name lets those proceed in
// parallel.
//
// The shard is chosen by hashing the metric name, so a given metric always
// lands in the same shard and its buckets stay together under one lock.

// shardCount is how many independently-locked pieces the store is split into.
//
// A power of two, so the shard index is a mask rather than a modulo. Fixed
// rather than derived from runtime.NumCPU(): a constant keeps tests and
// benchmarks reproducible across machines, and over-sharding is cheap (an
// unused shard is an empty map and 64 bytes) while under-sharding is exactly
// the problem being solved. 32 leaves headroom above typical core counts.
const shardCount = 32

// shardSeed is generated once at process startup so shard assignments are
// deterministic for the life of the process while preventing a caller from
// pre-computing colliding metric names to target a single shard's lock or
// per-shard cardinality cap.
var shardSeed = maphash.MakeSeed()

// shardIndex maps a metric name to its shard. Deterministic within a process:
// the same name always resolves to the same shard, or a metric's buckets would
// scatter and no single lock would cover them.
//
// Generic over string and []byte because the ingest hot path holds a name as
// bytes while callers hold a string; maphash.String and maphash.Bytes produce
// identical hashes for equal bytes with zero allocations.
func shardIndex[T string | []byte](metric T) int {
	var h uint64
	switch m := any(metric).(type) {
	case string:
		h = maphash.String(shardSeed, m)
	default:
		h = maphash.Bytes(shardSeed, any(metric).([]byte))
	}
	return int(h & (shardCount - 1))
}

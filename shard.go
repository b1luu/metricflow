package main

import (
	"crypto/rand"
	"encoding/binary"
	"math/bits"
)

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

// shardKeySize is the size of a SipHash key in bytes.
const shardKeySize = 16

// shardKey is the secret that decides which shard a name lands on. Without
// it a caller cannot pre-compute names that all collide on one shard's lock
// and cardinality cap (§24).
//
// Held as the two words SipHash uses, so the hot path does not decode them
// from bytes on every event.
type shardKey struct{ k0, k1 uint64 }

// newShardKey returns a random key. crypto/rand.Read never returns an error:
// it ends the program if the system cannot supply randomness, so there is no
// path here that falls back to a predictable key.
func newShardKey() shardKey {
	var b [shardKeySize]byte
	rand.Read(b[:])
	return shardKeyFromBytes(b)
}

func shardKeyFromBytes(b [shardKeySize]byte) shardKey {
	return shardKey{
		k0: binary.LittleEndian.Uint64(b[:8]),
		k1: binary.LittleEndian.Uint64(b[8:]),
	}
}

// bytes is the key as a snapshot stores it. The result is secret: it must
// not be logged or put in an error.
func (k shardKey) bytes() [shardKeySize]byte {
	var b [shardKeySize]byte
	binary.LittleEndian.PutUint64(b[:8], k.k0)
	binary.LittleEndian.PutUint64(b[8:], k.k1)
	return b
}

// shardIndex maps a metric name to its shard under key. The same name and
// key always resolve to the same shard, or a metric's buckets would scatter
// and no single lock would cover them.
//
// Generic over string and []byte because the ingest hot path holds a name as
// bytes while other callers hold a string. Both run the same code, so they
// cannot disagree about where a metric lives.
func shardIndex[T string | []byte](key shardKey, metric T) int {
	return int(sipHash(key, metric) & (shardCount - 1))
}

// sipHash is SipHash-2-4 with a 64-bit result.
//
// Written out because the standard library does not export a keyed hash
// whose key can be saved: a hash/maphash seed cannot leave its process, and
// shard assignment has to survive a restart (§24). Checked against every
// 64-bit vector in the reference implementation by
// TestSipHashReferenceVectors.
//
// Changing this function moves names between shards, so it needs a new
// snapMagic as well: a saved key only means anything under the hash it was
// used with.
func sipHash[T string | []byte](key shardKey, p T) uint64 {
	v0 := key.k0 ^ 0x736f6d6570736575
	v1 := key.k1 ^ 0x646f72616e646f6d
	v2 := key.k0 ^ 0x6c7967656e657261
	v3 := key.k1 ^ 0x7465646279746573

	n, i := len(p), 0
	for ; i+8 <= n; i += 8 {
		m := uint64(p[i]) | uint64(p[i+1])<<8 | uint64(p[i+2])<<16 | uint64(p[i+3])<<24 |
			uint64(p[i+4])<<32 | uint64(p[i+5])<<40 | uint64(p[i+6])<<48 | uint64(p[i+7])<<56
		v3 ^= m
		v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
		v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
		v0 ^= m
	}

	// The last word is the leftover bytes with the length in its top byte.
	m := uint64(n) << 56
	for shift := 0; i < n; i, shift = i+1, shift+8 {
		m |= uint64(p[i]) << shift
	}
	v3 ^= m
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	v0 ^= m

	v2 ^= 0xff
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	v0, v1, v2, v3 = sipRound(v0, v1, v2, v3)
	return v0 ^ v1 ^ v2 ^ v3
}

func sipRound(v0, v1, v2, v3 uint64) (uint64, uint64, uint64, uint64) {
	v0 += v1
	v1 = bits.RotateLeft64(v1, 13) ^ v0
	v0 = bits.RotateLeft64(v0, 32)
	v2 += v3
	v3 = bits.RotateLeft64(v3, 16) ^ v2
	v0 += v3
	v3 = bits.RotateLeft64(v3, 21) ^ v0
	v2 += v1
	v1 = bits.RotateLeft64(v1, 17) ^ v2
	v2 = bits.RotateLeft64(v2, 32)
	return v0, v1, v2, v3
}

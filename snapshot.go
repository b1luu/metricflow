package main

// Surviving a restart.
//
// §2 chose in-memory state with no persistence, and every section since has
// been written on top of that: a restart loses the last minute of every
// metric. §31 sharpened it into a sentence - the server cannot observe its
// own death, because the evidence dies with it.
//
// What to persist follows from §1 rather than from taste. That section chose
// to store the conclusion rather than the events, and persistence inherits
// the choice: a write-ahead log of events would contradict it outright, and
// at the 5.8 M events/sec §30 measured it would be absurd - megabytes a
// second of disk to reconstruct numbers the server already has. The
// aggregates *are* the conclusion, they are small, and they are what a
// restart needs back.
//
// So: a periodic snapshot of the aggregates, and a load at startup. The cost
// is bounded and stated rather than hidden - a crash loses at most one
// snapshot interval, and a graceful shutdown loses nothing because it takes
// a final one on the way out.
//
// Three things the format has to get right, all of them about a file that
// might be damaged rather than about speed. Snapshots are written once an
// interval, so nothing here is on a hot path.
//
//   - A half-written file must never be loaded. Written to a temporary path,
//     synced, then renamed, so a reader sees either the old snapshot or the
//     new one.
//   - A corrupt file must be refused, not misread. Magic bytes, a version and
//     a checksum, all verified before a single aggregate is decoded.
//   - A damaged file must not be able to crash the process or exhaust it.
//     Every length prefix is checked against the bytes actually remaining, so
//     a flipped byte claiming four billion buckets is an error rather than an
//     allocation.

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// snapMagic identifies the file and its layout. The version is part of
	// the magic rather than a separate field so a format change cannot be
	// mistaken for corruption, or corruption for a format change.
	// \x02 because §42 added the bucket grid to the header. Bumping it
	// means a snapshot written by a \x01 binary is refused as "written by a
	// different version", and the server starts empty once - the cost §32
	// already accepted for having no format migration, and a cheaper one
	// than reading a file whose grid cannot be known.
	//
	// \x03 added the shard key (§24). The magic also stands for the hash the
	// key is used with, so changing sipHash or shardIndex needs a new one.
	//
	// \x04 added each bucket's path, which is what tells a counter's rise
	// from its reset (§51).
	snapMagic = "MFSNAP\x00\x04"

	// snapMagicV3 is the layout before paths. Read, never written: its
	// buckets are loaded with their order unknown, and saved that way too.
	snapMagicV3 = "MFSNAP\x00\x03"

	// snapMagicV2 is the layout before the shard key. It is still read,
	// never written: unlike a \x01 file, everything in it is still valid,
	// and refusing it would lose the whole window on every upgrade. With no
	// key saved, its names move to new shards once, so a nearly full store
	// can drop a few metrics on that first restore.
	snapMagicV2 = "MFSNAP\x00\x02"

	// maxSnapshotBytes bounds a snapshot, in both directions: a larger file
	// is not decoded, so a larger one is not written either (§49).
	//
	// It is not above everything a store can hold. A full store of narrow
	// metrics is about 9 MB, but size follows how widely values spread
	// (§47): around 9 000 metrics reporting 1ms-1s latencies reach this, at
	// under a third of the default cardinality cap.
	maxSnapshotBytes = 256 << 20
)

// errSnapshotTooLarge is returned by write when the store encodes to more
// than restore would accept.
var errSnapshotTooLarge = errors.New("the store is too large to snapshot")

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// snapshotMode lets only the server's own user read a snapshot, because it
// holds the shard key (§24). On Windows Go can only set the read-only
// attribute, so there the directory's ACL decides who can read it.
const snapshotMode = 0o600

// snapshotInterval is how often the store is written out, and therefore how
// much a crash costs: at most one interval of aggregates.
//
// Tied to bucketWidth because that is already the granularity everything
// else moves at, and because it puts the loss below the resolution of a
// single /stats bucket - a crash cannot lose a whole bucket's worth of an
// answer without also losing the bucket.
const snapshotInterval = bucketWidth

// snapshotPath is the file to persist to, from METRICFLOW_SNAPSHOT.
//
// Empty means off, which is the default and keeps a server that was never
// configured for persistence behaving exactly as it did before.
func snapshotPath() string { return os.Getenv("METRICFLOW_SNAPSHOT") }

// snapshot serialises every live bucket in the store.
//
// The reserved namespace is deliberately excluded (§31). Self-metrics
// describe one process, and the process that loads this file is a different
// one: carrying a predecessor's counters forward would join two processes into
// one counter that appears to fall when the new one starts from zero. §51 can
// read that as a restart, but there is no reason to create it.
func (s *Store) snapshot(now time.Time) []byte {
	cutoff := windowStart(now, window)

	var b []byte
	b = append(b, snapMagic...)
	b = binary.LittleEndian.AppendUint64(b, uint64(now.UnixMilli()))

	// The grid the bucket keys sit on (§42). Without it, a snapshot written
	// by a binary with a different bucketWidth restores onto the wrong grid
	// in silence: the keys are absolute unix seconds, so nothing about a
	// key says how wide the bucket it names is meant to be.
	b = binary.LittleEndian.AppendUint32(b, uint32(bucketWidth/time.Second))

	// The shard key (§24), so the next process puts every name back on the
	// shard it came from and the cap that held here holds there. It makes
	// this file a secret.
	key := s.key.bytes()
	b = append(b, key[:]...)

	// The metric count is patched in once known, so the store's locks are
	// never held while counting separately.
	countAt := len(b)
	b = binary.LittleEndian.AppendUint32(b, 0)

	metrics := uint32(0)
	for i := range s.shards {
		sh := &s.shards[i]

		sh.mu.Lock()
		for name, series := range sh.aggs {
			if reserved(name) {
				continue
			}
			live := 0
			for key := range series {
				if key >= cutoff {
					live++
				}
			}
			if live == 0 {
				continue // nothing inside the window is worth carrying
			}

			metrics++
			b = appendString(b, name)
			b = binary.LittleEndian.AppendUint32(b, uint32(live))
			for key, a := range series {
				if key >= cutoff {
					b = appendBucket(b, key, a)
				}
			}
		}
		sh.mu.Unlock()
	}
	binary.LittleEndian.PutUint32(b[countAt:], metrics)

	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}

func appendString(b []byte, s string) []byte {
	b = binary.LittleEndian.AppendUint16(b, uint16(len(s)))
	return append(b, s...)
}

func appendBucket(b []byte, key int64, a *Agg) []byte {
	b = binary.LittleEndian.AppendUint64(b, uint64(key))
	b = binary.LittleEndian.AppendUint64(b, uint64(a.Count))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(a.Sum))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(a.Min))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(a.Max))

	// A bucket built by a test may have no histogram (§23), so the nil case
	// is written as an empty one rather than skipped - the reader should not
	// have to know which shape produced the file.
	h := a.h
	if h == nil {
		h = &hist{}
	}
	b = binary.LittleEndian.AppendUint64(b, uint64(h.zeros))
	b = binary.LittleEndian.AppendUint64(b, uint64(h.count))
	b = appendHistBuckets(b, h.pos)
	b = appendHistBuckets(b, h.neg)

	// All zero if the order is unknown, which is how it is read back.
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(a.path.first))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(a.path.last))
	b = binary.LittleEndian.AppendUint64(b, uint64(a.path.firstTS))
	b = binary.LittleEndian.AppendUint64(b, uint64(a.path.lastTS))
	return binary.LittleEndian.AppendUint64(b, math.Float64bits(a.path.rise))
}

func appendHistBuckets(b []byte, m map[int32]int64) []byte {
	b = binary.LittleEndian.AppendUint32(b, uint32(len(m)))
	for k, v := range m {
		b = binary.LittleEndian.AppendUint32(b, uint32(k))
		b = binary.LittleEndian.AppendUint64(b, uint64(v))
	}
	return b
}

// reader walks a snapshot, refusing to read past its end.
//
// Every read is bounds-checked rather than trusted. The checksum already
// rejects a damaged file, but a file with a valid checksum can still have
// been written by something else entirely, and "we wrote it" is not a
// property the process reading it can verify.
//
// The first failure sticks. Once err is set every later read returns zero
// and consumes nothing, so a record is decoded as a straight run of reads
// with one check at the end rather than one after every field - the same
// arrangement bufio.Scanner uses. A zero length or count is always in
// bounds, which is what makes carrying on after a failure safe: nothing
// read past the error can size an allocation or a loop.
type reader struct {
	b   []byte
	i   int
	err error

	// paths says each bucket ends with its path, as v4 writes them.
	paths bool
}

var errTruncated = errors.New("snapshot ends mid-record")

// fail records err unless an earlier failure is already held: the first
// thing to go wrong is the cause, and anything after it is a consequence.
func (r *reader) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

// remaining is how many bytes are left to read.
func (r *reader) remaining() int { return len(r.b) - r.i }

func (r *reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || r.remaining() < n {
		r.err = errTruncated
		return nil
	}
	out := r.b[r.i : r.i+n]
	r.i += n
	return out
}

func (r *reader) uint16() uint16 {
	b := r.take(2)
	if r.err != nil {
		return 0
	}
	return binary.LittleEndian.Uint16(b)
}

func (r *reader) uint32() uint32 {
	b := r.take(4)
	if r.err != nil {
		return 0
	}
	return binary.LittleEndian.Uint32(b)
}

func (r *reader) uint64() uint64 {
	b := r.take(8)
	if r.err != nil {
		return 0
	}
	return binary.LittleEndian.Uint64(b)
}

func (r *reader) float64() float64 { return math.Float64frombits(r.uint64()) }

// snapshotMetric is one metric's worth of decoded buckets.
type snapshotMetric struct {
	name    string
	buckets map[int64]*Agg
}

// snapshotHeader is what a snapshot says about itself.
type snapshotHeader struct {
	written time.Time

	// key is the shard key the writer used. Zero for a v2 file, which has
	// none; a later file with a zero key is refused.
	key shardKey
}

// decodeSnapshot verifies and parses a snapshot, returning the metrics it
// holds and its header. Nothing is returned unless the whole file decodes,
// so a key from a damaged file can never be adopted.
func decodeSnapshot(b []byte) ([]snapshotMetric, snapshotHeader, error) {
	var zero snapshotHeader

	if len(b) > maxSnapshotBytes {
		return nil, zero, fmt.Errorf("snapshot is %d bytes, over the %d-byte limit",
			len(b), maxSnapshotBytes)
	}
	// magic + written-at + grid + count + trailing checksum, which is the
	// smallest v2 file. Later ones also have a key, and one too short to hold
	// it fails in the reader.
	if len(b) < len(snapMagic)+8+4+4+4 {
		return nil, zero, errors.New("snapshot is too short to be one")
	}
	magic := string(b[:len(snapMagic)])
	if magic != snapMagic && magic != snapMagicV3 && magic != snapMagicV2 {
		return nil, zero, errors.New("not a snapshot, or written by a different version")
	}

	// Checked before anything is decoded, so the decoder below only ever
	// sees bytes that at least arrived intact.
	body, want := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	if got := crc32.Checksum(body, crcTable); got != want {
		return nil, zero, fmt.Errorf("snapshot checksum is %08x, want %08x", got, want)
	}

	hasKey := magic != snapMagicV2
	r := &reader{b: body, i: len(snapMagic), paths: magic == snapMagic}

	hdr := snapshotHeader{written: time.UnixMilli(int64(r.uint64()))}
	grid := r.uint32()
	if hasKey {
		var key [shardKeySize]byte
		copy(key[:], r.take(shardKeySize))
		hdr.key = shardKeyFromBytes(key)
	}
	n := r.uint32()
	if r.err != nil {
		return nil, zero, r.err
	}

	// No real key is all zeros, so this file was not written properly, and
	// adopting it would make shard assignment predictable to everyone.
	if hasKey && hdr.key == (shardKey{}) {
		return nil, zero, errors.New("snapshot has an all-zero shard key")
	}

	// A snapshot is only meaningful under the grid that wrote it.
	//
	// Bucket keys are absolute unix seconds, so a 15-second bucket and a
	// 10-second one are indistinguishable from the key alone - which is
	// why this has to be recorded rather than inferred. Restoring across a
	// change used to succeed silently and leave one metric with buckets on
	// two grids at once; /series then reported points at irregular
	// intervals, some of them not on this server's grid at all, under a
	// "bucket" field claiming they were all the current width.
	//
	// Refused as a decode failure rather than handled specially, so it
	// reaches §33's machinery unchanged: the older generation is tried, and
	// if that is no better the server starts empty and says why.
	if want := uint32(bucketWidth / time.Second); grid != want {
		return nil, zero, fmt.Errorf(
			"snapshot was written on a %ds bucket grid; this server uses %ds",
			grid, want)
	}
	// Sized against the bytes actually left rather than against the count
	// the file claims: the smallest possible metric is a few bytes, so a
	// count far larger than the file could hold is a corrupt one.
	if int(n) > r.remaining() {
		return nil, zero, fmt.Errorf("snapshot claims %d metrics in %d remaining bytes",
			n, r.remaining())
	}

	out := make([]snapshotMetric, 0, n)
	for i := uint32(0); i < n; i++ {
		m := readMetric(r)
		if r.err != nil {
			return nil, zero, r.err
		}
		out = append(out, m)
	}
	if r.remaining() != 0 {
		return nil, zero, fmt.Errorf("snapshot has %d trailing bytes", r.remaining())
	}
	return out, hdr, nil
}

// readMetric, readBucket and readHistBuckets report failure through r.err,
// and what they return is meaningless once it is set.
func readMetric(r *reader) snapshotMetric {
	var m snapshotMetric

	m.name = string(r.take(int(r.uint16())))
	count := r.uint32()
	if r.err != nil {
		return m
	}
	if int(count) > r.remaining() {
		r.fail(fmt.Errorf("metric %q claims %d buckets in %d remaining bytes",
			m.name, count, r.remaining()))
		return m
	}

	m.buckets = make(map[int64]*Agg, count)
	for i := uint32(0); i < count; i++ {
		key, a := readBucket(r)
		if r.err != nil {
			return m
		}
		m.buckets[key] = a
	}
	return m
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func readBucket(r *reader) (int64, *Agg) {
	key := int64(r.uint64())

	// Every key is a bucket start, so every key is a multiple of the grid
	// width. The header already says which grid the file was written on
	// (§42), but a file can disagree with its own header - a corrupt key
	// that still checksums, or a snapshot assembled by something other
	// than this code - and a key off the grid is the one kind of damage
	// that survives restore and shows up later as a chart with points at
	// intervals the server claims are impossible.
	if secs := int64(bucketWidth / time.Second); key%secs != 0 {
		r.fail(fmt.Errorf("bucket key %d is not a multiple of the %ds grid", key, secs))
		return 0, nil
	}

	a := &Agg{
		Count: int(r.uint64()),
		Sum:   r.float64(),
		Min:   r.float64(),
		Max:   r.float64(),
		h:     &hist{},
	}
	if !isFinite(a.Sum) || !isFinite(a.Min) || !isFinite(a.Max) {
		r.fail(errors.New("bucket contains a non-finite float"))
		return 0, nil
	}
	a.h.zeros = int64(r.uint64())
	a.h.count = int64(r.uint64())
	a.h.pos = readHistBuckets(r)
	a.h.neg = readHistBuckets(r)
	if r.paths {
		a.path = readPath(r, key, a)
	}
	return key, a
}

// readPath reads a bucket's path, refusing one that contradicts the rest of
// its bucket. It cannot refuse every impossible path: how far a counter could
// have climbed depends on events nobody kept. Every other field here feeds a number someone reads; this
// one feeds only alerts, so damage would show up as an increase that never
// happened.
func readPath(r *reader, key int64, a *Agg) path {
	p := path{
		first:   r.float64(),
		last:    r.float64(),
		firstTS: int64(r.uint64()),
		lastTS:  int64(r.uint64()),
		rise:    r.float64(),
	}
	if r.err != nil {
		return path{}
	}

	if !p.known() {
		if p != (path{}) {
			r.fail(errors.New("bucket of unknown order claims to know part of it"))
		}
		return path{}
	}

	start, end := key*1000, key*1000+bucketWidth.Milliseconds()
	within := func(v float64) bool { return v >= a.Min && v <= a.Max } // false for NaN
	switch {
	case !within(p.first), !within(p.last):
		r.fail(errors.New("bucket starts or ends outside its own minimum and maximum"))
	case p.firstTS < start, p.lastTS < p.firstTS, p.lastTS >= end:
		r.fail(errors.New("bucket holds a time outside itself"))
	case !isFinite(p.rise), p.rise < 0, a.Count == 1 && p.rise != 0:
		r.fail(fmt.Errorf("bucket claims an increase of %v", p.rise))
	}
	return p
}

func readHistBuckets(r *reader) map[int32]int64 {
	n := r.uint32()
	if r.err != nil {
		return nil
	}
	// Each entry is twelve bytes, so a count that could not fit is corrupt.
	// Checked before allocating, which is the whole point.
	if int(n)*12 > r.remaining() {
		r.fail(fmt.Errorf("histogram claims %d buckets in %d remaining bytes",
			n, r.remaining()))
		return nil
	}
	if n == 0 {
		// Left nil rather than allocated, matching a histogram that never
		// saw a value of that sign (§23).
		return nil
	}

	// The bound above means none of these reads can run out of bytes.
	m := make(map[int32]int64, n)
	for i := uint32(0); i < n; i++ {
		k := r.uint32()
		m[int32(k)] = int64(r.uint64())
	}
	return m
}

// loadResult counts the metrics load took and, by reason, the ones it left.
//
// The reasons are separate because they mean different things. A stale
// metric is retention working (§10). One over the cap may still be in use,
// and calling that stale hid it. A reserved one means the file was not
// written by this server.
type loadResult struct {
	loaded  int
	buckets int

	// future counts metrics that lost buckets dated after now. Apart from
	// the reasons below, because such a metric may still have been loaded
	// with the buckets it had left.
	future int

	stale    int
	overCap  int
	reserved int
}

// load inserts a decoded snapshot into the store, dropping anything that has
// aged out since it was written.
//
// It reports what it took and what it left behind, because both are things
// an operator wants in the log: a restart that silently restored a third of
// its metrics would look exactly like one that restored all of them.
func (s *Store) load(metrics []snapshotMetric, now time.Time) loadResult {
	var res loadResult
	cutoff := windowStart(now, window)

	// The far edge of what ingest accepts (§16), so nothing the server could
	// have taken a moment ago is turned away. Past it, the clock has gone
	// back since the file was written. Nothing would evict such a bucket
	// until the clock caught up, and every query until then would count it
	// as recent.
	latest := now.Add(bucketWidth).Unix()

	for _, m := range metrics {
		// A snapshot from long enough ago is entirely stale, which is not
		// an error - it is what retention means.
		live := make(map[int64]*Agg, len(m.buckets))
		future := false
		for key, a := range m.buckets {
			switch {
			case key > latest:
				future = true
			case key >= cutoff:
				live[key] = a
			}
		}
		if future {
			res.future++
		}
		if len(live) == 0 {
			if !future {
				res.stale++
			}
			continue
		}
		// The reserved namespace is never written, so a file containing it
		// was not written by this server. Refused rather than trusted.
		if reserved(m.name) {
			res.reserved++
			continue
		}

		sh := s.shardFor(m.name)
		sh.mu.Lock()
		// The cap still applies (§27). A snapshot taken under a larger cap,
		// or restored onto a server configured with a smaller one, must not
		// be able to exceed it just because the data used to fit.
		if _, exists := sh.aggs[m.name]; !exists && len(sh.aggs) >= s.perShardCap() {
			sh.mu.Unlock()
			res.overCap++
			continue
		}
		sh.aggs[m.name] = live
		sh.mu.Unlock()

		res.loaded++
		res.buckets += len(live)
	}
	return res
}

// snapshotter owns one snapshot file, the generation behind it, and the
// numbers §33 publishes about both.
//
// It exists because rotation needs memory. Whether the file currently on
// disk is one this process wrote decides whether it is safe to rotate into
// the previous slot, and nothing stateless can answer that.
type snapshotter struct {
	store *Store
	path  string

	// maxBytes is maxSnapshotBytes. A field so a test can reach the limit
	// without encoding a quarter of a gigabyte.
	maxBytes int

	mu        sync.Mutex
	wroteOnce bool // this process has replaced the current file at least once

	// Read by the self-reporter (§31) and therefore deliberately outside
	// mu. The lock is held across a rename and a directory sync, so a
	// reporter that took it would block on the very disk it is trying to
	// report about - and a disk stalling is exactly when somebody needs
	// the snapshot age. A health signal must not wait on the thing whose
	// health it describes.
	lastOKNanos atomic.Int64 // when the last write succeeded, 0 for never
	lastBytes   atomic.Int64 // and how big it was
	failures    atomic.Int64
}

func newSnapshotter(s *Store, path string) *snapshotter {
	return &snapshotter{store: s, path: path, maxBytes: maxSnapshotBytes}
}

// prev is where the generation before the current one lives.
func (sn *snapshotter) prev() string { return sn.path + ".prev" }

// write writes the store out, keeping the file it replaces.
//
// Temp, sync, rotate, rename. The rotation is the addition §32 asked for:
// the current file becomes the previous one before the new file takes its
// place, so a snapshot that turns out to be unreadable is not the only copy.
//
// The first write of a process never rotates, and that is the subtle part.
// On startup the file on disk may be the corrupt one that just failed to
// load - rotating it would overwrite a perfectly good previous generation
// with a known-bad file, turning one damaged copy into two. Only a file this
// process wrote, and therefore knows to be good, is ever promoted.
//
// A crash between the two renames leaves no current file and a good previous
// one, which restore treats as a fallback rather than as a failure.
func (sn *snapshotter) write(now time.Time) error {
	data := sn.store.snapshot(now)

	// Refused before anything on disk is touched. Writing it would succeed,
	// report a fresh age and no failures, and rotate a readable generation
	// away in favour of one the next start is certain to reject - so the
	// first sign of trouble would be an empty store (§49).
	if len(data) > sn.maxBytes {
		sn.failures.Add(1)
		return fmt.Errorf("%w: it encodes to %d bytes, over the %d-byte limit; "+
			"lower METRICFLOW_MAX_METRICS to bound it",
			errSnapshotTooLarge, len(data), sn.maxBytes)
	}

	dir := filepath.Dir(sn.path)
	tmp, err := os.CreateTemp(dir, filepath.Base(sn.path)+".tmp*")
	if err != nil {
		sn.failures.Add(1)
		return fmt.Errorf("creating a temporary snapshot: %w", err)
	}
	tmpName := tmp.Name()

	// Any failure from here leaves the temporary file behind, so it is
	// removed on every path that does not rename it away.
	committed := false
	defer func() {
		tmp.Close()
		if !committed {
			os.Remove(tmpName)
			sn.failures.Add(1)
		}
	}()

	// Before the first byte, so the key is never in a file others can read.
	// CreateTemp already asks for this mode; setting it here makes it a
	// property of this code. If it cannot be set the write fails, rather
	// than leaving the key somewhere it cannot be protected.
	//
	// Every write makes a new file, so one left with wider permissions is
	// replaced rather than reused: the current file by the first write, and
	// the previous one when the second write rotates.
	if err := tmp.Chmod(snapshotMode); err != nil {
		return fmt.Errorf("restricting the snapshot's permissions: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("writing the snapshot: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("syncing the snapshot: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("closing the snapshot: %w", err)
	}

	sn.mu.Lock()
	defer sn.mu.Unlock()

	if sn.wroteOnce {
		if _, err := os.Stat(sn.path); err == nil {
			if err := os.Rename(sn.path, sn.prev()); err != nil {
				return fmt.Errorf("rotating the previous snapshot: %w", err)
			}
		}
	}
	if err := os.Rename(tmpName, sn.path); err != nil {
		return fmt.Errorf("replacing the snapshot: %w", err)
	}
	syncDir(dir)

	committed = true
	sn.wroteOnce = true
	sn.lastOKNanos.Store(now.UnixNano())
	sn.lastBytes.Store(int64(len(data)))
	return nil
}

// stats is what the self-reporter publishes about persistence.
//
// fresh is false until a write has succeeded, so a server that has not
// managed one yet publishes no age at all rather than an age of zero - which
// would read as "just snapshotted", the opposite of the truth.
//
// Age is the signal that write failures cannot give on their own. A
// snapshotter goroutine that is wedged, or one whose ticker never fires,
// produces no failures and no snapshots; the failure counter stays at zero
// and looks healthy. Age is the only number that notices nothing is
// happening.
func (sn *snapshotter) stats(now time.Time) (age time.Duration, bytes, failures int64, fresh bool) {
	failures = sn.failures.Load()

	nanos := sn.lastOKNanos.Load()
	if nanos == 0 {
		return 0, 0, failures, false
	}
	return now.Sub(time.Unix(0, nanos)), sn.lastBytes.Load(), failures, true
}

// syncDir flushes a directory so the renames above survive a crash.
//
// Without it the file's contents are durable but the rename that installed
// them need not be, and a crash can leave a name pointing at nothing. Windows
// has no equivalent and rejects a Sync on a directory handle, so a failure is
// ignored rather than propagated - the alternative is failing every snapshot
// on a platform where the call simply does not apply.
func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	defer d.Close()
	_ = d.Sync()
}

// restoreResult is what a startup restore did, and what it could not do.
type restoreResult struct {
	loadResult
	from     string   // the file actually loaded; empty if none was usable
	problems []string // why the newer candidates were passed over
}

// restore loads the newest usable snapshot, falling back to the generation
// before it.
//
// A missing file is not a problem: the first start of a server has nothing to
// restore, and treating that as a failure would make persistence something
// you set up rather than something that starts working.
//
// A file that is present and unusable *is* a problem, and it is reported
// rather than swallowed - but it is not the end of the attempt, which is the
// whole point of keeping a second copy.
func (sn *snapshotter) restore(now time.Time) restoreResult {
	var res restoreResult

	for _, candidate := range []string{sn.path, sn.prev()} {
		data, err := os.ReadFile(candidate)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			res.problems = append(res.problems,
				fmt.Sprintf("%s could not be read: %v", candidate, err))
			continue
		}

		metrics, hdr, err := decodeSnapshot(data)
		if err != nil {
			res.problems = append(res.problems,
				fmt.Sprintf("%s is unusable: %v", candidate, err))
			continue
		}

		// The key comes from the file being loaded, not from whichever was
		// tried first: the two generations can hold different keys. It must
		// be in place before load, which uses it to pick each name's shard.
		// A v2 file has no key, so the store keeps its own random one.
		if hdr.key != (shardKey{}) {
			if err := sn.store.adoptKey(hdr.key); err != nil {
				res.problems = append(res.problems,
					fmt.Sprintf("%s was not loaded: %v", candidate, err))
				continue
			}
		}

		res.from = candidate
		res.loadResult = sn.store.load(metrics, now)
		return res
	}
	return res
}

// Run writes the store every `every` until ctx is cancelled.
//
// A write failure here is logged and the loop carries on, which is the
// opposite of how a bad path is treated at startup, and the asymmetry is
// deliberate. A configuration that is wrong before the server has served
// anything is certainly wrong and costs nothing to refuse. A disk that fills
// at three in the morning is a different thing: killing a working server to
// protest it would throw away the very data persistence exists to protect, so
// it stays up, stays loud, and counts the failures where §31 can see them.
func (sn *snapshotter) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case tick := <-t.C:
			if err := sn.write(tick); err != nil {
				log.Printf("snapshot failed: %v", err)
			}
		}
	}
}

package main

// Reading a cumulative counter back as how much it rose.
//
// A bucket's Min and Max cannot answer that on their own, because they forget
// which came first. So each bucket also keeps the ends of the counter's path
// through it, and how far it climbed on the way. See DESIGN.md §51.

// path is a counter's route through one bucket.
//
// The zero path means the order is unknown: the bucket came from a snapshot
// that did not record it, or a test built it by hand. lastTS is what says so,
// since ingest refuses an event at time zero.
type path struct {
	first, last     float64 // the earliest and latest values, by event time
	firstTS, lastTS int64   // when they were observed, unix milliseconds
	rise            float64 // how far it climbed between them
}

func startPath(v float64, ts int64) path {
	return path{first: v, last: v, firstTS: ts, lastTS: ts}
}

func (p path) known() bool { return p.lastTS != 0 }

// step is the rise from one value to the next, and the value to measure the
// following step from.
func step(from, to float64) (rise, base float64) {
	if to >= from {
		return to - from, to
	}
	return 0, to
}

// observe extends the path with one more event.
//
// Events arrive in any order, and only the ends are kept. One from before the
// start or after the end extends the path. One from in between has nothing
// left to be compared with, so it is ignored, and so is a lower value at the
// same millisecond as the end, where nothing says which came first.
//
// An unknown path stays unknown. A bucket that has forgotten how it started
// cannot be described by the events that happen to come later.
func (p *path) observe(v float64, ts int64) {
	switch {
	case !p.known():
	case ts > p.lastTS, ts == p.lastTS && v > p.last:
		rise, base := step(p.last, v)
		p.rise += rise
		p.last, p.lastTS = base, ts
	case ts < p.firstTS:
		rise, _ := step(v, p.first)
		p.rise += rise
		p.first, p.firstTS = v, ts
	}
}

// ordered is the bucket's path, or the best guess at one if the order is
// unknown: that it climbed steadily from its minimum to its maximum.
func (a *Agg) ordered() path {
	if a.path.known() {
		return a.path
	}
	return path{first: a.Min, last: a.Max, rise: a.Max - a.Min}
}

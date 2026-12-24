package main

// The HTTP server itself, as distinct from the metrics logic it serves.
//
// Everything here exists because of the same observation: net/http will
// happily let a client cost the server unbounded time and unbounded
// goroutines, and the defaults do nothing about it. A metrics ingest
// endpoint is exactly the kind of service that meets both a badly-behaved
// client and a genuine firehose, so the failure modes are not hypothetical.

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"strconv"
	"sync/atomic"
	"time"
)

const (
	// readHeaderTimeout is the slow-loris defence, and the single most
	// important field here. Without it a client can open a connection,
	// dribble one header byte a minute, and hold a goroutine and a socket
	// for as long as it likes; a few thousand such connections cost
	// nothing to make and take the server down. Headers from anything
	// legitimate arrive in one packet, so this can be tight.
	readHeaderTimeout = 5 * time.Second

	// readTimeout bounds the whole request, headers and body together.
	//
	// It works with the body caps rather than replacing them:
	// MaxBytesReader bounds how *much* a client may send, this bounds how
	// *long* it may take, and only the two together bound the rate. Either
	// alone leaves a hole - unbounded bytes, or a 1 MiB batch delivered one
	// byte per second. It is much looser than the header timeout because a
	// full batch on a slow link is a legitimate request that needs room.
	readTimeout = 30 * time.Second

	// writeTimeout starts when the request headers are read, not when the
	// response begins, so it covers handler time as well as the write
	// itself. The slowest thing here is /stats over a large store, at well
	// under a millisecond, so this is a backstop against a stuck handler
	// rather than a budget anything approaches.
	writeTimeout = 30 * time.Second

	// idleTimeout reaps keep-alive connections that have gone quiet. It is
	// what makes the read timeouts above safe to set: without it, Go
	// applies ReadTimeout to the idle wait between keep-alive requests, so
	// a well-behaved client reusing a connection would be disconnected for
	// the crime of not having anything to say yet. loadgen holds one
	// connection per worker and uses it continuously, so in practice this
	// only closes genuinely abandoned sockets.
	idleTimeout = 60 * time.Second

	// maxHeaderBytes caps the headers, which MaxBytesReader does not cover
	// - that only ever sees the body.
	maxHeaderBytes = 1 << 16 // 64 KiB

	// drainBudget is how long genuinely in-flight requests get to finish
	// once shutdown starts. Handlers here run in well under a millisecond,
	// so this is generous on purpose: the cost of waiting is a slower
	// restart, the cost of not waiting is a client holding a request that
	// was neither served nor refused.
	drainBudget = 10 * time.Second

	// shutdownGrace is the whole budget Shutdown gets, and it has to be
	// strictly larger than readHeaderTimeout.
	//
	// Shutdown returns once every connection is idle, and a connection that
	// has been accepted but has not yet sent a byte does not count as idle -
	// Go calls it new, and Shutdown will not close it. Nothing frees it
	// early; it lives until readHeaderTimeout gives up on it. So a single
	// silent socket, which costs a port scanner or an abandoned load
	// balancer probe nothing to open, holds shutdown for the full header
	// timeout before any real draining can even be observed.
	//
	// This was 5s flat, exactly equal to readHeaderTimeout, which left the
	// two racing: a clean shutdown with nothing in flight reported a
	// deadline failure whenever a stray connection was open. Adding the
	// budgets rather than sharing them means the time real requests get is
	// what is left after the worst case silent connection, not a number
	// they have to win from it.
	shutdownGrace = readHeaderTimeout + drainBudget
)

// ingestReadTimeout bounds reading a single-event /ingest body. Unlike
// readTimeout (30s for 1 MiB batches), a single event is at most 4 KiB and
// should arrive promptly. Defined as a var so TCP tests can exercise the
// timeout without waiting two real seconds.
var ingestReadTimeout = 2 * time.Second

// writeJSON marshals v before committing response headers so a marshal
// failure (such as a non-finite float) fails closed with a clean 500 rather
// than a truncated JSON body under a 200.
func writeJSON(w http.ResponseWriter, status int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		log.Printf("writeJSON: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

// newServer builds the HTTP server with every timeout set.
//
// The zero value of http.Server has no timeouts at all: no limit on how
// long a client may take to send its headers, its body, or to read the
// response. That is the default this project shipped with until now, and
// it is the standard Go production bug - the code works perfectly against
// well-behaved clients and falls over against one that isn't.
func newServer(h http.Handler) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
	}
}

// maxInFlight caps how many requests may be in a handler at once.
//
// net/http runs every connection on its own goroutine and imposes no limit,
// so under a genuine firehose the server's concurrency is whatever clients
// decide it is. The number itself is chosen to be far above real load rather
// than tuned: a reporter fleet holds one keep-alive connection per agent and
// sends one request at a time, so 256 is comfortable for a fleet several
// times larger than anything this project simulates, while still bounding
// the worst case - 256 batch bodies being decoded at once, rather than
// however many sockets an attacker can open.
const maxInFlight = 256

// inFlightLimit is maxInFlight, unless METRICFLOW_MAX_INFLIGHT overrides it.
//
// Why this is tunable when shardCount (§24) deliberately is not: shardCount is
// an algorithmic choice whose right value follows from the code, and exposing
// it would invite tuning nobody has data for. A concurrency limit is an
// operational choice - it depends on the machine, the deployment, and how
// expensive a request is there, none of which this code can know. It is also
// what lets CI prove the shedding path on every push, by starting a server
// small enough to saturate on purpose rather than needing a machine that can
// actually overwhelm 256 concurrent handlers.
//
// A bad value fails startup rather than falling back to the default, for the
// same reason a bad alert rule does (§18): a misconfigured limit that quietly
// ignores you is found at 3am, and a refusal to start is found immediately.
func inFlightLimit() (int, error) {
	v, ok := os.LookupEnv("METRICFLOW_MAX_INFLIGHT")
	if !ok {
		return maxInFlight, nil
	}

	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("METRICFLOW_MAX_INFLIGHT=%q is not an integer", v)
	}
	if n < 1 {
		return 0, fmt.Errorf("METRICFLOW_MAX_INFLIGHT=%d must be at least 1; "+
			"zero would shed every request", n)
	}
	return n, nil
}

// defaultAddr is where the server listens when METRICFLOW_ADDR is unset.
const defaultAddr = ":8080"

// listenAddr is defaultAddr, unless METRICFLOW_ADDR overrides it.
//
// Checked here rather than left to net.Listen, because the likeliest mistake
// is a bare port. "8080" has no colon, and net.Listen's complaint about it -
// "missing port in address" - reads as the opposite of what went wrong. Set
// but empty is refused like every other METRICFLOW_* variable: an operator
// who wrote METRICFLOW_ADDR= meant something, and a server that silently
// took :8080 instead would be listening somewhere they did not ask for.
func listenAddr() (string, error) {
	v, ok := os.LookupEnv("METRICFLOW_ADDR")
	if !ok {
		return defaultAddr, nil
	}
	if _, _, err := net.SplitHostPort(v); err != nil {
		return "", fmt.Errorf("METRICFLOW_ADDR=%q is not host:port "+
			"(for every interface on port 9000, write :9000): %v", v, err)
	}
	return v, nil
}

// limiter bounds concurrent in-flight requests and refuses the excess.
//
// The decision it encodes is shed, don't queue. Under sustained overload a
// queue does not reduce the work, it only hides it: latency grows without
// bound, every client waits longer for a response it will eventually time
// out on, and the server spends its capacity on requests nobody is still
// listening for. Shedding keeps the requests it does serve fast and hands
// the rest an immediate, honest answer they can act on - which for a
// metrics reporter means "retry, or drop this interval", both far better
// than hanging.
//
// The slots channel is a counting semaphore. The select below never blocks:
// either a slot is free right now, or the request is refused.
type limiter struct {
	slots chan struct{}
	shed  atomic.Int64

	// Counted apart from shed, because they mean different things to an
	// operator: shed says the server is saturated, throttled says one
	// client is over its own share while the server may be nearly idle.
	throttled atomic.Int64
}

func newLimiter(n int) *limiter {
	return &limiter{slots: make(chan struct{}, n)}
}

// limit wraps h so at most n requests are inside it at once, and at most
// perClientInFlight of them belong to any one caller.
//
// The caller's own share is checked first. It is the cheaper test - an
// atomic add against a counter already in hand, rather than a channel send -
// and checking it first means a client over its limit never touches the
// shared pool at all, so its excess cannot even momentarily displace anyone.
//
// The two refusals get different statuses on purpose. 503 says the *server*
// is at capacity; 429 says *you* are asking for more than you are allowed,
// which may be true while the server is nearly idle. Collapsing them would
// leave an operator unable to tell a saturated fleet from one greedy
// reporter - the same argument §27 made for not reusing 503 there.
func (l *limiter) limit(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A request that never passed through identify has no client and is
		// subject to the global limit alone (§29).
		if c, _ := clientFrom(r.Context()); c != nil {
			if !c.acquire() {
				l.throttled.Add(1)
				w.Header().Set("Retry-After", "1")
				http.Error(w, fmt.Sprintf(
					"too many concurrent requests from this client (max %d)", perClientInFlight),
					http.StatusTooManyRequests)
				return
			}
			// Deferred for the same reason the shared slot is: a slot
			// leaked by a panicking handler is permanent, and would throttle
			// that client a little harder after every panic.
			defer c.release()
		}

		select {
		case l.slots <- struct{}{}:
			// Deferred, so the slot comes back even if the handler panics.
			// A leaked slot is permanent: the server would shed a little
			// more after every panic until it shed everything.
			defer func() { <-l.slots }()
			h.ServeHTTP(w, r)
		default:
			l.shed.Add(1)
			// Retry-After is the part that makes this cooperative rather
			// than just a refusal - it tells a client to back off instead
			// of immediately trying again and deepening the overload.
			w.Header().Set("Retry-After", "1")
			http.Error(w, "server at capacity", http.StatusServiceUnavailable)
		}
	})
}

// shedded is how many requests have been refused because the server was at
// capacity; throttledCount how many because one client was over its own
// share. Exported to tests rather than to clients: they are properties of
// the server, not of the metrics, and putting them in /stats would mix the
// two.
func (l *limiter) shedded() int64        { return l.shed.Load() }
func (l *limiter) throttledCount() int64 { return l.throttled.Load() }

// --- panic recovery on the request path ---

// statusWriter records whether anything has been written yet, which is the
// only thing that decides what a recovered panic can still do about the
// response.
type statusWriter struct {
	http.ResponseWriter
	wrote bool
}

func (sw *statusWriter) WriteHeader(code int) {
	sw.wrote = true
	sw.ResponseWriter.WriteHeader(code)
}

func (sw *statusWriter) Write(b []byte) (int, error) {
	sw.wrote = true
	return sw.ResponseWriter.Write(b)
}

// Unwrap exposes the underlying ResponseWriter so http.ResponseController and
// http.MaxBytesReader can reach net/http's connection-level hooks (read
// deadlines and requestTooLarge fast-close) through recoverPanic.
func (sw *statusWriter) Unwrap() http.ResponseWriter {
	return sw.ResponseWriter
}

// recoverPanic turns a panicking handler into a 500 instead of a dropped
// connection.
//
// net/http already recovers handler panics, so this is not about keeping the
// server alive - it is about what the client is told. The stdlib's recovery
// closes the connection without a response, so a client sees a transport
// error and cannot tell a server bug from a network blip. For this project
// that distinction is load-bearing: §26 taught loadgen that a request with
// no response is *unknown*, because the server may have recorded it before
// failing, and verify widens its check by exactly that much. A panic that
// arrives as a 500 is a definite failure and stays out of that bucket; the
// same panic as a dropped connection quietly erodes the exactness claim.
//
// It also keeps the connection usable, which matters to a keep-alive client
// that would otherwise pay a handshake for someone else's bug.
//
// Two cases it deliberately does not swallow:
//
//   - http.ErrAbortHandler is the documented way to abandon a response on
//     purpose. Converting it to a 500 would break the one panic that is not
//     a bug.
//   - A panic after the response has started cannot become a 500, because
//     the status is already sent. Swallowing it would hand the client a
//     truncated body under a 200 - corrupt data that looks complete, which
//     is the worst outcome available in a project built on exactness. It is
//     re-panicked so net/http drops the connection and the client sees a
//     broken transfer, which is at least honest.
func recoverPanic(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw := &statusWriter{ResponseWriter: w}

		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if err, ok := v.(error); ok && errors.Is(err, http.ErrAbortHandler) {
				panic(v) // deliberate, and net/http's to handle
			}

			log.Printf("PANIC in %s %s: %v\n%s", r.Method, r.URL.Path, v, debug.Stack())

			if sw.wrote {
				panic(v) // too late for a status; let the connection break
			}
			http.Error(sw, "internal error", http.StatusInternalServerError)
		}()

		h.ServeHTTP(sw, r)
	})
}

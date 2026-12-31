package sbrest

import (
	"context"
	"fmt"
	"io"
	"iter"
	"net/http"
	"runtime"
	"strconv"
	"sync/atomic"

	"github.com/nimbusxr/stormbreaker/arrival"
)

// buildAhead is how many requests are built at a time on one core, at least: enough that handing
// them over costs nothing beside building them.
const buildAhead = 64

// pool is some of the connections to the service. One transport's pool is behind one lock, taken
// twice for every request: past four cores, that lock is all a load does. Several pools share the
// connections out, so that cores seldom meet.
type pool struct {
	tr    *http.Transport
	conns int64
	busy  atomic.Int64 // the requests it has in flight
}

// newPools shares conns connections out among as many pools as there are cores, with at least
// eight connections in each. tune sets the rest of each pool's transport.
func newPools(conns int, tune func(*http.Transport)) []*pool {
	n := max(1, min(runtime.GOMAXPROCS(0), conns/8))
	pools := make([]*pool, n)
	for i := range pools {
		per := conns / n
		if i < conns%n {
			per++
		}
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.MaxIdleConns, tr.MaxIdleConnsPerHost, tr.MaxConnsPerHost = 0, per, per
		tune(tr)
		pools[i] = &pool{tr: tr, conns: int64(per)}
	}
	return pools
}

// take is the pool the i-th request goes to: each in its turn, passing over the ones whose
// connections are all busy while another has one free, so that a request waits for a connection
// only when none is.
func take(pools []*pool, i int) *pool {
	n := len(pools)
	for k := range n {
		if p := pools[(i+k)%n]; p.busy.Load() < p.conns {
			p.busy.Add(1)
			return p
		}
	}
	p := pools[i%n]
	p.busy.Add(1)
	return p
}

// answers counts a load's answers by status: requests that got none are errors.
type answers struct {
	byStatus [1000]atomic.Int64
	errors   atomic.Int64
}

func (a *answers) count(status int) {
	if status >= 0 && status < len(a.byStatus) {
		a.byStatus[status].Add(1)
	}
}

func (a *answers) statuses() map[string]int64 {
	m := map[string]int64{}
	for code := range a.byStatus {
		if n := a.byStatus[code].Load(); n > 0 {
			m[strconv.Itoa(code)] = n
		}
	}
	if n := a.errors.Load(); n > 0 {
		m["error"] = n
	}
	return m
}

// drive sends requests at rate, each on a goroutine of its own while it is in flight, and counts
// their answers by status.
func drive(ctx context.Context, st *settings, rate float64, requests iter.Seq2[[]*http.Request, error], live *arrival.Live) (*arrival.Result, map[string]int64, error) {
	maxInFlight := st.maxInFlight
	if maxInFlight <= 0 {
		maxInFlight = 50_000
	}
	var got answers
	type sending struct {
		ctx  context.Context
		req  *http.Request
		done func(error)
	}
	// A goroutine whose request is answered takes the next one of its pool: a new one would grow its
	// stack to what sending needs, every time.
	idle := make([]chan sending, len(st.pools))
	next := map[*pool]chan sending{}
	for i, p := range st.pools {
		idle[i] = make(chan sending)
		next[p] = idle[i]
	}
	defer func() {
		for _, c := range idle {
			close(c)
		}
	}()
	n := 0
	res, err := arrival.RunBatches(ctx, rate, requests, func(ctx context.Context, batch []*http.Request, done func(error)) {
		for _, req := range batch {
			p := take(st.pools, n)
			n++
			s, waiting := sending{ctx, req, done}, next[p]
			select {
			case waiting <- s:
			default:
				go func() {
					for ok := true; ok; s, ok = <-waiting {
						err := send(s.ctx, p.tr, s.req, &got)
						p.busy.Add(-1)
						s.done(err)
					}
				}()
			}
		}
	}, arrival.Options{Timeout: st.timeout, MaxInFlight: maxInFlight, MaxDrift: st.maxDrift, Live: live})
	return res, got.statuses(), err
}

// send sends a request as an http.Client does, without what a client does for every request and only
// a redirected one needs.
func send(ctx context.Context, tr http.RoundTripper, req *http.Request, got *answers) error {
	req = req.WithContext(ctx)
	resp, err := tr.RoundTrip(req)
	switch {
	case err != nil:
		err = fmt.Errorf("%s %s: %w", req.Method, req.URL.Redacted(), err)
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		// The client follows the redirect, from the answer that is already here.
		resp, err = (&http.Client{Transport: &answered{first: resp, next: tr}}).Do(req)
	}
	if err != nil {
		got.errors.Add(1)
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	got.count(resp.StatusCode)
	if resp.StatusCode >= 400 {
		return fmt.Errorf("%s %s answered %s", req.Method, req.URL.Path, resp.Status)
	}
	return nil
}

// authorize sends the credentials a service's URL holds, as an http.Client does.
func authorize(req *http.Request) {
	if user := req.URL.User; user != nil {
		password, _ := user.Password()
		req.SetBasicAuth(user.Username(), password)
	}
}

// answered is a transport whose first request has its answer already.
type answered struct {
	first *http.Response
	next  http.RoundTripper
}

func (a *answered) RoundTrip(req *http.Request) (*http.Response, error) {
	if resp := a.first; resp != nil {
		a.first = nil
		return resp, nil
	}
	return a.next.RoundTrip(req)
}

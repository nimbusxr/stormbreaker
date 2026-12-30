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
	client *http.Client
	conns  int64
	busy   atomic.Int64 // the requests it has in flight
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
		pools[i] = &pool{client: &http.Client{Transport: tr}, conns: int64(per)}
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

// drive sends requests at rate, each on a goroutine of its own, and counts their answers by status.
func drive(ctx context.Context, st *settings, rate float64, requests iter.Seq2[[]*http.Request, error], live *arrival.Live) (*arrival.Result, map[string]int64, error) {
	maxInFlight := st.maxInFlight
	if maxInFlight <= 0 {
		maxInFlight = 50_000
	}
	var got answers
	next := 0
	res, err := arrival.RunBatches(ctx, rate, requests, func(ctx context.Context, batch []*http.Request, done func(error)) {
		for _, req := range batch {
			p := take(st.pools, next)
			next++
			go func() {
				err := send(ctx, p, req, &got)
				p.busy.Add(-1)
				done(err)
			}()
		}
	}, arrival.Options{Timeout: st.timeout, MaxInFlight: maxInFlight, MaxDrift: st.maxDrift, Live: live})
	return res, got.statuses(), err
}

func send(ctx context.Context, p *pool, req *http.Request, got *answers) error {
	resp, err := p.client.Do(req.WithContext(ctx))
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

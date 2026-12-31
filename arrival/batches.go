package arrival

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// BatchEvery is how often RunBatches lets arrivals go: well under anything a run's latency or a
// service's metrics can see, and often enough that a batch is never a burst.
const BatchEvery = time.Millisecond

// BatchSize is how many arrivals make a batch at rate per second: one until the rate is more than
// one every BatchEvery.
func BatchSize(rate float64) int { return max(1, int(rate*BatchEvery.Seconds())) }

// Batches cuts chunks of arrivals, however many each holds, into batches of at most size, in order:
// what is generated together, as a key's messages are, still falls due one batch after another.
func Batches[T any](chunks iter.Seq2[[]T, error], size int) iter.Seq2[[]T, error] {
	size = max(size, 1)
	return func(yield func([]T, error) bool) {
		for chunk, err := range chunks {
			if err != nil {
				yield(nil, err)
				return
			}
			for len(chunk) > 0 {
				n := min(size, len(chunk))
				if !yield(chunk[:n:n], nil) {
					return
				}
				chunk = chunk[n:]
			}
		}
	}
}

// The records a run makes live only until they are answered, so there is little to keep. At Go's own
// pace the collector then runs hundreds of times a second, and takes a sixth of a small runner's CPU
// and most of a large one's. From relaxGCFrom arrivals a second it collects less often.
const (
	relaxGCFrom = 10_000
	relaxedGC   = 400
	// heapFloor is what the collector counts as kept, however little is: with relaxedGC, it lets
	// about 320 MB of garbage gather between collections. It is never touched, so it takes no memory
	// itself.
	heapFloor = 64 << 20
)

var relaxed struct {
	sync.Mutex
	holders, before int
	floor           []byte
}

// relaxGC collects less often until release is called, for every run of arrivals at a rate that
// needs it at once. A GOGC or GOMEMLIMIT set by whoever started the process is theirs, and stays.
func relaxGC(rate float64) (release func()) {
	if rate < relaxGCFrom || os.Getenv("GOGC") != "" || os.Getenv("GOMEMLIMIT") != "" {
		return func() {}
	}
	relaxed.Lock()
	defer relaxed.Unlock()
	if relaxed.holders++; relaxed.holders == 1 {
		relaxed.before = debug.SetGCPercent(relaxedGC)
		relaxed.floor = make([]byte, heapFloor)
	}
	return func() {
		relaxed.Lock()
		defer relaxed.Unlock()
		if relaxed.holders--; relaxed.holders == 0 {
			debug.SetGCPercent(relaxed.before)
			relaxed.floor = nil
		}
	}
}

// RunBatches is Run for rates a goroutine for each arrival cannot reach. It lets each batch go
// whole at the due time of its first arrival, so that the rate holds every BatchEvery rather than
// between each arrival and the next; make batches of BatchSize(rate) arrivals (Batches cuts them),
// and prepare them ahead, as streams.Chunks does, because batches are taken as they fall due.
//
// send starts sending a batch and returns: it calls done once for each of the batch's arrivals as
// that arrival is answered, from any goroutine. The context it gets ends when Options.Timeout
// passes or the last of the batch is answered. Batches are sent one after another, each in the order
// its arrivals came, so a send that keeps that order keeps a key's.
//
// MaxInFlight defaults to a second's arrivals, or Run's default if that is more.
func RunBatches[T any](ctx context.Context, rate float64, batches iter.Seq2[[]T, error], send func(ctx context.Context, batch []T, done func(error)), opts Options) (*Result, error) {
	if rate <= 0 {
		return nil, errors.New("an arrival rate is above zero")
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 30 * time.Second
	}
	if opts.Lead <= 0 {
		opts.Lead = 50 * time.Millisecond
	}
	if opts.MaxInFlight <= 0 {
		opts.MaxInFlight = max(50_000, int64(rate))
	}
	if opts.MaxDrift == 0 {
		opts.MaxDrift = time.Second
	}
	if opts.DriftFor <= 0 {
		opts.DriftFor = 5 * time.Second
	}
	defer relaxGC(rate)()

	res := &Result{Rate: rate, Latency: NewHistogram(), Drift: NewHistogram()}
	live := opts.Live
	if live == nil {
		live = &Live{}
	}
	live.latency.Store(res.Latency)
	defer live.done.Store(true)
	sent, failed, inFlight := &live.sent, &live.failed, &live.inFlight
	var firstErr sync.Once
	var wg sync.WaitGroup
	release := func(batch []T) {
		n := int64(len(batch))
		sent.Add(n)
		inFlight.Add(n)
		wg.Add(len(batch))
		sctx, stop := context.WithTimeout(ctx, opts.Timeout)
		began := time.Now()
		left := &atomic.Int64{}
		left.Store(n)
		send(sctx, batch, func(err error) {
			res.Latency.Record(time.Since(began))
			if err != nil {
				failed.Add(1)
				firstErr.Do(func() { res.FirstError = err.Error() })
			}
			inFlight.Add(-1)
			if left.Add(-1) == 0 {
				stop()
			}
			wg.Done()
		})
	}

	interval := float64(time.Second) / rate
	var start, behindSince time.Time
	var runErr error
	var i int64
	for batch, err := range batches {
		if err != nil {
			runErr = err
			break
		}
		if start.IsZero() {
			if opts.Warm && len(batch) > 0 {
				release(batch[:1])
				wg.Wait()
				res.Drift.Record(0)
				batch = batch[1:]
			}
			start = time.Now().Add(opts.Lead)
		}
		if len(batch) == 0 {
			continue
		}
		due := start.Add(time.Duration(float64(i) * interval))
		i += int64(len(batch))
		if wait := time.Until(due); wait > 0 {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
			}
		}
		if ctx.Err() != nil {
			runErr = ctx.Err()
			break
		}
		if n := inFlight.Load(); n >= opts.MaxInFlight {
			runErr = fmt.Errorf("%w: %d arrivals in flight at %g a second, after %s", ErrOverloaded, n, rate, time.Since(start).Round(time.Millisecond))
			break
		}
		late := max(time.Since(due), 0)
		res.Drift.RecordN(late, int64(len(batch)))
		if opts.MaxDrift > 0 && late > opts.MaxDrift {
			if behindSince.IsZero() {
				behindSince = time.Now()
			} else if time.Since(behindSince) >= opts.DriftFor {
				runErr = fmt.Errorf("%w: arrivals left more than %s late for %s, the last %s late, at %g a second, after %s",
					ErrBehind, opts.MaxDrift, opts.DriftFor, late.Round(time.Millisecond), rate, time.Since(start).Round(time.Millisecond))
				break
			}
		} else {
			behindSince = time.Time{}
		}
		release(batch)
	}
	wg.Wait()
	res.Sent, res.Failed = sent.Load(), failed.Load()
	if !start.IsZero() {
		res.Elapsed = time.Since(start)
	}
	return res, runErr
}

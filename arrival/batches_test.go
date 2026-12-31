package arrival

import (
	"context"
	"errors"
	"iter"
	"reflect"
	"runtime/debug"
	"sync"
	"testing"
	"time"
)

// batchesOf is n arrivals, numbered from zero, in batches of size.
func batchesOf(n, size int) iter.Seq2[[]int, error] {
	return func(yield func([]int, error) bool) {
		for from := 0; from < n; from += size {
			batch := make([]int, 0, size)
			for i := from; i < min(from+size, n); i++ {
				batch = append(batch, i)
			}
			if !yield(batch, nil) {
				return
			}
		}
	}
}

func answered(_ context.Context, batch []int, done func(error)) {
	for range batch {
		done(nil)
	}
}

func TestBatchSizeIsAMillisecondOfArrivals(t *testing.T) {
	for rate, want := range map[float64]int{10: 1, 1000: 1, 2500: 2, 1_000_000: 1000} {
		if got := BatchSize(rate); got != want {
			t.Errorf("at %g a second: %d", rate, got)
		}
	}
}

func TestBatchesKeepTheirRate(t *testing.T) {
	var mu sync.Mutex
	var at []time.Time
	var got []int
	res, err := RunBatches(context.Background(), 2000, batchesOf(1000, 2), func(ctx context.Context, batch []int, done func(error)) {
		mu.Lock()
		at = append(at, time.Now())
		got = append(got, batch...)
		mu.Unlock()
		answered(ctx, batch, done)
	}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Sent != 1000 || res.Failed != 0 || res.Latency.Count() != 1000 || res.Drift.Count() != 1000 {
		t.Fatalf("sent %d, failed %d, %d latencies, %d drifts", res.Sent, res.Failed, res.Latency.Count(), res.Drift.Count())
	}
	// 1,000 arrivals at 2,000 a second span about half a second, in the order they came.
	if span := at[len(at)-1].Sub(at[0]); span < 450*time.Millisecond || span > 800*time.Millisecond {
		t.Errorf("1,000 arrivals at 2,000/s took %s", span)
	}
	for i, v := range got {
		if i != v {
			t.Fatalf("arrival %d was %d", i, v)
		}
	}
}

func TestBatchedFailuresAreCountedAsTheyAreAnswered(t *testing.T) {
	boom := errors.New("boom")
	res, err := RunBatches(context.Background(), 100_000, batchesOf(100, 10), func(_ context.Context, batch []int, done func(error)) {
		// Answers can come later, from anywhere.
		go func() {
			for _, v := range batch {
				if v%2 == 0 {
					done(boom)
				} else {
					done(nil)
				}
			}
		}()
	}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Sent != 100 || res.Failed != 50 || res.FirstError != "boom" {
		t.Errorf("sent %d, failed %d, first %q", res.Sent, res.Failed, res.FirstError)
	}
}

func TestABatchsContextEndsWithItsLastAnswer(t *testing.T) {
	var ctxs []context.Context
	_, err := RunBatches(context.Background(), 1000, batchesOf(3, 1), func(ctx context.Context, batch []int, done func(error)) {
		if ctx.Err() != nil {
			t.Error("a batch's context ended before it was sent")
		}
		ctxs = append(ctxs, ctx)
		answered(ctx, batch, done)
	}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, ctx := range ctxs {
		if ctx.Err() == nil {
			t.Error("a batch's context outlived its last answer")
		}
	}
}

func TestAFailingSourceStopsTheBatches(t *testing.T) {
	boom := errors.New("no more")
	source := func(yield func([]int, error) bool) {
		if yield([]int{1, 2}, nil) {
			yield(nil, boom)
		}
	}
	res, err := RunBatches(context.Background(), 1000, source, answered, Options{})
	if !errors.Is(err, boom) || res.Sent != 2 {
		t.Errorf("sent %d, err %v", res.Sent, err)
	}
}

func TestCancellingStopsTheBatches(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	begin := time.Now()
	res, err := RunBatches(ctx, 1000, batchesOf(1_000_000, 1), answered, Options{})
	if !errors.Is(err, context.DeadlineExceeded) || res.Sent == 0 || time.Since(begin) > 2*time.Second {
		t.Errorf("sent %d in %s, err %v", res.Sent, time.Since(begin), err)
	}
}

func TestAnOverloadedTargetStopsTheBatches(t *testing.T) {
	// A target that answers nothing for a moment, at a rate that fills the bound long before then.
	res, err := RunBatches(context.Background(), 100_000, batchesOf(1_000_000, 100), func(ctx context.Context, batch []int, done func(error)) {
		go func() {
			time.Sleep(300 * time.Millisecond)
			answered(ctx, batch, done)
		}()
	}, Options{MaxInFlight: 1000})
	if !errors.Is(err, ErrOverloaded) {
		t.Fatalf("sent %d, err %v", res.Sent, err)
	}
	// It stopped at the bound, and waited for what was in flight.
	if res.Sent > 1100 || res.Latency.Count() != res.Sent {
		t.Errorf("sent %d, %d answered", res.Sent, res.Latency.Count())
	}
}

func TestTheDefaultBoundIsASecondOfArrivals(t *testing.T) {
	// A target that answers nothing for 700ms: at 100,000 a second that is 70,000 in flight, over
	// what Run allows by default and under a second's arrivals, so the load goes on.
	begin := time.Now()
	res, err := RunBatches(context.Background(), 100_000, batchesOf(80_000, 100), func(ctx context.Context, batch []int, done func(error)) {
		go func() {
			time.Sleep(time.Until(begin.Add(700 * time.Millisecond)))
			answered(ctx, batch, done)
		}()
	}, Options{})
	if err != nil {
		t.Fatalf("sent %d: %v", res.Sent, err)
	}
	if res.Sent != 80_000 {
		t.Errorf("sent %d", res.Sent)
	}
}

func TestADriverThatFallsBehindStopsTheBatches(t *testing.T) {
	// Batches that cannot be made ready in time: each takes 5ms, and is due every 1ms.
	slow := func(yield func([]int, error) bool) {
		for i := range 10_000 {
			time.Sleep(5 * time.Millisecond)
			if !yield([]int{i}, nil) {
				return
			}
		}
	}
	begin := time.Now()
	res, err := RunBatches(context.Background(), 1000, slow, answered, Options{MaxDrift: 50 * time.Millisecond, DriftFor: 200 * time.Millisecond})
	if !errors.Is(err, ErrBehind) || res.Sent == 0 || time.Since(begin) > 3*time.Second {
		t.Errorf("sent %d in %s, err %v", res.Sent, time.Since(begin), err)
	}
	if _, err := RunBatches(context.Background(), 1000, batchesOf(200, 1), answered, Options{MaxDrift: -1}); err != nil {
		t.Errorf("with the guardrail off: %v", err)
	}
}

func TestABatchedWarmStartSendsTheFirstArrivalBeforeTheClock(t *testing.T) {
	var mu sync.Mutex
	var batches [][]int
	res, err := RunBatches(context.Background(), 1000, batchesOf(5, 5), func(ctx context.Context, batch []int, done func(error)) {
		mu.Lock()
		batches = append(batches, batch)
		first := len(batches) == 1
		mu.Unlock()
		if first {
			time.Sleep(200 * time.Millisecond) // connecting, on the first send
		}
		answered(ctx, batch, done)
	}, Options{Warm: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 2 || len(batches[0]) != 1 || len(batches[1]) != 4 {
		t.Fatalf("batches %v", batches)
	}
	if res.Sent != 5 || res.Drift.Quantile(1) > 100*time.Millisecond {
		t.Errorf("sent %d, drift %s: the first send's wait counted against the rate", res.Sent, res.Drift.Quantile(1))
	}
}

func TestALiveBatchedRunCanBeFollowed(t *testing.T) {
	live := &Live{}
	res, err := RunBatches(context.Background(), 1000, batchesOf(10, 2), func(ctx context.Context, batch []int, done func(error)) {
		if live.InFlight() < int64(len(batch)) || live.Latency() == nil || live.Done() {
			t.Errorf("in flight %d during a batch of %d", live.InFlight(), len(batch))
		}
		answered(ctx, batch, done)
	}, Options{Live: live})
	if err != nil {
		t.Fatal(err)
	}
	if !live.Done() || live.Sent() != res.Sent || live.InFlight() != 0 {
		t.Errorf("done %v, sent %d, in flight %d", live.Done(), live.Sent(), live.InFlight())
	}
}

func gcPercent() int {
	v := debug.SetGCPercent(-1)
	debug.SetGCPercent(v)
	return v
}

func TestTheGarbageCollectorRelaxesOnlyForAHighRate(t *testing.T) {
	t.Setenv("GOGC", "")
	t.Setenv("GOMEMLIMIT", "")
	before := gcPercent()
	check := func(rate float64, want int) {
		t.Helper()
		var during int
		_, err := RunBatches(context.Background(), rate, batchesOf(1, 1), func(ctx context.Context, batch []int, done func(error)) {
			during = gcPercent()
			answered(ctx, batch, done)
		}, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if during != want {
			t.Errorf("at %g a second it was %d", rate, during)
		}
		if after := gcPercent(); after != before {
			t.Errorf("at %g a second it stayed %d", rate, after)
		}
	}
	check(relaxGCFrom-1, before)
	check(relaxGCFrom, relaxedGC)

	// Two loads at once: it stays relaxed until the last of them ends.
	one, two := relaxGC(relaxGCFrom), relaxGC(relaxGCFrom)
	one()
	if got := gcPercent(); got != relaxedGC {
		t.Errorf("with one load left it was %d", got)
	}
	two()
	if got := gcPercent(); got != before {
		t.Errorf("after both it was %d", got)
	}

	if relaxed.floor != nil {
		t.Error("the heap's floor stayed")
	}

	// A GOGC or GOMEMLIMIT someone set is theirs.
	t.Setenv("GOGC", "200")
	check(relaxGCFrom, before)
	t.Setenv("GOGC", "")
	t.Setenv("GOMEMLIMIT", "1GiB")
	check(relaxGCFrom, before)
}

func TestRecordNCountsADurationManyTimes(t *testing.T) {
	h := NewHistogram()
	h.RecordN(time.Millisecond, 3)
	h.Record(time.Second)
	if h.Count() != 4 || h.Max() != time.Second || h.Quantile(0.5) > 2*time.Millisecond {
		t.Errorf("count %d, max %s, median %s", h.Count(), h.Max(), h.Quantile(0.5))
	}
}

func TestBatchesCutChunksInOrder(t *testing.T) {
	chunks := func(yield func([]int, error) bool) {
		_ = yield([]int{0, 1, 2}, nil) && yield(nil, nil) && yield([]int{3}, nil) && yield([]int{4, 5, 6, 7}, nil)
	}
	var got [][]int
	for b, err := range Batches(chunks, 2) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, b)
	}
	if want := [][]int{{0, 1}, {2}, {3}, {4, 5}, {6, 7}}; !reflect.DeepEqual(got, want) {
		t.Errorf("batches %v, want %v", got, want)
	}
	boom := errors.New("boom")
	for b, err := range Batches(func(yield func([]int, error) bool) { yield(nil, boom) }, 2) {
		if !errors.Is(err, boom) || b != nil {
			t.Errorf("a failing chunk gave %v, %v", b, err)
		}
	}
}

// What is generated together does not leave together: at a rate below a batch every BatchEvery,
// each arrival has a due time of its own.
func TestAChunksArrivalsFallDueOneByOne(t *testing.T) {
	var at []time.Time
	_, err := RunBatches(context.Background(), 100, Batches(batchesOf(9, 3), BatchSize(100)), func(ctx context.Context, batch []int, done func(error)) {
		at = append(at, time.Now())
		answered(ctx, batch, done)
	}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(at) != 9 {
		t.Fatalf("%d releases for 9 arrivals", len(at))
	}
	for i := 1; i < len(at); i++ {
		if gap := at[i].Sub(at[i-1]); gap < 2*time.Millisecond {
			t.Errorf("arrival %d left %s after the one before it, at one every 10ms", i, gap)
		}
	}
}

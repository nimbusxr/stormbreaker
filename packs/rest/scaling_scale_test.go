//go:build scale

package sbrest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nimbusxr/axx/core"

	"github.com/nimbusxr/stormbreaker/arrival"
)

func scalingEnv(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return n
	}
	return def
}

// TestRESTScaling finds the highest rate the cores GOMAXPROCS gives it sustain, for bodies of each
// size: through the send step's own code, from generating each record to reading its answer, with
// every request counted by the sink. A rate holds when it is met, nothing fails, and 99% of
// requests leave within SCALING_DRIFT_MS (20) of their due time. It raises the rate until one falls
// short twice, then narrows in on the last that held.
//
//	STORMBREAKER_SCALE_URL=http://127.0.0.1:18200 SCALING_SIZES=140,1024 SCALING_OUT=results.csv \
//	  GOMAXPROCS=4 go test -tags scale -run RESTScaling -v ./packs/rest
func TestRESTScaling(t *testing.T) {
	url, cores := scaleTarget(t), runtime.GOMAXPROCS(0)
	seconds := scalingEnv("SCALING_SECONDS", 3)
	drift := time.Duration(scalingEnv("SCALING_DRIFT_MS", 20)) * time.Millisecond
	sizes := []int{140}
	if v := os.Getenv("SCALING_SIZES"); v != "" {
		sizes = nil
		for _, f := range strings.Split(v, ",") {
			n, err := strconv.Atoi(f)
			if err != nil {
				t.Fatal(err)
			}
			sizes = append(sizes, n)
		}
	}
	cfg, _ := json.Marshal(Config{Timeout: "10s", MaxConnections: scalingEnv("SCALING_CONNECTIONS", 0)})
	st, err := load(core.NewSuite(core.SuiteOptions{
		PackConfig: map[string]json.RawMessage{Name: cfg}, Interpolate: func(s string) string { return s },
	}))
	if err != nil {
		t.Fatal(err)
	}
	counted := func() int64 {
		resp, err := (&http.Client{Transport: st.pools[0].tr}).Get(url + "/count")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		n, err := strconv.ParseInt(string(b), 10, 64)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("the sink's count: %s %q", resp.Status, b)
		}
		return n
	}
	type outcome struct {
		sent, bytes    float64
		p50, p99, late time.Duration
		why            string
	}
	attempt := func(size, rate int) outcome {
		count := int64(rate * seconds)
		b := scaleBinding(t, url, count, size)
		before := counted()
		res, statuses, err := drive(context.Background(), st, float64(rate), b.requests(context.Background(), float64(rate)), &arrival.Live{})
		if res == nil {
			t.Fatal(err)
		}
		landed := counted() - before
		o := outcome{sent: float64(res.Sent) / res.Elapsed.Seconds(), p50: res.Latency.Quantile(0.5), p99: res.Latency.Quantile(0.99), late: res.Drift.Quantile(0.99)}
		switch {
		case errors.Is(err, arrival.ErrBehind):
			o.why = "the driver fell behind"
		case errors.Is(err, arrival.ErrOverloaded):
			o.why = "too many in flight"
		case err != nil:
			o.why = err.Error()
		case res.Failed > 0 || statuses["202"] != count:
			o.why = fmt.Sprintf("%d failed: %s", res.Failed, res.FirstError)
		case landed != count:
			o.why = fmt.Sprintf("%d of %d landed", landed, count)
		case o.sent < 0.98*float64(rate):
			o.why = "short of the rate"
		case o.late > drift:
			o.why = "late: p99 " + o.late.Round(time.Millisecond).String()
		}
		return o
	}
	var out *os.File
	if f := os.Getenv("SCALING_OUT"); f != "" {
		if out, err = os.OpenFile(f, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644); err != nil {
			t.Fatal(err)
		}
		defer out.Close()
	}
	for _, size := range sizes {
		attempt(size, 10_000) // the first connections, and the pools' first memory
		var best outcome
		var why string
		lo, hi, rate := 0, 0, scalingEnv("SCALING_START", 20_000*cores)
		for range scalingEnv("SCALING_TRIES", 9) {
			o := attempt(size, rate)
			if o.why != "" { // one stall is not a limit
				o = attempt(size, rate)
			}
			t.Logf("%2d cores %5d B: %7d/s asked, %7.0f/s sent, p99 %s, drift p99 %s %s", cores, size, rate, o.sent, o.p99.Round(100*time.Microsecond), o.late.Round(100*time.Microsecond), o.why)
			if o.why == "" {
				lo, best = rate, o
			} else {
				hi, why = rate, o.why
			}
			switch {
			case lo > 0 && hi > 0:
				rate = (lo + hi) / 2
			case hi > 0:
				rate = hi / 2
			default:
				rate = lo * 3 / 2
			}
			if lo > 0 && hi > 0 && float64(hi-lo)/float64(lo) < 0.08 {
				break
			}
		}
		t.Logf("BEST %2d cores %5d B: %7.0f/s, %6.0f/s a core, latency p50 %s p99 %s, drift p99 %s; past it: %s", cores, size, best.sent, best.sent/float64(cores),
			best.p50.Round(10*time.Microsecond), best.p99.Round(10*time.Microsecond), best.late.Round(10*time.Microsecond), why)
		if out != nil {
			fmt.Fprintf(out, "%s,%d,%d,%.0f,%s,%s,%s,%s\n", os.Getenv("SCALING_LABEL"), cores, size, best.sent, best.p50, best.p99, best.late, why)
		}
	}
}

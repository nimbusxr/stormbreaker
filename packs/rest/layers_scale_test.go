//go:build scale

package sbrest

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nimbusxr/axx/packs/rest"

	"github.com/nimbusxr/stormbreaker/arrival"
	"github.com/nimbusxr/stormbreaker/streams"
)

// scaleTarget is the sink the scale tests send to: STORMBREAKER_SCALE_URL's, already running, or one
// of its own on this machine.
func scaleTarget(t *testing.T) string {
	t.Helper()
	if u := os.Getenv("STORMBREAKER_SCALE_URL"); u != "" {
		return strings.TrimRight(u, "/")
	}
	return fastServer(t)
}

// scaleBinding is a stream of count records, each with a body of about size bytes, bound to a
// service at url.
func scaleBinding(t *testing.T, url string, count int64, size int) *binding {
	t.Helper()
	root := t.TempDir()
	entries, err := os.ReadDir("testdata/root")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join("testdata/root", e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if pad := size - 120; e.Name() == "parcel.prototype.yaml" && pad > 0 {
			b = []byte(strings.Replace(string(b), "data:\n", "data:\n  padding: "+strings.Repeat("x", pad)+"\n", 1))
		}
		if err := os.WriteFile(filepath.Join(root, e.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	def, err := streams.Parse("scale", fmt.Appendf(nil, "count: %d\nmix: [{fixture: parcel#standard, weight: 1}]\n", count))
	if err != nil {
		t.Fatal(err)
	}
	s, err := streams.Open(def, root, streams.Options{Seed: "seed", Run: "run", Window: time.Unix(1_700_000_000, 0)})
	if err != nil {
		t.Fatal(err)
	}
	return &binding{
		name: "scale", method: http.MethodPost, path: "/parcels/{reference}", service: &rest.Service{Name: "fast", URL: url}, stream: s,
		pathMeta: "path", pathSet: map[string]string{}, querySet: map[string]string{}, headerSet: map[string]string{},
	}
}

// TestRESTLayers measures each layer of a load on its own, on the cores GOMAXPROCS gives it:
// building requests, letting arrivals go, and sending over one connection pool or several, as fast
// as each goes.
//
//	GOMAXPROCS=4 go test -tags scale -run RESTLayers -v ./packs/rest
func TestRESTLayers(t *testing.T) {
	cores := runtime.GOMAXPROCS(0)
	t.Run("build", func(t *testing.T) {
		const count = 400_000
		b := scaleBinding(t, "http://127.0.0.1:1", count, 0)
		for _, n := range []int{1, cores} {
			var next atomic.Int64
			var wg sync.WaitGroup
			begin := time.Now()
			for range n {
				wg.Add(1)
				go func() {
					defer wg.Done()
					const chunk = 512
					for from := next.Add(chunk) - chunk; from < count; from = next.Add(chunk) - chunk {
						for rec, err := range b.stream.Range(from, min(from+chunk, count)) {
							if err == nil {
								_, err = b.request(context.Background(), rec)
							}
							if err != nil {
								t.Error(err)
								return
							}
						}
					}
				}()
			}
			wg.Wait()
			t.Logf("build: %2d of %2d cores: %8.0f requests/s", n, cores, count/time.Since(begin).Seconds())
		}
	})
	t.Run("schedule", func(t *testing.T) {
		for _, rate := range []float64{100_000, 200_000, 400_000, 800_000} {
			res, err := arrival.Run(context.Background(), rate, arrival.Count(int64(rate)*3), func(context.Context, int64) error { return nil },
				arrival.Options{MaxDrift: -1, MaxInFlight: 1 << 40})
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("schedule: %2d cores, %7.0f/s asked: %8.0f/s, drift p99 %s", cores, rate, float64(res.Sent)/res.Elapsed.Seconds(), res.Drift.Quantile(0.99))
		}
	})
	t.Run("send", func(t *testing.T) {
		url := scaleTarget(t)
		for _, pools := range []int{1, cores} {
			for _, conns := range []int{64, 512} {
				clients := make([]*http.Client, pools)
				for i := range clients {
					tr := http.DefaultTransport.(*http.Transport).Clone()
					per := max(conns/pools, 1)
					tr.MaxIdleConns, tr.MaxIdleConnsPerHost, tr.MaxConnsPerHost = 0, per, per
					clients[i] = &http.Client{Transport: tr}
				}
				body := strings.Repeat("x", 140)
				var done atomic.Int64
				var wg sync.WaitGroup
				stop := time.Now().Add(5 * time.Second)
				begin := time.Now()
				for w := range conns {
					wg.Add(1)
					go func() {
						defer wg.Done()
						c := clients[w%pools]
						for time.Now().Before(stop) {
							req, _ := http.NewRequest(http.MethodPost, url+"/parcels/x", strings.NewReader(body))
							req.Header.Set("Content-Type", "application/json")
							resp, err := c.Do(req)
							if err != nil {
								t.Error(err)
								return
							}
							_, _ = io.Copy(io.Discard, resp.Body)
							resp.Body.Close()
							done.Add(1)
						}
					}()
				}
				wg.Wait()
				t.Logf("send: %2d cores, %2d pools, %3d connections: %8.0f requests/s", cores, pools, conns, float64(done.Load())/time.Since(begin).Seconds())
				for _, c := range clients {
					c.CloseIdleConnections()
				}
			}
		}
	})
}

package sbrest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nimbusxr/axx/core"
)

// loaded is the pack's settings, from an axx.yaml's packs.
func loaded(t *testing.T, packs map[string]string) *settings {
	t.Helper()
	cfg := map[string]json.RawMessage{}
	for name, c := range packs {
		cfg[name] = json.RawMessage(c)
	}
	st, err := load(core.NewSuite(core.SuiteOptions{PackConfig: cfg, Interpolate: func(s string) string { return s }}))
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// posts are n requests with a body, ten to a batch.
func posts(n int, url string) iter.Seq2[[]*http.Request, error] {
	return func(yield func([]*http.Request, error) bool) {
		var batch []*http.Request
		for i := range n {
			req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(fmt.Sprint(i)))
			if err != nil {
				yield(nil, err)
				return
			}
			authorize(req)
			if batch = append(batch, req); len(batch) == 10 || i == n-1 {
				if !yield(batch, nil) {
					return
				}
				batch = nil
			}
		}
	}
}

func TestEveryRequestIsSentOnce(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		seen[string(b)]++
		if len(seen)%4 == 0 {
			w.WriteHeader(http.StatusConflict)
		}
	}))
	defer srv.Close()
	// Few enough connections that Windows, whose servers refuse those past a short queue, takes them all
	// when they are opened at once.
	st := loaded(t, map[string]string{"stormbreaker-rest": `{"maxConnections": 64}`})
	res, statuses, err := drive(context.Background(), st, 5000, posts(1000, srv.URL), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1000 {
		t.Errorf("%d different requests arrived of 1000", len(seen))
	}
	for body, n := range seen {
		if n != 1 {
			t.Errorf("request %s arrived %d times", body, n)
		}
	}
	if res.Sent != 1000 || res.Failed != 250 || !maps.Equal(statuses, map[string]int64{"200": 750, "409": 250}) {
		t.Errorf("sent %d, failed %d, %v; the first failure: %s", res.Sent, res.Failed, statuses, res.FirstError)
	}
}

func TestARedirectIsFollowedFromItsAnswer(t *testing.T) {
	var mu sync.Mutex
	got := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		got[r.Method+" "+r.URL.Path+" "+string(b)]++
		mu.Unlock()
		switch r.URL.Path {
		case "/seen":
			http.Redirect(w, r, "/there", http.StatusSeeOther)
		case "/moved":
			http.Redirect(w, r, "/there", http.StatusTemporaryRedirect)
		case "/unmodified":
			w.WriteHeader(http.StatusNotModified)
		case "/loop":
			http.Redirect(w, r, "/loop", http.StatusTemporaryRedirect)
		}
	}))
	defer srv.Close()
	for path, want := range map[string]struct {
		got    map[string]int
		status string
	}{
		"/seen":       {map[string]int{"POST /seen 0": 1, "GET /there ": 1}, "200"},
		"/moved":      {map[string]int{"POST /moved 0": 1, "POST /there 0": 1}, "200"},
		"/unmodified": {map[string]int{"POST /unmodified 0": 1}, "304"},
		"/loop":       {map[string]int{"POST /loop 0": 10}, "error"},
	} {
		clear(got)
		_, statuses, err := drive(context.Background(), loaded(t, nil), 100, posts(1, srv.URL+path), nil)
		if err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(got, want.got) || statuses[want.status] != 1 {
			t.Errorf("%s: the service got %v and the load %v", path, got, statuses)
		}
	}
}

func TestCredentialsInTheServicesURLAreSent(t *testing.T) {
	var as atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		user, password, _ := r.BasicAuth()
		as.Store(user + " " + password)
	}))
	defer srv.Close()
	if _, _, err := drive(context.Background(), loaded(t, nil), 100, posts(1, strings.Replace(srv.URL, "//", "//load:secret@", 1)), nil); err != nil {
		t.Fatal(err)
	}
	if as.Load() != "load secret" {
		t.Errorf("the request came as %v", as.Load())
	}
}

func TestACertificateIsVerifiedUnlessAxxSaysNot(t *testing.T) {
	var proto atomic.Value
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { proto.Store(r.Proto) }))
	srv.EnableHTTP2 = true
	srv.Config.ErrorLog = nil
	srv.StartTLS()
	defer srv.Close()
	res, _, err := drive(context.Background(), loaded(t, nil), 100, posts(1, srv.URL), nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Failed != 1 || !strings.Contains(res.FirstError, "certificate") {
		t.Errorf("a certificate nobody signed: %d failed, %q", res.Failed, res.FirstError)
	}
	res, _, err = drive(context.Background(), loaded(t, map[string]string{"rest": `{"tls": {"verify": false}}`}), 100, posts(1, srv.URL), nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Failed != 0 || proto.Load() != "HTTP/2.0" {
		t.Errorf("with verify: false, %d failed (%s) over %v", res.Failed, res.FirstError, proto.Load())
	}
}

// A slow service's requests wait for a connection, and that wait is latency; the pools share the
// connections out exactly.
func TestPoolsShareTheConnections(t *testing.T) {
	var open, most atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		n := open.Add(1)
		for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
		}
		time.Sleep(50 * time.Millisecond)
		open.Add(-1)
	}))
	defer srv.Close()
	st := loaded(t, map[string]string{Name: `{"maxConnections": 20}`})
	var conns int64
	for _, p := range st.pools {
		conns += p.conns
	}
	if conns != 20 {
		t.Errorf("the pools have %d connections of 20", conns)
	}
	res, _, err := drive(context.Background(), st, 1000, posts(100, srv.URL), nil)
	if err != nil {
		t.Fatal(err)
	}
	if most.Load() > 20 || most.Load() < 15 {
		t.Errorf("%d requests at the service at once, with 20 connections", most.Load())
	}
	if p99 := res.Latency.Quantile(0.99); p99 < 150*time.Millisecond {
		t.Errorf("a p99 of %s leaves out the wait for a connection", p99)
	}
}

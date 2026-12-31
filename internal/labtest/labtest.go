// Package labtest is a stormbreaker lab in one process, for tests: an orchestrator that really
// serves and notifies, and dispatchers that join it.
package labtest

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"io/fs"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nimbusxr/stormbreaker/internal/dispatcher"
	"github.com/nimbusxr/stormbreaker/internal/orchestrator"
	"github.com/nimbusxr/stormbreaker/protocol"
)

// Token is the lab orchestrator's bearer token.
const Token = "lab-token"

// Quiet is a logger that writes nothing.
var Quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// Lab is an orchestrator in a test.
type Lab struct {
	T      testing.TB
	Ctx    context.Context
	URL    string
	Client *protocol.Client

	cfg   orchestrator.Config
	front *Front
	stop  func() // stops the orchestrator that is up; nil when it is down
	// behind is how far the orchestrator's clock is behind.
	behind atomic.Int64
}

// serving is the start of the orchestrator that is up, if one is.
type serving struct {
	handler atomic.Pointer[http.Handler]
	// answering is held by every request it is answering.
	answering sync.RWMutex
}

// Front is an address the orchestrator is reached at, whichever start of it is up. While it is down, or
// the front is cut, a request gets no answer, as from a process that is gone.
type Front struct {
	URL string
	up  *serving
	cut atomic.Bool

	mu     sync.Mutex
	slow   string
	delay  time.Duration
	refuse string
}

// Cut makes the front answer nobody: whoever reaches the orchestrator through it has gone away.
func (f *Front) Cut() { f.cut.Store(true) }

// Slow makes requests whose path contains part wait before they are answered.
func (f *Front) Slow(part string, delay time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.slow, f.delay = part, delay
}

// Refuse makes requests whose path ends in suffix fail, as one a gateway loses, until it is called
// with "".
func (f *Front) Refuse(suffix string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refuse = suffix
}

// Refuse makes the dispatchers' requests, and the lab's own, whose path ends in suffix fail.
func (l *Lab) Refuse(suffix string) { l.front.Refuse(suffix) }

func (f *Front) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	slow, delay, refuse := f.slow, f.delay, f.refuse
	f.mu.Unlock()
	if refuse != "" && strings.HasSuffix(r.URL.Path, refuse) {
		http.Error(w, "refused by the test", http.StatusBadGateway)
		return
	}
	if slow != "" && strings.Contains(r.URL.Path, slow) {
		time.Sleep(delay)
	}
	f.up.answering.RLock()
	defer f.up.answering.RUnlock()
	h := f.up.handler.Load()
	if h == nil || f.cut.Load() {
		panic(http.ErrAbortHandler)
	}
	// Held until it is whole: an orchestrator that goes down while it answers has not answered,
	// whatever it wrote to its store.
	rec := httptest.NewRecorder()
	(*h).ServeHTTP(rec, r)
	if f.up.handler.Load() != h || f.cut.Load() {
		panic(http.ErrAbortHandler)
	}
	for k, v := range rec.Header() {
		w.Header()[k] = v
	}
	w.WriteHeader(rec.Code)
	_, _ = w.Write(rec.Body.Bytes())
}

// New starts an orchestrator for the test, stopped when it ends. Each tune adjusts its
// configuration first.
func New(t testing.TB, tune ...func(*orchestrator.Config)) *Lab {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cfg := orchestrator.Config{
		DB: filepath.Join(t.TempDir(), "orchestrator.db"), Token: Token, FanoutInterval: 20 * time.Millisecond,
		RetryBase: 50 * time.Millisecond, RetryMax: 200 * time.Millisecond,
	}
	for _, f := range tune {
		f(&cfg)
	}
	l := &Lab{T: t, Ctx: ctx, cfg: cfg}
	l.front = l.newFront(&serving{})
	l.URL, l.Client = l.front.URL, protocol.NewClient(l.front.URL, Token)
	// The first start is of an orchestrator that has been up a while: one that issues run records
	// takes no new runs for a lease after it starts.
	l.behind.Store(int64(max(cfg.Lease, 30*time.Second)))
	l.Up()
	l.behind.Store(0)
	t.Cleanup(func() {
		cancel()
		l.Down()
	})
	return l
}

func (l *Lab) newFront(up *serving) *Front {
	f := &Front{up: up}
	srv := httptest.NewUnstartedServer(f)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.Start()
	l.T.Cleanup(srv.Close)
	f.URL = srv.URL
	return f
}

// Front is another address of the orchestrator, to cut on its own.
func (l *Lab) Front() *Front { return l.newFront(l.front.up) }

// Up starts the orchestrator on its store as it is.
func (l *Lab) Up() {
	l.T.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	o, err := orchestrator.Open(ctx, l.cfg, orchestrator.WithLogger(Quiet),
		orchestrator.WithClock(func() time.Time { return time.Now().Add(-time.Duration(l.behind.Load())) }))
	if err != nil {
		cancel()
		l.T.Fatal(err)
	}
	h := o.Handler()
	l.front.up.handler.Store(&h)
	done := make(chan struct{})
	go func() {
		defer close(done)
		o.Serve(ctx)
	}()
	l.stop = func() {
		cancel()
		<-done
		o.Close()
	}
}

// Down stops the orchestrator. Requests get no answer, those under way included, until it is Up.
func (l *Lab) Down() {
	l.front.up.handler.Store(nil)
	// Those under way end before its database closes, as when it is told to stop.
	l.front.up.answering.Lock()
	l.front.up.answering.Unlock() //nolint:staticcheck // only to wait for them
	if l.stop != nil {
		l.stop()
		l.stop = nil
	}
}

// Lose deletes the orchestrator's store, as a pod's disk goes with the pod. It has to be down.
func (l *Lab) Lose() {
	l.T.Helper()
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(l.cfg.DB + suffix); err != nil && !errors.Is(err, fs.ErrNotExist) {
			l.T.Fatal(err)
		}
	}
}

// Save copies the store as it is now, up or down, to file.
func (l *Lab) Save(file string) {
	l.T.Helper()
	db, err := sql.Open("sqlite", "file:"+l.cfg.DB+"?_pragma=busy_timeout(10000)")
	if err != nil {
		l.T.Fatal(err)
	}
	defer db.Close()
	_ = os.Remove(file)
	if _, err := db.ExecContext(l.Ctx, `vacuum into ?`, file); err != nil {
		l.T.Fatal(err)
	}
}

// Load puts a saved copy in the store's place. The orchestrator has to be down.
func (l *Lab) Load(file string) {
	l.T.Helper()
	l.Lose()
	b, err := os.ReadFile(file)
	if err == nil {
		err = os.WriteFile(l.cfg.DB, b, 0o600)
	}
	if err != nil {
		l.T.Fatal(err)
	}
}

// Start runs a dispatcher instance in the lab, joined to groups, and waits until it has joined. stop
// stops it before the test ends.
func (l *Lab) Start(name, instance string, groups []string, hooks dispatcher.Hooks) (stop func()) {
	l.T.Helper()
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	l.T.Cleanup(srv.Close)
	d, err := dispatcher.New(dispatcher.Config{
		Name: name, Instance: instance, Team: "team-" + name, CallbackURL: srv.URL + "/events",
		Orchestrator: l.URL, Token: Token, Groups: groups, Reassert: 100 * time.Millisecond, Logger: Quiet,
	}, hooks)
	if err != nil {
		l.T.Fatal(err)
	}
	mux.Handle("/", d.Handler())
	ctx, cancel := context.WithCancel(l.Ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.Run(ctx)
	}()
	stop = func() {
		cancel()
		<-done
		srv.Close()
	}
	l.T.Cleanup(stop)
	l.Eventually("dispatcher "+name+" to join "+groups0(groups), func() bool {
		gs, err := l.Client.Groups(l.Ctx)
		if err != nil {
			return false
		}
		for _, g := range groups {
			found := false
			for _, have := range gs {
				if have.Name == g && slices.Contains(have.Dispatchers, name) {
					found = true
				}
			}
			if !found {
				return false
			}
		}
		ds, err := l.Client.Dispatchers(l.Ctx)
		if err != nil {
			return false
		}
		return slices.ContainsFunc(ds, func(d protocol.Dispatcher) bool { return d.Name == name && d.Instance == instance })
	})
	return stop
}

func groups0(gs []string) string {
	if len(gs) == 0 {
		return "no group"
	}
	return gs[0]
}

// Eventually polls ok until it holds, failing the test after ten seconds.
func (l *Lab) Eventually(what string, ok func() bool) {
	l.T.Helper()
	l.Within(10*time.Second, what, ok)
}

// Within waits until ok, failing the test after a while.
func (l *Lab) Within(patience time.Duration, what string, ok func() bool) {
	l.T.Helper()
	deadline := time.Now().Add(patience)
	for !ok() {
		if time.Now().After(deadline) {
			l.T.Fatalf("waited for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Await polls a run until ok, failing the test, with the run's journal, after ten seconds.
func (l *Lab) Await(runID, what string, ok func(*protocol.Run) bool) *protocol.Run {
	l.T.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		run, err := l.Client.Run(l.Ctx, runID)
		if err != nil {
			l.T.Fatal(err)
		}
		if ok(run) {
			return run
		}
		if time.Now().After(deadline) {
			j, _ := l.Client.Journal(l.Ctx, runID)
			l.T.Fatalf("waited for %s; the run is %+v\n%s", what, run, j)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

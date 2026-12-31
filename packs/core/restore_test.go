package sbcore

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nimbusxr/stormbreaker/internal/dispatcher"
	"github.com/nimbusxr/stormbreaker/internal/labtest"
	"github.com/nimbusxr/stormbreaker/internal/orchestrator"
	"github.com/nimbusxr/stormbreaker/protocol"
)

// recordKey turns run records on.
func recordKey(c *orchestrator.Config) {
	c.RecordKey = strings.Repeat("a key of the lab's own ", 3)
	c.Lease = 6 * time.Second // a slow machine takes seconds to renew one, with all of these at once
}

// The points of a run its orchestrator can lose its store at, in order.
var points = []string{"opened", "bound", "declaring", "prepared", "traffic", "traffic-complete", "cleaning", "cleaned"}

// world is two teams' stores, their dispatchers' hooks, and where the test loses the orchestrator's
// storage. Its teams are the lab's: the parcels team keeps the parcels the suite registers, and the
// tracking team writes a record for each. What the hooks have done is in the footprint only.
type world struct {
	mu     sync.Mutex
	stores map[string]map[string]bool
	over   bool // the suite went away
	reach  func(point string)
}

// create is a request the parcels service takes: it keeps the parcel, and tracking records it. A
// suite that went away sends none.
func (w *world) create(ids ...string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.over {
		return
	}
	for _, id := range ids {
		w.stores["parcels-db"][id] = true
		w.stores["tracking-db"]["TRK-"+id] = true
	}
}

func (w *world) left() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []string
	for store, ids := range w.stores {
		for id := range ids {
			out = append(out, store+":"+id)
		}
	}
	slices.Sort(out)
	return out
}

// team is the hooks of the team that keeps store: from what `from` claims, it declares own(id). The
// parcels team's prepare writes each parcel before it declares it, as the lab's does.
func (w *world) team(name, from, store string, own func(string) string) dispatcher.Hooks {
	return dispatcher.Hooks{
		Prepare: func(ctx context.Context, run *protocol.Run, fp dispatcher.Footprint, declare dispatcher.Report) error {
			n := 0
			for c, err := range fp(ctx, protocol.FootprintFilter{Dispatchers: []string{from}}) {
				if err != nil {
					return err
				}
				if name == "parcels" {
					w.mu.Lock()
					w.stores[store][own(c.Identity)] = true
					w.mu.Unlock()
				}
				if err := declare(protocol.FootprintEntry{Store: store, Locator: "all", Identities: []string{own(c.Identity)}}); err != nil {
					return err
				}
				if n++; n == 10 && name == "parcels" {
					w.reach("declaring")
				}
			}
			return nil
		},
		Cleanup: func(ctx context.Context, run *protocol.Run, fp dispatcher.Footprint, report dispatcher.Report) (bool, error) {
			open := map[string]bool{}
			for c, err := range fp(ctx, protocol.FootprintFilter{Dispatchers: []string{name}, Store: store}) {
				if err != nil {
					return false, err
				}
				open[c.Identity] = c.Resolution == protocol.ResolutionExpected
			}
			maps.DeleteFunc(open, func(_ string, o bool) bool { return !o })
			ids := slices.Sorted(maps.Keys(open))
			half := len(ids) / 2
			for i, part := range [][]string{ids[:half], ids[half:]} {
				w.mu.Lock()
				for _, id := range part {
					delete(w.stores[store], id)
				}
				w.mu.Unlock()
				if err := report(protocol.FootprintEntry{Store: store, Locator: "all", Identities: part, Resolution: protocol.ResolutionRemovedVerified}); err != nil {
					return false, err
				}
				if name == "tracking" && i == 0 {
					w.reach("cleaning")
				}
			}
			if name == "tracking" {
				w.reach("cleaned")
			}
			return true, nil
		},
	}
}

func fixturesOf(t *testing.T, count int) string {
	t.Helper()
	root := t.TempDir()
	for name, body := range map[string]string{
		"parcel.factory.yaml":           "factory:\n  family: json\nidentity:\n  - path: reference\n    format: uuid-name-based\n",
		"parcel.prototype.yaml":         "data:\n  country: DE\n  serviceLevel: STANDARD\n",
		"shop/standard.fixture.yaml":    "factory: parcel\ndata:\n  sender: kestrel-books\n",
		"streams/parcels.stream.yaml":   fmt.Sprintf("count: %d\nmix: [{fixture: parcel#standard, weight: 1}]\n", count),
		"streams/unrelated.stream.yaml": "count: 1\nmix: [{fixture: parcel#standard, weight: 1}]\n",
	} {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// TestALostStoreLeavesNothingBehind loses the orchestrator's store at every point of a run: all of
// it, or back to a copy from the point before, or not at all (a restart). The run's suite lives
// through it, or goes away at the same moment, and one of its dispatchers may restart then too. It
// passes only if the teams' stores end up empty, and if no other run got in between.
func TestALostStoreLeavesNothingBehind(t *testing.T) {
	gone := suitesGone(t)
	for _, at := range points {
		for _, store := range []string{"lost", "older", "kept"} {
			for _, suite := range []string{"alive", "gone"} {
				for _, tracking := range []string{"up", "restarted"} {
					t.Run(strings.Join([]string{at, "store " + store, "suite " + suite, "tracking " + tracking}, "/"), func(t *testing.T) {
						t.Parallel()
						loseAt(t, at, 0, store, suite == "gone", tracking == "restarted", gone)
					})
				}
			}
		}
	}
}

// TestAStoreLostAtAnyMomentLeavesNothingBehind loses it at moments nobody chose, for what the points
// above have no name for.
func TestAStoreLostAtAnyMomentLeavesNothingBehind(t *testing.T) {
	gone := suitesGone(t)
	stores := []string{"lost", "older"}
	for i := range 32 {
		after := time.Duration(rand.Int64N(int64(600 * time.Millisecond))) // about as long as the run takes
		store, leaves, restart := stores[i%2], i/2%2 == 0, i/4%2 == 0
		t.Run(fmt.Sprintf("store %s/suite gone %t/tracking restarted %t/after %s", store, leaves, restart, after), func(t *testing.T) {
			t.Parallel()
			loseAt(t, "", after, store, leaves, restart, gone)
		})
	}
}

// suitesGone holds the scenarios of suites that went away until they have given up, which the tests of
// what they left behind need not wait for, and has every suite wait less for its orchestrator.
func suitesGone(t *testing.T) *sync.WaitGroup {
	old := restartPatience
	restartPatience = 5 * time.Second
	t.Cleanup(func() { restartPatience = old })
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	return &wg
}

// loseAt loses the store when the run gets to the point at, or, where that is "", a while after it
// opened.
func loseAt(t *testing.T, at string, after time.Duration, store string, gone, restart bool, suites *sync.WaitGroup) {
	lab := labtest.New(t, recordKey)
	groups := []string{"delivery"}
	w := &world{stores: map[string]map[string]bool{"parcels-db": {}, "tracking-db": {}}}
	hit := false
	w.reach = func(string) {}
	tracking := w.team("tracking", "parcels", "tracking-db", func(id string) string { return "TRK-" + id })
	stopTracking := lab.Start("tracking", "shared", groups, tracking)
	lab.Start("parcels", "east", groups, w.team("parcels", protocol.Suite, "parcels-db", func(id string) string { return id }))

	st := suiteWith(t, Config{URL: "", Token: labtest.Token, Readiness: "20s", Close: "20s", Progress: "100ms", Fixtures: fixturesOf(t, 200), Records: t.TempDir()})
	suiteFront := lab.Front()
	settings, err := load(st)
	if err != nil {
		t.Fatal(err)
	}
	settings.url, settings.heartbeat, settings.poll = suiteFront.URL, 100*time.Millisecond, 20*time.Millisecond

	if at == "declaring" {
		// The dispatchers prepare while the suite is still declaring, as they do for a large stream.
		suiteFront.Slow("/source", 300*time.Millisecond)
	}
	copyFile := filepath.Join(t.TempDir(), "older.db")
	lab.Save(copyFile)
	var runID atomic.Value
	contender := make(chan string, 1)
	restarted := make(chan struct{})
	lost := make(chan struct{})
	var reaching sync.Mutex
	last := ""
	lose := func() {
		hit = true
		defer close(lost) // whatever fails meanwhile, the test goes on to say so
		if gone {
			w.mu.Lock()
			suiteFront.Cut()
			w.over = true
			w.mu.Unlock()
		}
		lab.Down()
		switch store {
		case "lost":
			lab.Lose()
		case "older":
			lab.Load(copyFile)
		}
		lab.Up()
		go func() {
			defer close(restarted)
			if restart {
				stopTracking()
				lab.Start("tracking", "shared", groups, tracking)
			}
		}()
		// Another suite tries to get in from the first moment.
		go func() {
			for lab.Ctx.Err() == nil {
				if run, err := lab.Client.OpenRun(lab.Ctx, protocol.OpenRun{Initiator: "another suite", Group: "delivery"}); err == nil {
					contender <- run.ID
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}
	// reach loses the store when the run gets to the point; until then it keeps a copy of it at each.
	w.mu.Lock()
	w.reach = func(point string) {
		reaching.Lock()
		defer reaching.Unlock()
		switch {
		case hit:
		case point == at:
			lose()
		case point != last:
			lab.Save(copyFile)
			last = point
			if at == "" && point == "opened" {
				time.AfterFunc(after, func() {
					reaching.Lock()
					defer reaching.Unlock()
					lose()
				})
			}
		}
	}
	w.mu.Unlock()

	sk := &sink{}
	sc := scenario(st, sk, "@stormbreaker-group/delivery", "@stormbreaker-requires/tracking,parcels")
	ran := make(chan [2]error, 1)
	suites.Add(1)
	go func() {
		defer suites.Done()
		scenarioErr := func() error {
			if err := hook(t, "stormbreaker.run.open")(sc); err != nil {
				return err
			}
			r, _ := Current(sc)
			runID.Store(r.ID())
			w.reach("opened")
			if err := r.DeclareObserved(sc.Context(), "parcels", "/parcels", []string{"hand-1", "hand-2"}); err != nil {
				return err
			}
			s, err := r.Bind(sc.Context(), "parcels", "parcels", "/parcels")
			if err != nil {
				return err
			}
			w.reach("bound")
			if err := r.Ready(sc.Context()); err != nil {
				return err
			}
			w.reach("prepared")
			w.create("hand-1", "hand-2")
			n := 0
			for rec, err := range s.All() {
				if err != nil {
					return err
				}
				w.create(rec.Identity())
				if n++; n == 100 {
					w.reach("traffic")
				}
			}
			if err := r.publish(sc.Context(), protocol.EventTrafficComplete); err != nil {
				return err
			}
			w.reach("traffic-complete")
			return nil
		}()
		sc.SetStatus("passed")
		ran <- [2]error{scenarioErr, sc.Close()}
	}()
	ended := false // the suite saw its run close
	if gone {
		select {
		case <-lost:
		case errs := <-ran:
			if at != "" {
				t.Fatalf("the run never got to %q: %v", at, errs)
			}
		}
	} else {
		if errs := <-ran; errors.Join(errs[:]...) != nil {
			id, _ := runID.Load().(string)
			j, _ := lab.Client.Journal(lab.Ctx, id)
			t.Fatalf("the scenario: %v\n%s\n%s", errs, strings.Join(sk.logs, "\n"), j)
		}
		ended = true
	}
	<-lost
	<-restarted
	id := runID.Load().(string)
	tell := func() string { j, _ := lab.Client.Journal(lab.Ctx, id); return j }
	deadline := time.Now().Add(20 * time.Second)
	for {
		run, err := lab.Client.Run(lab.Ctx, id)
		if err == nil && run.Done() {
			if run.Unfinished {
				t.Errorf("the run closed unfinished\n%s", tell())
			}
			break
		}
		if protocol.StatusOf(err) == http.StatusNotFound && (gone || ended) {
			// Its suite went away before any dispatcher had begun to prepare, or saw it close. Once
			// others may open again nobody will bring it back, and it must have left nothing.
			select {
			case <-contender:
				if left := w.left(); len(left) > 0 {
					t.Errorf("the run is gone, and %d records are still there: %v ...", len(left), left[:min(3, len(left))])
				}
				return
			default:
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the run did not close: %+v, %v; still there: %v\n%s", run, err, w.left(), tell())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if left := w.left(); len(left) > 0 {
		t.Errorf("%d records are still there: %v ...\n%s", len(left), left[:min(3, len(left))], tell())
	}
	select {
	case other := <-contender:
		a, _ := lab.Client.Run(lab.Ctx, id)
		b, _ := lab.Client.Run(lab.Ctx, other)
		if b.OpenedAt.Before(*a.ClosedAt) {
			t.Errorf("another run opened at %s, before this one closed at %s\n%s", b.OpenedAt, a.ClosedAt, tell())
		}
	case <-time.After(10 * time.Second):
		t.Error("no other run could open after this one closed")
	}
}

// Saying everything again can take longer than the run's lease: the suite keeps the lease meanwhile.
func TestALiveSuiteKeepsItsLeaseWhileItSaysEverythingAgain(t *testing.T) {
	t.Parallel()
	lab := labtest.New(t, recordKey, func(c *orchestrator.Config) { c.Lease = 4 * time.Second })
	lab.Start("parcels", "east", []string{"delivery"}, dispatcher.Hooks{})
	front := lab.Front()
	st := suiteWith(t, Config{Token: labtest.Token, Readiness: "10s", Close: "10s", Records: t.TempDir()})
	settings, err := load(st)
	if err != nil {
		t.Fatal(err)
	}
	settings.url, settings.heartbeat = front.URL, 100*time.Millisecond
	sc := scenario(st, &sink{}, "@stormbreaker-group/delivery")
	if err := hook(t, "stormbreaker.run.open")(sc); err != nil {
		t.Fatal(err)
	}
	r, _ := Current(sc)
	for i := range 40 {
		if err := r.DeclareObserved(sc.Context(), "parcels", "/parcels", []string{fmt.Sprintf("by-hand-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	lab.Down()
	lab.Lose()
	front.Slow("/footprint/", 150*time.Millisecond) // six seconds for the forty of them
	lab.Up()
	if err := r.Ready(sc.Context()); err != nil {
		t.Fatal(err)
	}
	run, err := lab.Client.Run(lab.Ctx, r.ID())
	if err != nil || run.Abandoned || run.Claims != 40 {
		t.Errorf("after saying it all again: %+v, %v", run, err)
	}
	sc.SetStatus("passed")
	if err := sc.Close(); err != nil {
		t.Error(err)
	}
}

// What a prepare hook writes somebody has to be able to answer for: it is not called, and sees no
// identity, before its dispatcher holds the record that covers it.
func TestNothingIsPreparedBeforeItsRecordIsHeld(t *testing.T) {
	t.Parallel()
	lab := labtest.New(t, recordKey)
	var seen atomic.Int64
	lab.Start("parcels", "east", []string{"delivery"}, dispatcher.Hooks{Prepare: func(ctx context.Context, _ *protocol.Run, fp dispatcher.Footprint, _ dispatcher.Report) error {
		for _, err := range fp(ctx, protocol.FootprintFilter{}) {
			if err != nil {
				return err
			}
			seen.Add(1)
		}
		return nil
	}})
	st := suiteWith(t, Config{URL: lab.Front().URL, Token: labtest.Token, Readiness: "10s", Close: "10s", Records: t.TempDir()})
	lab.Refuse("/record")
	sc := scenario(st, &sink{}, "@stormbreaker-group/delivery", "@stormbreaker-requires/parcels")
	if err := hook(t, "stormbreaker.run.open")(sc); err != nil {
		t.Fatal(err)
	}
	r, _ := Current(sc)
	if err := r.DeclareObserved(sc.Context(), "parcels", "/parcels", []string{"by-hand"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	if n := seen.Load(); n != 0 {
		t.Errorf("the hook saw %d identities its dispatcher holds no record of", n)
	}
	if run, err := r.View(sc.Context()); err != nil || run.Gate.Open {
		t.Errorf("the gate is open with no record held: %+v, %v", run, err)
	}
	lab.Refuse("")
	if err := r.Ready(sc.Context()); err != nil {
		t.Fatal(err)
	}
	if seen.Load() == 0 {
		t.Error("the hook never saw the identity")
	}
	sc.SetStatus("passed")
	if err := sc.Close(); err != nil {
		t.Error(err)
	}
}

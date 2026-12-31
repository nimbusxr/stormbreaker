package sbcore

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nimbusxr/axx/core"
	"github.com/nimbusxr/axx/fixtures"

	"github.com/nimbusxr/stormbreaker/internal/labtest"
	"github.com/nimbusxr/stormbreaker/internal/orchestrator"
	"github.com/nimbusxr/stormbreaker/protocol"
	"github.com/nimbusxr/stormbreaker/streams"
)

// moved is whether a later version of the project makes other identities.
var moved atomic.Bool

// parcelID is a project's own fixture function, which the orchestrator does not have.
type parcelID struct{}

func (parcelID) Name() string    { return "parcelId" }
func (parcelID) Version() string { return "1" }
func (parcelID) Recorded() bool  { return false }
func (parcelID) Apply(_ []string, sc *fixtures.InstanceScope) (string, error) {
	sum := sha256.Sum256(fmt.Append(nil, sc.Material("parcel"), moved.Load()))
	return hex.EncodeToString(sum[:20]), nil
}

func init() { streams.Register(parcelID{}) }

// projectOf is a project whose parcels stream, of count parcels, has their references from its own
// function.
func projectOf(t *testing.T, count int) string {
	t.Helper()
	root := fixturesOf(t, count)
	for name, body := range map[string]string{
		"parcel.factory.yaml":   "factory:\n  family: json\nidentity:\n  - path: reference\n",
		"parcel.prototype.yaml": "data:\n  country: DE\n  reference: ${ parcelId() }\n",
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// restoreWith runs `axx stormbreaker restore` in the project at root.
func restoreWith(t *testing.T, url, root string, args ...string) (string, error) {
	t.Helper()
	section, _ := json.Marshal(Config{URL: url, Token: labtest.Token, Fixtures: root})
	var out bytes.Buffer
	err := commands()[0].Commands[0].Run(&core.CommandCall{
		Context: t.Context(), Args: args, Stderr: io.Discard, Logger: labtest.Quiet, ProjectDir: root,
		Settings: func(v any) error { return json.Unmarshal(section, v) },
		Emit:     func(_ any, human func(io.Writer) error) error { return human(&out) },
	})
	return out.String(), err
}

// send is the run's traffic: every parcel of the stream reaches both teams.
func send(t *testing.T, w *world, s *streams.Stream) {
	t.Helper()
	if _, err := s.Identities(DeclareBatch, func(ids []string) error { w.create(ids...); return nil }); err != nil {
		t.Fatal(err)
	}
}

// The orchestrator and the suite go away in the middle of a run whose stream only its project can
// generate, and which is too large for the run's record: what the record holds is cleaned up at once,
// and the rest once the project has declared it again.
func TestAProjectBringsBackTheStreamOnlyItCanGenerate(t *testing.T) {
	const count = 26_000 // the record holds the first report of them, and not the second
	for _, by := range []string{"its id", "its record"} {
		t.Run(by, func(t *testing.T) {
			lab := labtest.New(t, recordKey)
			groups := []string{"delivery"}
			w := &world{stores: map[string]map[string]bool{"parcels-db": {}, "tracking-db": {}}}
			w.reach = func(string) {}
			stopTracking := lab.Start("tracking", "shared", groups, w.team("tracking", "parcels", "tracking-db", func(id string) string { return "TRK-" + id }))
			parcels := w.team("parcels", protocol.Suite, "parcels-db", func(id string) string { return id })
			stopParcels := lab.Start("parcels", "east", groups, parcels)

			root, records := projectOf(t, count), t.TempDir()
			st := suiteWith(t, Config{Token: labtest.Token, Readiness: "60s", Fixtures: root, Records: records})
			front := lab.Front()
			settings, err := load(st)
			if err != nil {
				t.Fatal(err)
			}
			settings.url, settings.heartbeat = front.URL, 100*time.Millisecond
			sk := &sink{}
			sc := scenario(st, sk, "@stormbreaker-group/delivery", "@stormbreaker-requires/tracking,parcels")
			if err := hook(t, "stormbreaker.run.open")(sc); err != nil {
				t.Fatal(err)
			}
			r, _ := Current(sc)
			parcelsOf, err := r.Bind(sc.Context(), "parcels", "parcels", "/parcels")
			if err != nil {
				t.Fatal(err)
			}
			if logs := strings.Join(sk.logs, "\n"); !strings.Contains(logs, "parcelId") || !strings.Contains(logs, "axx stormbreaker restore "+r.ID()) {
				t.Errorf("the suite does not say what only it can generate:\n%s", logs)
			}
			if err := r.Ready(sc.Context()); err != nil {
				t.Fatal(err)
			}
			send(t, w, parcelsOf)
			if n := len(w.left()); n != 2*count {
				t.Fatalf("the teams have %d records of %d parcels", n, count)
			}

			r.stop()
			r.beats.Wait()
			front.Cut()
			lab.Down()
			lab.Lose()
			names := r.ID()
			if by == "its record" { // every dispatcher went away too: nobody else has it
				stopTracking()
				stopParcels()
			}
			lab.Up()
			if by == "its record" {
				lab.Start("tracking", "shared", groups, w.team("tracking", "parcels", "tracking-db", func(id string) string { return "TRK-" + id }))
				lab.Start("parcels", "east", groups, parcels)
				names = filepath.Join(records, r.ID()+recordSuffix)
			} else {
				lab.Within(2*time.Minute, "what the record holds to be cleaned up", func() bool {
					run, err := lab.Client.Run(lab.Ctx, r.ID())
					return err == nil && run.State == protocol.StateCleanup && !run.Restoring && len(run.Missing) == 1 && len(w.left()) < 2*count
				})
				if len(w.left()) == 0 {
					t.Fatal("everything came back with the record: this tests nothing")
				}
			}

			// A project that has changed since declares nothing.
			moved.Store(true)
			if out, err := restoreWith(t, lab.URL, root, names); err == nil || !strings.Contains(err.Error(), "a Go function they call has changed") {
				t.Errorf("with another version of the function: %s, %v", out, err)
			}
			moved.Store(false)
			if out, err := restoreWith(t, lab.URL, projectOf(t, count+1), r.ID()); err == nil || !strings.Contains(err.Error(), "at the commit the suite ran at") {
				t.Errorf("with another definition: %s, %v", out, err)
			}
			if run, err := lab.Client.Run(lab.Ctx, r.ID()); err != nil || run.State == protocol.StateClosed || len(run.Missing) != 1 {
				t.Fatalf("after two refusals the run is %+v, %v", run, err)
			}

			out, err := restoreWith(t, lab.URL, root, names)
			if err != nil || !strings.Contains(out, fmt.Sprintf("%d identities", count)) {
				t.Fatalf("restore: %q, %v", out, err)
			}
			var run *protocol.Run
			lab.Within(2*time.Minute, "the run to close", func() bool {
				run, err = lab.Client.Run(lab.Ctx, r.ID())
				return err == nil && run.State == protocol.StateClosed
			})
			if left := w.left(); len(left) != 0 || run.Unfinished {
				j, _ := lab.Client.Journal(lab.Ctx, r.ID())
				t.Errorf("%d records are left (%s, ...), and the run is unfinished: %t\n%s", len(left), strings.Join(left[:min(3, len(left))], ", "), run.Unfinished, j)
			}
			if out, err := restoreWith(t, lab.URL, root, r.ID()); err != nil || !strings.Contains(out, "closed") {
				t.Errorf("once more: %q, %v", out, err)
			}
		})
	}
}

func TestRestoreSaysWhatItWasNotGiven(t *testing.T) {
	t.Parallel()
	lab := labtest.New(t, recordKey)
	not := filepath.Join(t.TempDir(), "run-1.record.json")
	if err := os.WriteFile(not, []byte(`{"runId": "run-1"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for arg, want := range map[string]string{"run-of-nobody": "give it the record", not: "is not a run's record"} {
		if _, err := restoreWith(t, lab.URL, t.TempDir(), arg); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", arg, err, want)
		}
	}
}

// A dispatcher that was away longer than the others waited for it still cleans up when it is back.
func TestADispatcherThatComesBackLateStillCleansUp(t *testing.T) {
	t.Parallel()
	lab := labtest.New(t, recordKey, func(c *orchestrator.Config) { c.ReadinessTimeout = 10 * time.Second })
	groups := []string{"delivery"}
	w := &world{stores: map[string]map[string]bool{"parcels-db": {}, "tracking-db": {}}}
	w.reach = func(string) {}
	tracking := w.team("tracking", "parcels", "tracking-db", func(id string) string { return "TRK-" + id })
	stopTracking := lab.Start("tracking", "shared", groups, tracking)
	lab.Start("parcels", "east", groups, w.team("parcels", protocol.Suite, "parcels-db", func(id string) string { return id }))
	st := suiteWith(t, Config{Token: labtest.Token, Readiness: "20s", Fixtures: fixturesOf(t, 200), Records: t.TempDir()})
	front := lab.Front()
	settings, err := load(st)
	if err != nil {
		t.Fatal(err)
	}
	settings.url, settings.heartbeat = front.URL, 100*time.Millisecond
	sc := scenario(st, &sink{}, "@stormbreaker-group/delivery", "@stormbreaker-requires/tracking,parcels")
	if err := hook(t, "stormbreaker.run.open")(sc); err != nil {
		t.Fatal(err)
	}
	r, _ := Current(sc)
	parcelsOf, err := r.Bind(sc.Context(), "parcels", "parcels", "/parcels")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Ready(sc.Context()); err != nil {
		t.Fatal(err)
	}
	send(t, w, parcelsOf)
	r.stop()
	r.beats.Wait()
	front.Cut()
	stopTracking()
	lab.Down()
	lab.Lose()
	lab.Up()

	lab.Within(time.Minute, "parcels to clean up without tracking", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return len(w.stores["parcels-db"]) == 0
	})
	time.Sleep(time.Second)
	run, err := lab.Client.Run(lab.Ctx, r.ID())
	if err != nil || run.State != protocol.StateCleanup || len(w.left()) != 200 {
		t.Fatalf("with tracking away, %d records are left and the run is %+v, %v", len(w.left()), run, err)
	}
	lab.Start("tracking", "shared", groups, tracking)
	lab.Within(time.Minute, "the run to close", func() bool {
		run, err = lab.Client.Run(lab.Ctx, r.ID())
		return err == nil && run.State == protocol.StateClosed
	})
	if left := w.left(); len(left) != 0 || run.Unfinished {
		j, _ := lab.Client.Journal(lab.Ctx, r.ID())
		t.Errorf("%d records are left (%s, ...), and the run is unfinished: %t\n%s", len(left), strings.Join(left[:min(3, len(left))], ", "), run.Unfinished, j)
	}
}

// A run closes without a dispatcher that is away, and is cleaned up once it is back.
func TestADispatcherBackAfterTheRunClosedCleansUp(t *testing.T) {
	t.Parallel()
	lab := labtest.New(t, func(c *orchestrator.Config) { c.Lease = 3 * time.Second })
	groups := []string{"delivery"}
	w := &world{stores: map[string]map[string]bool{"parcels-db": {}, "tracking-db": {}}}
	w.reach = func(string) {}
	tracking := w.team("tracking", "parcels", "tracking-db", func(id string) string { return "TRK-" + id })
	stopTracking := lab.Start("tracking", "shared", groups, tracking)
	lab.Start("parcels", "east", groups, w.team("parcels", protocol.Suite, "parcels-db", func(id string) string { return id }))
	st := suiteWith(t, Config{URL: lab.URL, Token: labtest.Token, Readiness: "20s", Fixtures: fixturesOf(t, 200)})
	settings, err := load(st)
	if err != nil {
		t.Fatal(err)
	}
	settings.heartbeat = 100 * time.Millisecond
	sc := scenario(st, &sink{}, "@stormbreaker-group/delivery", "@stormbreaker-requires/tracking,parcels")
	if err := hook(t, "stormbreaker.run.open")(sc); err != nil {
		t.Fatal(err)
	}
	r, _ := Current(sc)
	parcelsOf, err := r.Bind(sc.Context(), "parcels", "parcels", "/parcels")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Ready(sc.Context()); err != nil {
		t.Fatal(err)
	}
	send(t, w, parcelsOf)
	stopTracking()
	sc.SetStatus("passed")
	if err := sc.Close(); err == nil || !strings.Contains(err.Error(), "tracking/shared unreachable") {
		t.Errorf("closing with a dispatcher away: %v", err)
	}
	run, err := lab.Client.Run(lab.Ctx, r.ID())
	if err != nil || run.State != protocol.StateClosed || len(w.left()) != 200 {
		t.Fatalf("with tracking away, %d records are left and the run is %+v, %v", len(w.left()), run, err)
	}

	lab.Start("tracking", "shared", groups, tracking)
	lab.Within(time.Minute, "tracking to clean up and the run to close again", func() bool {
		run, err = lab.Client.Run(lab.Ctx, r.ID())
		return err == nil && run.Done() && len(w.left()) == 0
	})
	// Nothing is left, so its identities have no more use.
	for _, err := range lab.Client.Footprint(lab.Ctx, r.ID(), protocol.FootprintFilter{}) {
		if protocol.StatusOf(err) != http.StatusGone {
			t.Errorf("reading its identities: %v", err)
		}
		break
	}
}

// The same after the storage was lost too: what the dispatcher declared went with it, so it declares
// that again before it cleans up, however long ago the run closed.
func TestADispatcherBackAfterARestoredRunClosedCleansUp(t *testing.T) {
	t.Parallel()
	lab := labtest.New(t, recordKey, func(c *orchestrator.Config) {
		c.ReadinessTimeout, c.CleanupHold, c.CleanupDeadline = time.Second, time.Second, 6*time.Second
	})
	groups := []string{"delivery"}
	w := &world{stores: map[string]map[string]bool{"parcels-db": {}, "tracking-db": {}}}
	w.reach = func(string) {}
	tracking := w.team("tracking", "parcels", "tracking-db", func(id string) string { return "TRK-" + id })
	stopTracking := lab.Start("tracking", "shared", groups, tracking)
	lab.Start("parcels", "east", groups, w.team("parcels", protocol.Suite, "parcels-db", func(id string) string { return id }))
	st := suiteWith(t, Config{Token: labtest.Token, Readiness: "20s", Fixtures: fixturesOf(t, 200), Records: t.TempDir()})
	front := lab.Front()
	settings, err := load(st)
	if err != nil {
		t.Fatal(err)
	}
	settings.url, settings.heartbeat = front.URL, 100*time.Millisecond
	sc := scenario(st, &sink{}, "@stormbreaker-group/delivery", "@stormbreaker-requires/tracking,parcels")
	if err := hook(t, "stormbreaker.run.open")(sc); err != nil {
		t.Fatal(err)
	}
	r, _ := Current(sc)
	parcelsOf, err := r.Bind(sc.Context(), "parcels", "parcels", "/parcels")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Ready(sc.Context()); err != nil {
		t.Fatal(err)
	}
	send(t, w, parcelsOf)
	r.stop()
	r.beats.Wait()
	front.Cut()
	stopTracking()
	lab.Down()
	lab.Lose()
	lab.Up()

	var run *protocol.Run
	lab.Within(time.Minute, "the run to close without tracking", func() bool {
		run, err = lab.Client.Run(lab.Ctx, r.ID())
		return err == nil && run.State == protocol.StateClosed
	})
	if !run.Unfinished || len(w.left()) != 200 {
		t.Fatalf("with tracking away, %d records are left and the run is %+v", len(w.left()), run)
	}
	lab.Start("tracking", "shared", groups, tracking)
	lab.Within(time.Minute, "tracking to clean up and the run to close again", func() bool {
		run, err = lab.Client.Run(lab.Ctx, r.ID())
		return err == nil && run.State == protocol.StateClosed && !run.Unfinished
	})
	if left := w.left(); len(left) != 0 {
		j, _ := lab.Client.Journal(lab.Ctx, r.ID())
		t.Errorf("the run closed clean with %d records left (%s, ...)\n%s", len(left), strings.Join(left[:min(3, len(left))], ", "), j)
	}
}

package orchestrator

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nimbusxr/stormbreaker/protocol"
)

// blobs counts the run's reports whose identities the store still has.
func (e *env) blobs(runID string) int {
	e.t.Helper()
	var n int
	if err := e.o.db.QueryRow(`select count(*) from footprint_blobs b join footprint_entries e on e.id = b.entry_id where e.run_id = ?`, runID).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

// late runs what looks for instances that came back, and drops what no run needs.
func (e *env) late() {
	e.t.Helper()
	for _, fn := range []func(context.Context) error{e.o.cleanUpLate, e.o.dropFootprints} {
		if err := fn(context.Background()); err != nil {
			e.t.Fatal(err)
		}
	}
}

// toCleanup takes a run through its traffic to cleanup.
func (e *env) toCleanup(runID string) {
	e.t.Helper()
	for _, ev := range []string{protocol.EventTrafficComplete, protocol.EventSettled, protocol.EventCleanupReady} {
		e.publish(runID, ev)
	}
}

// closeWithoutTracking closes a run of parcels/east and tracking/shared whose tracking instance is gone.
func closeWithoutTracking(e *env) protocol.Run {
	e.t.Helper()
	e.register("delivery", "parcels/east", "tracking/shared")
	run := e.open("delivery")
	e.footprint(run.ID, "suite/suite", expected("parcels", "/parcels", "p-1", "p-2"))
	e.footprint(run.ID, "tracking/shared", expected("tracking-db", "tracking", "t-1", "t-2"))
	e.toCleanup(run.ID)
	e.status(run.ID, "parcels/east", protocol.StatusCompleted)
	e.clock.advance(e.o.cfg.Lease + time.Second)
	e.register("delivery", "parcels/east")
	e.housekeeping()
	closed := e.run(run.ID)
	if closed.State != protocol.StateClosed {
		e.t.Fatalf("the run did not close without tracking: %+v", closed)
	}
	return closed
}

func TestARunThatLeftNothingDropsItsIdentitiesAsItCloses(t *testing.T) {
	e := newEnv(t)
	e.register("delivery", "parcels/east")
	run := e.open("delivery")
	e.footprint(run.ID, "suite/suite", expected("parcels", "/parcels", "p-1", "p-2", "p-3"))
	e.toCleanup(run.ID)
	if n := e.blobs(run.ID); n != 1 {
		t.Fatalf("%d reports before the close", n)
	}
	// A promise is an answer: what ages out by itself is nothing to clean up.
	e.footprint(run.ID, "parcels/east", protocol.FootprintEntry{Store: "parcels", Locator: "/parcels", Identities: []string{"p-1", "p-2", "p-3"}, Resolution: protocol.ResolutionCleanBy, CleanBy: "2026-11-08"})
	e.status(run.ID, "parcels/east", protocol.StatusCompleted)

	// Refused from the moment it closed, whether or not they are deleted yet.
	for _, path := range []string{"/footprint/claims", "/footprint"} {
		if gone := decode[protocol.Problem](t, e.expect(http.StatusGone, http.MethodGet, "/runs/"+run.ID+path, nil)); !strings.Contains(gone.Detail, "everything it created cleaned up") {
			t.Errorf("reading them: %+v", gone)
		}
	}
	e.late()
	if n := e.blobs(run.ID); n != 0 {
		t.Errorf("%d reports' identities left", n)
	}
	j := e.journal(run.ID)
	for _, want := range []string{"6 identities claimed into the footprint", "parcels:/parcels", "every instance completed", "nothing is left behind, so the run drops them"} {
		if !strings.Contains(j, want) {
			t.Errorf("the journal lacks %q:\n%s", want, j)
		}
	}
}

func TestAnInstanceThatComesBackCleansUpAfterARunThatClosedWithoutIt(t *testing.T) {
	e := newEnv(t)
	closed := closeWithoutTracking(e)
	if j := e.journal(closed.ID); !strings.Contains(j, "the run keeps its identities for 72h0m0s, or until it is back and cleaned up") {
		t.Errorf("the journal does not say how long they are kept:\n%s", j)
	}
	e.late()
	if r := e.run(closed.ID); r.State != protocol.StateClosed || e.blobs(closed.ID) != 2 {
		t.Fatalf("with tracking away: %+v, %d reports", r, e.blobs(closed.ID))
	}

	e.clock.advance(5 * time.Hour)
	e.register("delivery", "parcels/east", "tracking/shared")
	other := e.open("delivery")
	e.late()
	r := e.run(closed.ID)
	if r.State != protocol.StateCleanup || r.Holds {
		t.Fatalf("tracking is back, and the run is %+v", r)
	}
	if types := e.eventTypes(closed.ID); types[len(types)-1] != protocol.EventCleanupReady {
		t.Errorf("nobody was told: %v", types)
	}
	// It finds what it left, as it would have then.
	page := decode[protocol.FootprintPage](t, e.expect(http.StatusOK, http.MethodGet, "/runs/"+closed.ID+"/footprint?dispatcher=tracking", nil))
	if len(page.Reports) != 1 || len(page.Reports[0].Identities) != 2 {
		t.Errorf("tracking's reports: %+v", page)
	}
	e.footprint(closed.ID, "tracking/shared", removed("tracking-db", "tracking", "t-1", "t-2"))
	e.status(closed.ID, "tracking/shared", protocol.StatusCompleted)
	e.late()
	r = e.run(closed.ID)
	if r.State != protocol.StateClosed || r.Unfinished || !r.ClosedAt.Equal(*closed.ClosedAt) || !r.Done() {
		t.Errorf("tracking cleaned up, and the run is %+v", r)
	}
	if n := e.blobs(closed.ID); n != 0 {
		t.Errorf("%d reports' identities left", n)
	}
	if j := e.journal(closed.ID); !strings.Contains(j, "tracking/shared is back: the run's cleanup opens again for what it left behind") {
		t.Errorf("the journal does not say tracking came back:\n%s", j)
	}
	if r := e.run(other.ID); r.State != protocol.StateOpened || !r.Holds {
		t.Errorf("the run beside it: %+v", r)
	}
}

func TestInstancesThatComeBackOneByOneEachCleanUp(t *testing.T) {
	e := newEnv(t)
	e.register("delivery", "parcels/east", "tracking/shared")
	run := e.open("delivery")
	e.footprint(run.ID, "suite/suite", expected("parcels", "/parcels", "p-1"))
	e.toCleanup(run.ID)
	e.clock.advance(e.o.cfg.Lease + time.Second)
	e.housekeeping()
	for i, ni := range []string{"parcels/east", "tracking/shared"} {
		if r := e.run(run.ID); r.State != protocol.StateClosed || e.blobs(run.ID) != 1 {
			t.Fatalf("before %s is back: %+v, %d reports", ni, r, e.blobs(run.ID))
		}
		e.clock.advance(time.Hour)
		e.register("delivery", ni)
		e.late()
		for _, d := range e.run(run.ID).Dispatchers {
			if want := map[bool]string{true: protocol.InstanceAcknowledged, false: d.State}[d.Name+"/"+d.Instance == ni]; d.State != want {
				t.Errorf("%s is back, and %s/%s is %s", ni, d.Name, d.Instance, d.State)
			}
		}
		e.status(run.ID, ni, protocol.StatusCompleted)
		e.housekeeping()
		e.late()
		if left := e.blobs(run.ID); (left == 0) != (i == 1) {
			t.Errorf("%s has cleaned up, and %d reports keep their identities", ni, left)
		}
	}
	if r := e.run(run.ID); r.State != protocol.StateClosed {
		t.Errorf("both cleaned up, and the run is %+v", r)
	}
}

func TestNobodyComesBackToARunPastItsFootprintRetention(t *testing.T) {
	e := newEnv(t)
	closed := closeWithoutTracking(e)
	e.clock.advance(e.o.cfg.FootprintRetention + time.Minute)
	e.register("delivery", "tracking/shared")
	e.late()
	if r := e.run(closed.ID); r.State != protocol.StateClosed {
		t.Fatalf("a run past its footprint retention opened again: %+v", r)
	}
	if _, err := e.o.Prune(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := e.blobs(closed.ID); n != 0 {
		t.Errorf("%d reports' identities left", n)
	}
	if gone := decode[protocol.Problem](t, e.expect(http.StatusGone, http.MethodGet, "/runs/"+closed.ID+"/footprint", nil)); !strings.Contains(gone.Detail, "the footprint retention") {
		t.Errorf("reading them: %+v", gone)
	}
}

// How long a run is kept counts from when it first closed, however often an instance comes and goes.
func TestARunThatOpensItsCleanupAgainIsKeptNoLonger(t *testing.T) {
	e := newEnv(t)
	closed := closeWithoutTracking(e)
	for range 3 {
		e.clock.advance(20 * time.Hour)
		e.register("delivery", "tracking/shared")
		e.late()
		if r := e.run(closed.ID); r.State != protocol.StateCleanup {
			t.Fatalf("tracking is back, and the run is %+v", r)
		}
		e.clock.advance(e.o.cfg.Lease + time.Second)
		e.housekeeping()
		if r := e.run(closed.ID); r.State != protocol.StateClosed || !r.ClosedAt.Equal(*closed.ClosedAt) {
			t.Fatalf("tracking is gone again, and the run is %+v", r)
		}
	}
	e.clock.advance(20 * time.Hour)
	e.register("delivery", "tracking/shared")
	e.late()
	if r := e.run(closed.ID); r.State != protocol.StateClosed {
		t.Errorf("80 hours after it closed, the run is %+v", r)
	}
}

// An instance that no notification reaches, and that renews its lease all the same, has not come back:
// opening the run again for it would go on for as long as the run is kept.
func TestAnInstanceThatNeverLeftDoesNotOpenARunAgain(t *testing.T) {
	e := newEnv(t)
	e.register("delivery", "parcels/east", "tracking/shared")
	secret := e.secret()
	renew := func() { // as one process does: with the secret it started with
		e.expect(http.StatusCreated, http.MethodPost, "/dispatchers", protocol.Registration{
			Name: "tracking", Instance: "shared", Team: "team-tracking", CallbackURL: "http://tracking-shared.invalid/events", Secret: secret,
		})
	}
	renew()
	run := e.open("delivery")
	e.footprint(run.ID, "tracking/shared", expected("tracking-db", "tracking", "t-1"))
	e.toCleanup(run.ID)
	e.status(run.ID, "parcels/east", protocol.StatusCompleted)
	for range 20 {
		e.clock.advance(5 * time.Second)
		renew()
		if err := e.o.Deliver(context.Background()); err != nil {
			t.Fatal(err)
		}
		e.housekeeping()
	}
	if r := e.run(run.ID); r.State != protocol.StateClosed {
		t.Fatalf("the run did not close without tracking: %+v", r)
	}
	n := len(e.eventTypes(run.ID))
	for range 5 {
		e.clock.advance(5 * time.Second)
		renew()
		e.late()
	}
	if r := e.run(run.ID); r.State != protocol.StateClosed || len(e.eventTypes(run.ID)) != n {
		t.Errorf("an instance that never left opened the run again: %+v", r)
	}
}

// A cleanup that never finished has another go when its dispatcher starts again, as with a fix.
func TestAnUnfinishedRunIsCleanedUpOnceItsDispatcherStartsAgain(t *testing.T) {
	e := newEnv(t)
	reg := protocol.Registration{Name: "parcels", Instance: "east", Team: "team-parcels", CallbackURL: "http://parcels-east.invalid/events", Secret: e.secret()}
	register := func() { e.expect(http.StatusCreated, http.MethodPost, "/dispatchers", reg) }
	register()
	e.expect(http.StatusNoContent, http.MethodPut, "/groups/delivery/dispatchers/parcels", nil)
	run := e.open("delivery")
	e.footprint(run.ID, "suite/suite", expected("parcels", "/parcels", "p-1"))
	e.toCleanup(run.ID)
	e.status(run.ID, "parcels/east", protocol.StatusBlocked)
	for range 3 { // it renews its lease throughout
		e.clock.advance(e.o.cfg.CleanupDeadline / 2)
		if err := e.o.closeUnfinished(context.Background()); err != nil {
			t.Fatal(err)
		}
		e.o.leases = leaseBook{holders: map[leaseKey]leaseHolder{}, pending: map[leaseKey]int64{}}
		if _, err := e.o.db.Exec(`update dispatchers set lease_expires_at = ?`, millis(e.clock.now().Add(e.o.cfg.Lease))); err != nil {
			t.Fatal(err)
		}
		register()
		e.late()
	}
	if r := e.run(run.ID); r.State != protocol.StateClosed || !r.Unfinished || e.blobs(run.ID) != 1 {
		t.Fatalf("past the cleanup deadline: %+v, %d reports", r, e.blobs(run.ID))
	}
	e.clock.advance(time.Second)
	reg.Secret = e.secret() // a process that starts makes its own
	register()
	e.late()
	if r := e.run(run.ID); r.State != protocol.StateCleanup || r.Unfinished {
		t.Fatalf("its dispatcher started again, and the run is %+v", r)
	}
	e.status(run.ID, "parcels/east", protocol.StatusCompleted)
	e.late()
	if r := e.run(run.ID); r.State != protocol.StateClosed || r.Unfinished || e.blobs(run.ID) != 0 {
		t.Errorf("cleaned up, the run is %+v, with %d reports", r, e.blobs(run.ID))
	}
}

func TestAnInstanceBackWhileTheRunCleansUpIsWaitedFor(t *testing.T) {
	e := newEnv(t)
	e.register("delivery", "parcels/east", "tracking/shared")
	run := e.open("delivery")
	e.footprint(run.ID, "tracking/shared", expected("tracking-db", "tracking", "t-1"))
	e.toCleanup(run.ID)
	e.clock.advance(e.o.cfg.Lease + time.Second)
	e.register("delivery", "parcels/east")
	e.housekeeping()
	e.clock.advance(time.Second)
	e.register("delivery", "tracking/shared")
	e.late()
	e.status(run.ID, "parcels/east", protocol.StatusCompleted)
	e.housekeeping()
	if r := e.run(run.ID); r.State != protocol.StateCleanup {
		t.Fatalf("the run closed on an instance that is back: %+v", r)
	}
	e.status(run.ID, "tracking/shared", protocol.StatusCompleted)
	if r := e.run(run.ID); !r.Done() || e.run(run.ID).State != protocol.StateClosed {
		t.Errorf("both completed, and the run is %+v", r)
	}
}

func TestRoomCountsThePagesDroppedIdentitiesFreed(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.StoreLimit = 8 << 20 })
	e.register("delivery", "parcels/east")
	fill := func() string {
		run := e.open("delivery")
		for i := range 10 {
			ids := make([]string, 5000)
			for j := range ids {
				ids[j] = fmt.Sprintf("parcel-%s-%016x", run.ID, uint64(i*5000+j)*0x9E3779B97F4A7C15)
			}
			e.footprint(run.ID, "suite/suite", expected("parcels", "/parcels", ids...))
		}
		return run.ID
	}
	// Each takes a good part of the limit, and together they are far past it.
	for n := range 12 {
		id := fill()
		e.toCleanup(id)
		e.status(id, "parcels/east", protocol.StatusCompleted)
		e.late()
		if err := e.o.checkpoint(context.Background()); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			if size, _, err := e.o.storeSize(context.Background()); err != nil || size < 1<<20 {
				t.Fatalf("a run took %d bytes, too few to test with, %v", size, err)
			}
		}
	}
	if err := e.o.vacuum(context.Background()); err != nil {
		t.Fatal(err)
	}
	if size, reusable, err := e.o.storeSize(context.Background()); err != nil || reusable != 0 || size > 2<<20 {
		t.Errorf("after its freed pages went back, the store takes %d bytes, %d of them free, %v", size, reusable, err)
	}
}

// A store from before runs dropped their identities as they closed has them for runs that need none.
func TestAnOlderStoresCleanRunsDropTheirIdentities(t *testing.T) {
	file := filepath.Join(t.TempDir(), "o.db")
	db, err := sql.Open("sqlite", "file:"+file)
	if err != nil {
		t.Fatal(err)
	}
	do := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	do(`create table schema_migrations (version text primary key)`)
	for _, v := range []string{"0001_init", "0002_progress", "0003_records"} {
		body, err := migrations.ReadFile("migrations/" + v + ".sql")
		if err != nil {
			t.Fatal(err)
		}
		do(string(body))
		do(`insert into schema_migrations (version) values (?)`, v)
	}
	at := millis(time.Now().Add(-time.Hour))
	for i, r := range []struct {
		id, state, instance string
		unfinished          int
	}{
		{"clean", "closed", "completed", 0}, {"away", "closed", "unreachable", 0}, {"late", "closed", "acknowledged", 1}, {"nobody", "closed", "", 0}, {"open", "cleanup", "acknowledged", 0},
	} {
		do(`insert into runs (id, group_name, state, initiator, opened_at, window_from, lease_expires_at, closed_at, claims, unfinished) values (?, 'g', ?, 's', ?, ?, ?, ?, 1, ?)`, r.id, r.state, at, at, at, at, r.unfinished)
		if r.instance != "" {
			do(`insert into run_dispatchers (run_id, name, instance, required, state) values (?, 'parcels', 'east', 1, ?)`, r.id, r.instance)
		}
		do(`insert into footprint_entries (id, run_id, dispatcher, instance, store, locator, resolution, at, identity_count, digest) values (?, ?, 'suite', 'suite', 's', 'l', 'expected', ?, 1, 0)`, i+1, r.id, at)
		do(`insert into footprint_blobs (entry_id, identities) values (?, x'00')`, i+1)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	o, err := Open(t.Context(), Config{DB: file, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	if err := o.dropFootprints(t.Context()); err != nil {
		t.Fatal(err)
	}
	kept, err := strings0(o.db.Query(`select e.run_id from footprint_blobs b join footprint_entries e on e.id = b.entry_id order by e.id`))
	if err != nil || strings.Join(kept, " ") != "away late nobody open" {
		t.Errorf("the runs with their identities: %v, %v", kept, err)
	}
}

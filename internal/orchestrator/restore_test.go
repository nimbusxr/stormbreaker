package orchestrator

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nimbusxr/stormbreaker/protocol"
	"github.com/nimbusxr/stormbreaker/streams"
)

const testRecordKey = "a record key for the tests, of more than 32 characters"

func withRecords(c *Config) { c.RecordKey = testRecordKey }

// source is a stream of n parcels, and what it is generated from.
func source(n int) protocol.StreamSource {
	return protocol.StreamSource{
		Definition: fmt.Sprintf("count: %d\nmix: [{fixture: parcel#standard, weight: 1}]\n", n),
		Files: map[string]string{
			"parcel.factory.yaml":   "factory:\n  family: json\nidentity:\n  - path: reference\n    format: uuid-name-based\n",
			"parcel.prototype.yaml": "data:\n  country: DE\n",
			"standard.fixture.yaml": "factory: parcel\ndata:\n  sender: kestrel-books\n",
		},
		Store: "parcels", Locator: "/parcels", Identities: int64(n),
	}
}

// bind declares a stream on a run as its suite does: its identities, 40 to a report, and its source.
func (e *env) bind(run protocol.Run, name string, src protocol.StreamSource) (ids []string, kept protocol.StreamKept) {
	e.t.Helper()
	e.expect(http.StatusNoContent, http.MethodPost, "/runs/"+run.ID+"/streams", protocol.StreamRef{Name: name, Seed: run.ID})
	st, err := streams.OpenSources(e.t.TempDir(), name, []byte(src.Definition), src.Files, streams.Options{Seed: run.ID, Run: run.ID, Window: run.WindowFrom})
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := st.Identities(40, func(batch []string) error {
		ids = append(ids, batch...)
		e.expect(http.StatusOK, http.MethodPost, "/runs/"+run.ID+"/footprint/suite?instance=suite", protocol.FootprintReport{Stream: name, Entries: []protocol.FootprintEntry{expected(src.Store, src.Locator, batch...)}})
		return nil
	}); err != nil {
		e.t.Fatal(err)
	}
	return ids, decode[protocol.StreamKept](e.t, e.expect(http.StatusOK, http.MethodPut, "/runs/"+run.ID+"/streams/"+name+"/source", src))
}

func (e *env) record(runID string) protocol.RunRecord {
	e.t.Helper()
	return decode[protocol.RunRecord](e.t, e.expect(http.StatusOK, http.MethodGet, "/runs/"+runID+"/record", nil))
}

func (e *env) giveBack(rec protocol.RunRecord) protocol.Run {
	e.t.Helper()
	return decode[protocol.Run](e.t, e.expect(http.StatusOK, http.MethodPut, "/runs/"+rec.RunID+"/record", rec))
}

// settle reports a dispatcher's status as one that keeps records does: from this start, holding the
// run's record as it is.
func (e *env) settle(runID, state string, instances ...string) {
	e.t.Helper()
	for _, ni := range instances {
		run := e.run(runID)
		name, inst, _ := strings.Cut(ni, "/")
		e.expect(http.StatusNoContent, http.MethodPost, "/runs/"+runID+"/dispatchers/"+name+"/status?instance="+inst,
			protocol.Status{State: state, FootprintVersion: run.FootprintVersion, Start: e.o.start, Record: run.Record})
	}
}

// restore runs one pass of putting runs together, to its end.
func (e *env) restore() {
	e.t.Helper()
	if err := e.o.Restore(context.Background()); err != nil {
		e.t.Fatal(err)
	}
	e.o.restorers.wg.Wait()
}

func (e *env) join(group string, instances ...string) {
	e.t.Helper()
	for _, ni := range instances {
		name, inst, _ := strings.Cut(ni, "/")
		e.expect(http.StatusCreated, http.MethodPost, "/dispatchers", protocol.Registration{
			Name: name, Instance: inst, Team: "team-" + name, CallbackURL: "http://" + name + "-" + inst + ".invalid/events", Secret: e.secret(), Records: true,
		})
		e.expect(http.StatusNoContent, http.MethodPut, "/groups/"+group+"/dispatchers/"+name, nil)
	}
}

// identities are the ones the footprint has from the suite at a place.
func (e *env) identities(runID, store string) []string {
	e.t.Helper()
	page := decode[protocol.FootprintPage](e.t, e.expect(http.StatusOK, http.MethodGet, "/runs/"+runID+"/footprint?dispatcher=suite&limit=10000&store="+store, nil))
	var out []string
	for _, c := range page.Reports {
		out = append(out, c.Identities...)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func TestARunComesBackWholeFromItsRecord(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east", "tracking/shared")
	run := was.open("delivery", "parcels", "tracking")
	was.footprint(run.ID, "suite/suite", expected("parcels", "/parcels", "by-hand"))
	ids, kept := was.bind(run, "morning", source(100))
	if !kept.Regenerates {
		t.Fatalf("the orchestrator says it cannot generate the stream: %s", kept.Why)
	}
	rec := was.record(run.ID)
	if strings.Contains(string(rec.Sealed), "by-hand") || strings.Contains(string(rec.Sealed), "kestrel") {
		t.Error("the record can be read without its key")
	}

	now := newEnv(t, withRecords)
	now.join("delivery", "parcels/east", "tracking/shared")
	back := now.giveBack(rec)
	if back.ID != run.ID || !back.WindowFrom.Equal(run.WindowFrom) || !back.OpenedAt.Equal(run.OpenedAt) || !back.Restoring || !back.Restored || back.Gate.Open || len(back.Dispatchers) != 2 {
		t.Fatalf("the run came back as %+v, from %+v", back, run)
	}
	now.restore()
	want := append(slices.Clone(ids), "by-hand")
	slices.Sort(want)
	if got := now.identities(run.ID, "parcels"); !slices.Equal(got, want) {
		t.Fatalf("%d identities came back, want the %d the suite declared", len(got), len(want))
	}
	// Its cleanup waits until both have been over it again.
	now.settle(run.ID, protocol.StatusPrepared, "parcels/east")
	now.publish(run.ID, protocol.EventAbandoned)
	now.restore()
	if r := now.run(run.ID); !r.Restoring {
		t.Fatal("the run was done being put together before every instance had settled")
	}
	now.settle(run.ID, protocol.StatusPrepared, "tracking/shared")
	now.restore()
	if r := now.run(run.ID); r.Restoring || !r.Restored {
		t.Fatalf("every instance settled, and the run is still restoring: %+v", r)
	}
	now.settle(run.ID, protocol.StatusCompleted, "parcels/east", "tracking/shared")
	now.clock.advance(time.Minute)
	now.housekeeping()
	if r := now.run(run.ID); !r.Done() || r.Unfinished {
		t.Errorf("the run ended as %+v", r)
	}
}

// A pass over a run's streams that began before a newer record came back must not move the run on:
// it never saw the stream that record brought, and the run would be cleaned up without it.
func TestAStreamThatComesBackDuringAPassIsDeclaredToo(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east")
	run := was.open("delivery", "parcels")
	older := was.record(run.ID)
	ids, _ := was.bind(run, "morning", source(100))
	newer := was.record(run.ID)

	now := newEnv(t, withRecords)
	now.join("delivery", "parcels/east")
	now.giveBack(older)
	did, err := now.o.generateMissing(t.Context(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	now.giveBack(newer)
	if err := now.o.streamsDeclared(t.Context(), run.ID, did); err != nil {
		t.Fatal(err)
	}
	if r, err := now.o.runRow(t.Context(), now.o.ro, run.ID); err != nil || r.restoring != restoringStreams {
		t.Fatalf("the run moved on without the stream: phase %d, %v", r.restoring, err)
	}
	now.restore()
	if got := now.identities(run.ID, "parcels"); len(got) != len(ids) {
		t.Errorf("%d of the stream's %d identities came back", len(got), len(ids))
	}
	if r, err := now.o.runRow(t.Context(), now.o.ro, run.ID); err != nil || r.restoring != restoringRounds {
		t.Errorf("the run did not move on with the stream: phase %d, %v", r.restoring, err)
	}
}

func TestRecordsComeBackInAnyOrderAnyNumberOfTimes(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east")
	run := was.open("delivery", "parcels")
	records := []protocol.RunRecord{was.record(run.ID)}
	was.footprint(run.ID, "suite/suite", expected("parcels", "/parcels", "by-hand"))
	was.bind(run, "morning", source(100))
	records = append(records, was.record(run.ID))
	was.settle(run.ID, protocol.StatusPrepared, "parcels/east")
	was.publish(run.ID, protocol.EventTrafficComplete)
	records = append(records, was.record(run.ID))

	for _, order := range [][]int{{0, 1, 2}, {2, 1, 0}, {1, 2, 0, 1, 2}} {
		now := newEnv(t, withRecords)
		now.join("delivery", "parcels/east")
		for _, i := range order {
			now.giveBack(records[i])
			now.restore()
		}
		r := now.run(run.ID)
		if r.State != protocol.StateTrafficComplete || r.WindowTo == nil || len(now.identities(run.ID, "parcels")) != 101 {
			t.Errorf("in order %v the run came back as %+v", order, r)
		}
		seq := r.Record
		if now.giveBack(records[2]); now.run(run.ID).Record != seq {
			t.Errorf("a record with nothing new changed the run")
		}
	}
}

func TestARecordOnlyOpensWithItsKeyAndForItsRun(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east")
	run := was.open("delivery", "parcels")
	rec := was.record(run.ID)

	other := newEnv(t, func(c *Config) { c.RecordKey = strings.Repeat("another key ", 4) })
	other.expect(http.StatusUnprocessableEntity, http.MethodPut, "/runs/"+run.ID+"/record", rec)

	now := newEnv(t, withRecords)
	changed := rec
	changed.Sealed = slices.Clone(rec.Sealed)
	changed.Sealed[len(changed.Sealed)/2] ^= 1
	now.expect(http.StatusUnprocessableEntity, http.MethodPut, "/runs/"+run.ID+"/record", changed)
	now.expect(http.StatusUnprocessableEntity, http.MethodPut, "/runs/run-another/record", protocol.RunRecord{RunID: "run-another", Sealed: rec.Sealed})
	now.expect(http.StatusNotFound, http.MethodGet, "/runs/"+run.ID, nil)
	now.clock.advance(now.o.cfg.Retention + time.Hour)
	now.expect(http.StatusGone, http.MethodPut, "/runs/"+run.ID+"/record", rec)
	newEnv(t).expect(http.StatusGone, http.MethodPut, "/runs/"+run.ID+"/record", rec)
}

// A stream the orchestrator cannot generate, and too many identities for the record: with the suite
// gone nobody can say what they were, and the run must not pass for a clean one.
func TestIdentitiesNobodyCanGiveBackLeaveTheRunUnfinished(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east")
	run := was.open("delivery", "parcels")
	const n = 60_000
	for i := range n / 10_000 {
		ids := make([]string, 10_000)
		for j := range ids {
			ids[j] = fmt.Sprintf("parcel-%032x", uint64(i*10_000+j)*0x9E3779B97F4A7C15)
		}
		was.footprint(run.ID, "suite/suite", expected("parcels", "/parcels", ids...))
	}
	now := newEnv(t, withRecords)
	now.join("delivery", "parcels/east")
	now.giveBack(was.record(run.ID))
	now.publish(run.ID, protocol.EventAbandoned)
	now.restore()
	now.settle(run.ID, protocol.StatusPrepared, "parcels/east")
	now.restore()
	now.settle(run.ID, protocol.StatusCompleted, "parcels/east")
	now.clock.advance(time.Minute)
	now.housekeeping()
	if r := now.run(run.ID); r.State != protocol.StateClosed || !r.Unfinished {
		t.Errorf("identities were lost for good, and the run ended as %+v", r)
	}
	journal := now.expect(http.StatusOK, http.MethodGet, "/runs/"+run.ID+"/journal", nil).Body.String()
	if !strings.Contains(journal, "parcels:/parcels") || !strings.Contains(journal, "lost") {
		t.Errorf("the journal does not say what was lost:\n%s", journal)
	}
}

func TestAnOrchestratorWithRecordsAsksForDispatchersThatKeepThem(t *testing.T) {
	e := newEnv(t, withRecords)
	rec := e.expect(http.StatusUnprocessableEntity, http.MethodPost, "/dispatchers", protocol.Registration{
		Name: "parcels", Instance: "east", Team: "parcels", CallbackURL: "http://parcels.invalid/events", Secret: e.secret(),
	})
	if !strings.Contains(rec.Body.String(), "pgrade") {
		t.Errorf("it does not say what to do about it: %s", rec.Body)
	}
	e.join("delivery", "parcels/east")
	run := e.open("delivery", "parcels")
	// What an instance settled on under another start may not be there any more.
	status := func(start string) protocol.Status {
		return protocol.Status{State: protocol.StatusPrepared, FootprintVersion: e.run(run.ID).FootprintVersion, Start: start, Record: e.run(run.ID).Record}
	}
	path := "/runs/" + run.ID + "/dispatchers/parcels/status?instance=east"
	e.expect(http.StatusBadRequest, http.MethodPost, path, status(""))
	e.expect(http.StatusConflict, http.MethodPost, path, status("another start"))
	// Prepared without the run's record in hand does not open the gate.
	old := status(e.o.start)
	old.Record--
	e.expect(http.StatusNoContent, http.MethodPost, path, old)
	if g := e.run(run.ID).Gate; g.Open {
		t.Error("the gate opened before the instance held the run's record")
	}
	e.settle(run.ID, protocol.StatusPrepared, "parcels/east")
	if g := e.run(run.ID).Gate; !g.Open {
		t.Errorf("the gate waits on %v", g.Waiting)
	}
}

func TestNewRunsWaitALeaseAfterAStartWithRecords(t *testing.T) {
	e := newEnv(t, withRecords)
	e.join("delivery", "parcels/east")
	e.o.started = e.clock.now()
	rec := e.expect(http.StatusServiceUnavailable, http.MethodPost, "/runs", protocol.OpenRun{Initiator: "suite", Group: "delivery"})
	if !strings.Contains(rec.Body.String(), "started") {
		t.Errorf("it does not say why: %s", rec.Body)
	}
	e.clock.advance(e.o.cfg.Lease + time.Second)
	e.join("delivery", "parcels/east")
	e.open("delivery", "parcels")

	plain := newEnv(t)
	plain.register("delivery", "parcels/east")
	plain.o.started = plain.clock.now()
	plain.open("delivery", "parcels")
}

// Declaring a run's streams again leaves the reserve alone, which cleaning up needs, and goes on once
// there is room.
func TestPuttingARunTogetherLeavesTheReserve(t *testing.T) {
	old := restoreRetry
	restoreRetry = 0
	defer func() { restoreRetry = old }()
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east")
	run := was.open("delivery", "parcels")
	ids, _ := was.bind(run, "morning", source(400))
	now := newEnv(t, withRecords)
	now.join("delivery", "parcels/east")
	now.giveBack(was.record(run.ID))
	now.o.cfg.StoreLimit = 1 // full, on every platform
	now.restore()
	if got := now.identities(run.ID, "parcels"); len(got) != 0 {
		t.Errorf("%d identities were written below the reserve", len(got))
	}
	if r := now.run(run.ID); !r.Restoring {
		t.Error("the run went on without its streams")
	}
	now.o.cfg.StoreLimit = 0
	now.restore()
	if got := now.identities(run.ID, "parcels"); len(got) != len(ids) {
		t.Errorf("%d of %d identities came back once there was room", len(got), len(ids))
	}
}

// A dispatcher prepares for a stream while the suite is still declaring it. Lost then, with the suite
// gone, the run comes back with the whole stream: what was declared of it is in there.
func TestAStreamIsInTheRecordBeforeItsFirstIdentity(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east")
	run := was.open("delivery", "parcels")
	src := source(100)
	src.Identities, src.Batch = 0, 40
	was.expect(http.StatusNoContent, http.MethodPost, "/runs/"+run.ID+"/streams", protocol.StreamRef{Name: "morning", Seed: run.ID})
	if kept := decode[protocol.StreamKept](t, was.expect(http.StatusOK, http.MethodPut, "/runs/"+run.ID+"/streams/morning/source", src)); !kept.Regenerates {
		t.Fatalf("the orchestrator says it cannot generate the stream: %s", kept.Why)
	}
	page := func(e *env) protocol.FootprintPage {
		return decode[protocol.FootprintPage](t, e.expect(http.StatusOK, http.MethodGet, "/runs/"+run.ID+"/footprint", nil))
	}
	was.expect(http.StatusOK, http.MethodPost, "/runs/"+run.ID+"/footprint/suite?instance=suite",
		protocol.FootprintReport{Stream: "morning", Entries: []protocol.FootprintEntry{expected("parcels", "/parcels", "the-first-of-them")}})
	seen := page(was)
	rec := was.record(run.ID)
	if seen.Record == 0 || rec.Seq != seen.Record || len(seen.Reports) != 1 {
		t.Fatalf("a page of %d reports is covered by record %d, and the run's is %d", len(seen.Reports), seen.Record, rec.Seq)
	}

	now := newEnv(t, withRecords)
	now.join("delivery", "parcels/east")
	now.giveBack(rec)
	now.restore()
	if got := now.identities(run.ID, "parcels"); len(got) != 100 {
		t.Errorf("%d of the stream's 100 identities came back", len(got))
	}
	if r, err := now.o.runRow(t.Context(), now.o.ro, run.ID); err != nil || r.restoring != restoringRounds {
		t.Errorf("the run did not move on: phase %d, %v", r.restoring, err)
	}
	// The suite, had it lived, says how many there were: nothing is missing.
	src.Identities = 100
	now.expect(http.StatusOK, http.MethodPut, "/runs/"+run.ID+"/streams/morning/source", src)
	if r, _ := now.o.runRow(t.Context(), now.o.ro, run.ID); r.restoring != restoringRounds {
		t.Error("the suite's word on a whole stream set the run back")
	}
}

// What the orchestrator cannot generate is in the record by value, from the moment it is declared.
func TestAStreamThatCannotBeGeneratedIsInTheRecordByValue(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east")
	run := was.open("delivery", "parcels")
	src := source(3)
	src.Files["parcel.prototype.yaml"] = "data:\n  country: DE\n  label: ${ourOwnFunction(country)}\n"
	src.Identities = 0
	was.expect(http.StatusNoContent, http.MethodPost, "/runs/"+run.ID+"/streams", protocol.StreamRef{Name: "morning", Seed: run.ID})
	put := func() protocol.StreamKept {
		return decode[protocol.StreamKept](t, was.expect(http.StatusOK, http.MethodPut, "/runs/"+run.ID+"/streams/morning/source", src))
	}
	if kept := put(); kept.Regenerates || !strings.Contains(kept.Why, "ourOwnFunction") {
		t.Errorf("before the first identity: %+v", kept)
	}
	declare := func(id string) {
		was.expect(http.StatusOK, http.MethodPost, "/runs/"+run.ID+"/footprint/suite?instance=suite",
			protocol.FootprintReport{Stream: "morning", Entries: []protocol.FootprintEntry{expected("parcels", "/parcels", id)}})
	}
	back := func() []string {
		now := newEnv(t, withRecords)
		now.join("delivery", "parcels/east")
		now.giveBack(was.record(run.ID))
		now.restore()
		return now.identities(run.ID, "parcels")
	}
	declare("a")
	if got := back(); !slices.Equal(got, []string{"a"}) {
		t.Errorf("after the first, %v came back", got)
	}
	declare("b")
	declare("c")
	src.Identities = 3
	if kept := put(); kept.Regenerates {
		t.Error("the orchestrator says it can generate the stream once it is declared")
	}
	if got := back(); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("after all of them, %v came back", got)
	}
}

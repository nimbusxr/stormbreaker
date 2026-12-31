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

// projectSource is a stream of n parcels whose fixtures call a function of the project's own, which
// the orchestrator does not have, and the identities the project generates: long ones, so that a
// record does not hold many.
func projectSource(n int) (protocol.StreamSource, []string) {
	src := source(n)
	src.Files["parcel.prototype.yaml"] = "data:\n  country: DE\n  label: ${ourOwnFunction(country)}\n"
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("parcel-%064x", uint64(i+1)*0x9E3779B97F4A7C15)
	}
	src.Batch, src.First = 10_000, protocol.FirstOf(ids[:min(n, 10_000)])
	return src, ids
}

// say declares a stream's identities as its suite does, and then its source.
func (e *env) say(runID, name string, src protocol.StreamSource, ids []string) {
	e.t.Helper()
	for batch := range slices.Chunk(ids, src.Batch) {
		e.expect(http.StatusOK, http.MethodPost, "/runs/"+runID+"/footprint/suite?instance=suite", protocol.FootprintReport{Stream: name, Entries: []protocol.FootprintEntry{expected(src.Store, src.Locator, batch...)}})
	}
	if kept := decode[protocol.StreamKept](e.t, e.expect(http.StatusOK, http.MethodPut, "/runs/"+runID+"/streams/"+name+"/source", src)); kept.Regenerates {
		e.t.Fatal("the orchestrator says it can generate a stream that calls the project's own function")
	}
}

func (e *env) journal(runID string) string {
	e.t.Helper()
	return e.expect(http.StatusOK, http.MethodGet, "/runs/"+runID+"/journal", nil).Body.String()
}

// round is one round of every named instance that settles, and a pass of putting the run together.
func (e *env) round(runID, state string, instances ...string) {
	e.t.Helper()
	e.settle(runID, state, instances...)
	e.restore()
	e.housekeeping()
}

func TestARunStaysOpenForAStreamOnlyItsProjectCanGenerate(t *testing.T) {
	for _, at := range []string{"declared", "declaring"} {
		t.Run(at, func(t *testing.T) {
			was := newEnv(t, withRecords)
			was.join("delivery", "parcels/east")
			run := was.open("delivery", "parcels")
			src, ids := projectSource(60_000)
			was.expect(http.StatusNoContent, http.MethodPost, "/runs/"+run.ID+"/streams", protocol.StreamRef{Name: "morning", Seed: run.ID})
			if at == "declaring" { // the suite went away before it could say how many there are
				src.Identities = 0
			}
			was.say(run.ID, "morning", src, ids)
			rec := was.record(run.ID)

			now := newEnv(t, withRecords)
			now.join("delivery", "parcels/east")
			back := now.giveBack(rec)
			if len(back.Missing) != 1 {
				t.Fatalf("the run came back with %+v missing, want its one stream", back.Missing)
			}
			if m := back.Missing[0]; m.Stream != "morning" || m.Seed != run.ID || m.Store != "parcels" || m.Locator != "/parcels" || m.Batch != src.Batch ||
				m.Identities != src.Identities || m.Digest != src.Digest() || m.First != src.First {
				t.Errorf("missing %+v", m)
			}
			// What did come back is cleaned up without waiting for the rest.
			now.publish(run.ID, protocol.EventAbandoned)
			now.restore()
			now.round(run.ID, protocol.StatusPrepared, "parcels/east")
			if r := now.run(run.ID); r.Restoring || r.State != protocol.StateCleanup {
				t.Fatalf("the cleanup of what came back does not go on: %+v", r)
			}
			now.round(run.ID, protocol.StatusCompleted, "parcels/east")
			if r := now.run(run.ID); r.State != protocol.StateCleanup || len(r.Missing) != 1 {
				t.Fatalf("the run did not stay open for the stream: %s, %+v", r.State, r.Missing)
			}
			if j := now.journal(run.ID); !strings.Contains(j, "axx stormbreaker restore "+run.ID) {
				t.Errorf("the journal does not say how to get the stream back:\n%s", j)
			}

			// Its project declares it: every instance goes over the run again, and only then does it close.
			src.Identities = int64(len(ids))
			now.say(run.ID, "morning", src, ids)
			if r := now.run(run.ID); len(r.Missing) != 0 || !r.Restoring {
				t.Fatalf("the stream is back, and the run is %+v", r)
			}
			if got := now.identities(run.ID, "parcels"); len(got) != len(ids) {
				t.Errorf("%d identities are back", len(got))
			}
			now.round(run.ID, protocol.StatusPrepared, "parcels/east")
			now.round(run.ID, protocol.StatusCompleted, "parcels/east")
			if r := now.run(run.ID); r.State != protocol.StateClosed || r.Unfinished || r.Claims != int64(len(ids)) {
				t.Errorf("the run ended %s with %d claims, unfinished %t:\n%s", r.State, r.Claims, r.Unfinished, now.journal(run.ID))
			}
		})
	}
}

func TestAStreamItsProjectNeverGeneratesLeavesTheRunUnfinished(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east")
	run := was.open("delivery", "parcels")
	src, ids := projectSource(60_000)
	was.say(run.ID, "morning", src, ids)
	now := newEnv(t, withRecords)
	now.join("delivery", "parcels/east")
	now.giveBack(was.record(run.ID))
	now.publish(run.ID, protocol.EventAbandoned)
	now.restore()
	now.round(run.ID, protocol.StatusPrepared, "parcels/east")
	now.round(run.ID, protocol.StatusCompleted, "parcels/east")
	now.clock.advance(20 * time.Minute)
	now.housekeeping()
	if r := now.run(run.ID); r.State != protocol.StateCleanup || r.Holds {
		t.Errorf("past the cleanup hold the run is %s, and holds its group: %t", r.State, r.Holds)
	}
	now.clock.advance(24 * time.Hour)
	now.housekeeping()
	if r := now.run(run.ID); r.State != protocol.StateClosed || !r.Unfinished || len(r.Missing) != 0 {
		t.Errorf("past the cleanup deadline the run is %+v", r)
	}
	if j := now.journal(run.ID); !strings.Contains(j, "Never declared again: the morning stream") || strings.Contains(j, "Not completed:") {
		t.Errorf("the journal does not say what was never declared again, or names an instance that completed:\n%s", j)
	}
}

// A small stream's identities are in the record, whoever can generate it: nothing of it is missing.
func TestASmallStreamOfTheProjectsOwnComesBackWithTheRecord(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east")
	run := was.open("delivery", "parcels")
	src, ids := projectSource(300)
	was.say(run.ID, "morning", src, ids)
	now := newEnv(t, withRecords)
	now.join("delivery", "parcels/east")
	if back := now.giveBack(was.record(run.ID)); len(back.Missing) != 0 {
		t.Errorf("missing %+v", back.Missing)
	}
	now.publish(run.ID, protocol.EventAbandoned)
	now.restore()
	if got := now.identities(run.ID, "parcels"); len(got) != 300 {
		t.Errorf("%d of 300 came back", len(got))
	}
	now.round(run.ID, protocol.StatusPrepared, "parcels/east")
	now.round(run.ID, protocol.StatusCompleted, "parcels/east")
	if r := now.run(run.ID); r.State != protocol.StateClosed || r.Unfinished {
		t.Errorf("the run ended as %+v", r)
	}
}

func TestARunPutTogetherAgainStaysOpenForADispatcherThatIsAway(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east", "tracking/shared")
	run := was.open("delivery", "parcels")
	was.footprint(run.ID, "suite/suite", expected("parcels", "/parcels", "p-1"))
	rec := was.record(run.ID)

	now := newEnv(t, withRecords)
	now.join("delivery", "parcels/east")
	now.giveBack(rec)
	now.publish(run.ID, protocol.EventAbandoned)
	now.restore()
	pass := func(d time.Duration) { // parcels/east lives on
		for range int(d / (10 * time.Second)) {
			now.clock.advance(10 * time.Second)
			now.join("delivery", "parcels/east")
			now.housekeeping()
			now.restore()
		}
	}
	now.settle(run.ID, protocol.StatusPrepared, "parcels/east")
	pass(time.Minute)
	if r := now.run(run.ID); !r.Restoring {
		t.Fatal("the run did not give the one that is away its time to come back")
	}
	pass(2 * time.Minute)
	if r := now.run(run.ID); r.Restoring {
		t.Fatal("the others wait for the one that is away to clean up")
	}
	now.round(run.ID, protocol.StatusCompleted, "parcels/east")
	pass(20 * time.Minute)
	r := now.run(run.ID)
	if r.State != protocol.StateCleanup || r.Holds {
		t.Fatalf("the run is %s without the one that is away, and holds its group: %t", r.State, r.Holds)
	}
	for _, d := range r.Dispatchers {
		if want := d.Name == "tracking"; d.Awaited != want {
			t.Errorf("%s/%s is awaited: %t", d.Name, d.Instance, d.Awaited)
		}
	}
	if j := now.journal(run.ID); !strings.Contains(j, "stays open for tracking/shared to come back") {
		t.Errorf("the journal does not say what the run stays open for:\n%s", j)
	}

	// It is back, hours later: it declares what it had, and everyone goes over the run again.
	pass(2 * time.Hour)
	now.join("delivery", "tracking/shared")
	now.restore()
	if r := now.run(run.ID); !r.Restoring {
		t.Fatalf("the one that was away is back, and the run is not restoring: %+v", r)
	}
	now.footprint(run.ID, "tracking/shared", expected("events", "events.scans", "s-1"))
	now.round(run.ID, protocol.StatusPrepared, "tracking/shared")
	if r := now.run(run.ID); !r.Restoring {
		t.Fatal("the cleanup went on before every instance had seen what it declared")
	}
	now.round(run.ID, protocol.StatusPrepared, "parcels/east")
	if r := now.run(run.ID); r.Restoring || r.State != protocol.StateCleanup {
		t.Fatalf("every instance has settled, and the run is %+v", r)
	}
	now.round(run.ID, protocol.StatusCompleted, "parcels/east", "tracking/shared")
	if r := now.run(run.ID); r.State != protocol.StateClosed || r.Unfinished {
		t.Errorf("the run ended as %+v:\n%s", r, now.journal(run.ID))
	}
}

func TestADispatcherThatNeverComesBackLeavesTheRunUnfinished(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east", "tracking/shared")
	run := was.open("delivery", "parcels")
	rec := was.record(run.ID)
	now := newEnv(t, withRecords)
	now.join("delivery", "parcels/east")
	now.giveBack(rec)
	now.publish(run.ID, protocol.EventAbandoned)
	for range 25 * 6 {
		now.clock.advance(10 * time.Minute)
		now.join("delivery", "parcels/east")
		now.housekeeping()
		now.restore()
		switch r := now.run(run.ID); {
		case r.State == protocol.StateClosed:
			if !r.Unfinished {
				t.Error("the run closed without the dispatcher that was away, and does not say it is unfinished")
			}
			if j := now.journal(run.ID); !strings.Contains(j, "Not completed: tracking/shared") {
				t.Errorf("the journal does not name it:\n%s", j)
			}
			if took := now.clock.now().Sub(run.OpenedAt); took < 23*time.Hour || took > 25*time.Hour {
				t.Errorf("it closed after %s, and the cleanup deadline is 24h", took)
			}
			return
		case r.Restoring:
			now.settle(run.ID, protocol.StatusPrepared, "parcels/east")
		default:
			now.settle(run.ID, protocol.StatusCompleted, "parcels/east")
		}
	}
	t.Error("the run never closed")
}

// A dispatcher that declares again what it had reported removed, as the prepare rounds of a run put
// together again have it do, is on record as having it: whatever reports it had removed it in.
func TestWhatIsDeclaredAgainAfterItWasRemovedIsThereAgain(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east", "tracking/shared")
	run := was.open("delivery", "parcels")
	now := newEnv(t, withRecords)
	now.join("delivery", "parcels/east")
	now.giveBack(was.record(run.ID))
	now.publish(run.ID, protocol.EventAbandoned)
	latest := func() map[string]string {
		out := map[string]string{}
		page := decode[protocol.FootprintPage](t, now.expect(http.StatusOK, http.MethodGet, "/runs/"+run.ID+"/footprint?dispatcher=parcels", nil))
		for _, r := range page.Reports {
			for _, id := range r.Identities {
				out[id] = r.Resolution
			}
		}
		return out
	}
	removed := func(ids ...string) protocol.FootprintEntry {
		return protocol.FootprintEntry{Store: "parcels-db", Locator: "all", Identities: ids, Resolution: protocol.ResolutionRemovedVerified}
	}
	all := expected("parcels-db", "all", "a", "b", "c", "d")
	for i, step := range []struct {
		say  []protocol.FootprintEntry
		want string
	}{
		{[]protocol.FootprintEntry{all}, protocol.ResolutionExpected},
		{[]protocol.FootprintEntry{removed("a", "b"), removed("c", "d")}, protocol.ResolutionRemovedVerified},
		{[]protocol.FootprintEntry{all}, protocol.ResolutionExpected},
		{[]protocol.FootprintEntry{removed("a", "b"), removed("c", "d")}, protocol.ResolutionRemovedVerified},
	} {
		now.footprint(run.ID, "parcels/east", step.say...)
		claims := now.run(run.ID).Claims
		if res := decode[protocol.FootprintResult](t, now.expect(http.StatusOK, http.MethodPost, "/runs/"+run.ID+"/footprint/parcels?instance=east", protocol.FootprintReport{Entries: step.say})); res.Grew || now.run(run.ID).Claims != claims {
			t.Errorf("step %d, said twice, is recorded twice", i)
		}
		for id, got := range latest() {
			if got != step.want {
				t.Errorf("step %d: %s is on record as %s, want %s", i, id, got, step.want)
			}
		}
	}
}

// Without its record key, an orchestrator puts nothing together again: a run that waited for that ends
// as any other does.
func TestARunStopsWaitingWhenTheRecordKeyGoes(t *testing.T) {
	was := newEnv(t, withRecords)
	was.join("delivery", "parcels/east", "tracking/shared")
	run := was.open("delivery", "parcels")
	src, ids := projectSource(60_000)
	was.say(run.ID, "morning", src, ids)
	now := newEnv(t, withRecords)
	now.join("delivery", "parcels/east")
	now.giveBack(was.record(run.ID))
	now.publish(run.ID, protocol.EventAbandoned)

	now.o.sealer = nil
	if err := now.o.distrust(t.Context()); err != nil {
		t.Fatal(err)
	}
	now.clock.advance(time.Minute)
	now.join("delivery", "parcels/east")
	now.expect(http.StatusNoContent, http.MethodPost, "/runs/"+run.ID+"/dispatchers/parcels/status?instance=east",
		protocol.Status{State: protocol.StatusCompleted, FootprintVersion: now.run(run.ID).FootprintVersion})
	now.housekeeping()
	if r := now.run(run.ID); r.State != protocol.StateClosed || !r.Unfinished {
		t.Errorf("the run is %s, unfinished %t, awaiting %+v and %+v", r.State, r.Unfinished, r.Dispatchers, r.Missing)
	}
}

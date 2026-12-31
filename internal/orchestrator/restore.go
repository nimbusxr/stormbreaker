package orchestrator

// Putting runs together again (ADR 0029). An orchestrator that issues run records does not take for
// granted that its database is the one it left: it may be empty, or an older copy. So each time it
// starts:
//
//   - it takes no new runs for one lease, while those who hold records of runs it lost hand them back;
//   - a run whose traffic may still flow, and any run it gets back, is restoring: the orchestrator
//     declares its streams' identities again where they are missing (restoringStreams), and then
//     every instance on it runs its prepare rounds again (restoringRounds), so that what the
//     dispatchers declared is there before any of them cleans up.
//
// A run's state goes on moving forward meanwhile. Only its cleanup waits.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nimbusxr/stormbreaker/protocol"
)

// What a restoring run waits for.
const (
	restoringNot     = 0
	restoringStreams = 1
	restoringRounds  = 2
)

// distrust sets every run whose traffic may still flow restoring, as the orchestrator starts: its
// database may be an older copy than what the suite and the dispatchers were told. A run already in
// cleanup needs none of it, as everything declared before its cleanup opened was written before it,
// unless it was being put together.
func (o *Orchestrator) distrust(ctx context.Context) error {
	return o.tx(ctx, func(tx *sql.Tx) error {
		if !o.issues() {
			for _, drop := range []string{
				`update runs set record_seq = 0, restoring = 0 where record_seq != 0 or restoring != 0`,
				`update run_dispatchers set awaited = 0 where awaited != 0`,
				`update run_project_streams set missing = 0 where missing != 0`,
			} {
				if _, err := tx.ExecContext(ctx, drop); err != nil {
					return err
				}
			}
			return nil
		}
		ids, err := strings0(tx.QueryContext(ctx, `select id from runs where state in (?, ?, ?) or (state = ? and restoring != 0) order by opened_at`,
			protocol.StateOpened, protocol.StateTrafficComplete, protocol.StateSettled, protocol.StateCleanup))
		if err != nil {
			return err
		}
		for _, id := range ids {
			if err := o.restoring(ctx, tx, id, restoringStreams); err != nil {
				return err
			}
			if err := o.bump(ctx, tx, id); err != nil { // a run from before records were issued has none
				return err
			}
			if err := o.logRun(ctx, tx, id, "orchestrator", "started again; every instance runs its prepare rounds again before the run's cleanup opens"); err != nil {
				return err
			}
			r, err := o.runRow(ctx, tx, id)
			if err != nil {
				return err
			}
			if _, err := o.appendEvent(ctx, tx, id, r.group, protocol.EventRestored); err != nil {
				return err
			}
		}
		return nil
	})
}

// restoring sets a run restoring, from phase: no instance on it counts as settled until it says so
// again.
func (o *Orchestrator) restoring(ctx context.Context, q querier, runID string, phase int) error {
	if _, err := q.ExecContext(ctx, `update runs set restoring = ?, restored = 1, restoring_since = ? where id = ?`, phase, millis(o.now()), runID); err != nil {
		return err
	}
	_, err := q.ExecContext(ctx, `update run_dispatchers set state = ?, detail = null, last_status = null where run_id = ? and state in (?, ?)`,
		protocol.InstanceAcknowledged, runID, protocol.InstancePrepared, protocol.InstanceCompleted)
	return err
}

// RestoreRun takes a run's record back from whoever held it, and puts together what is missing of
// the run: all of it, or what an older copy of the store does not have. It only ever adds, and moves
// the run forward, so records can come back in any order, any number of times.
func (o *Orchestrator) RestoreRun(ctx context.Context, runID string, sealed []byte, by string) (*protocol.Run, error) {
	if !o.issues() {
		return nil, refuse(http.StatusGone, "this orchestrator issues no run records, and takes none back: it has no --record-key")
	}
	rec, err := o.sealer.open(runID, sealed)
	if err != nil {
		return nil, refuse(http.StatusUnprocessableEntity, "the record of %s does not open with this orchestrator's record key: another key sealed it, or it was changed", runID)
	}
	if fromMillis(rec.OpenedAt).Add(o.cfg.Retention).Before(o.now()) {
		return nil, refuse(http.StatusGone, "%s opened more than %s ago, the retention: it is over", runID, o.cfg.Retention)
	}
	err = o.decideThenWrite(ctx, func(q querier) (bool, error) { return o.lacks(ctx, q, rec) }, func(tx *sql.Tx) error {
		if lacks, err := o.lacks(ctx, tx, rec); err != nil || !lacks {
			return err
		}
		return o.merge(ctx, tx, rec, by)
	})
	if err != nil {
		return nil, err
	}
	return o.Run(ctx, runID)
}

// lacks says whether the store is missing something of a run that its record has.
func (o *Orchestrator) lacks(ctx context.Context, q querier, rec *runRecord) (bool, error) {
	r, err := o.runRow(ctx, q, rec.Run)
	var ae *apiError
	switch {
	case errors.As(err, &ae) && ae.status == http.StatusNotFound:
		return true, nil
	case err != nil:
		return false, err
	case r.state == protocol.StateClosed:
		return false, nil
	case order[r.state] < order[rec.State], rec.Failed && !r.failed, rec.Abandoned && !r.abandoned, rec.WindowTo != 0 && !r.windowTo.Valid:
		return true, nil
	}
	missing := func(query string, args ...any) (bool, error) {
		var n int
		err := q.QueryRowContext(ctx, query, args...).Scan(&n)
		return n == 0, err
	}
	for _, d := range rec.Dispatchers {
		if no, err := missing(`select count(*) from run_dispatchers where run_id = ? and name = ? and instance = ?`, rec.Run, d.Name, d.Instance); no || err != nil {
			return no, err
		}
	}
	for _, s := range rec.Streams {
		if no, err := missing(`select count(*) from run_streams where run_id = ? and name = ?`, rec.Run, s.Name); no || err != nil {
			return no, err
		}
	}
	for _, s := range rec.Sources {
		if no, err := missing(`select count(*) from run_sources where run_id = ? and stream = ? and store = ? and locator = ? and identities >= ?`, rec.Run, s.Stream, s.Store, s.Locator, s.Identities); no || err != nil {
			return no, err
		}
	}
	for _, s := range rec.Project {
		if no, err := missing(`select count(*) from run_project_streams where run_id = ? and stream = ? and store = ? and locator = ? and identities >= ?`, rec.Run, s.Stream, s.Store, s.Locator, s.Identities); no || err != nil {
			return no, err
		}
	}
	for _, e := range rec.Declared {
		if no, err := missing(`select count(*) from footprint_entries where run_id = ? and dispatcher = ? and instance = ? and store = ? and locator = ? and digest = ?`,
			rec.Run, protocol.Suite, protocol.Suite, e.Store, e.Locator, digest(pack(e.Identities))); no || err != nil {
			return no, err
		}
	}
	return false, nil
}

// merge adds to the store what a run's record has that it does not, and sets the run restoring.
func (o *Orchestrator) merge(ctx context.Context, tx *sql.Tx, rec *runRecord, by string) error {
	now := millis(o.now())
	exec := func(query string, args ...any) error {
		_, err := tx.ExecContext(ctx, query, args...)
		return err
	}
	if err := o.createGroup(ctx, tx, rec.Group); err != nil {
		return err
	}
	// The run's suite has one lease to renew it: after that the run is abandoned, and cleaned up.
	res, err := tx.ExecContext(ctx, `insert into runs (id, group_name, state, initiator, opened_at, window_from, lease_expires_at, footprint_updated_at, footprint_version)
		values (?, ?, ?, ?, ?, ?, ?, ?, ?) on conflict (id) do nothing`,
		rec.Run, rec.Group, rec.State, rec.Initiator, rec.OpenedAt, rec.WindowFrom, now+o.cfg.Lease.Milliseconds(), now, rec.Version)
	if err != nil {
		return err
	}
	whole, _ := res.RowsAffected()
	r, err := o.runRow(ctx, tx, rec.Run)
	if err != nil {
		return err
	}
	state := r.state
	if order[rec.State] > order[state] {
		state = rec.State
	}
	if err := exec(`update runs set state = ?, failed = max(failed, ?), fail_reason = coalesce(fail_reason, ?), abandoned = max(abandoned, ?),
			window_to = coalesce(window_to, ?), record_seq = max(record_seq, ?) + 1, footprint_version = footprint_version + 1,
			cleanup_at = case when ? then coalesce(cleanup_at, ?) end where id = ?`,
		state, rec.Failed, nullString(rec.FailReason), rec.Abandoned, sql.NullInt64{Int64: rec.WindowTo, Valid: rec.WindowTo != 0}, rec.Seq,
		state == protocol.StateCleanup, now, rec.Run); err != nil {
		return err
	}
	for _, d := range rec.Dispatchers {
		if err := exec(`insert into run_dispatchers (run_id, name, instance, required, state) values (?, ?, ?, ?, ?) on conflict do nothing`,
			rec.Run, d.Name, d.Instance, d.Required, protocol.InstanceNotified); err != nil {
			return err
		}
	}
	for _, s := range rec.Streams {
		if err := o.addStream(ctx, tx, rec.Run, rec.Initiator, s); err != nil {
			return err
		}
	}
	for _, s := range rec.Sources {
		if err := exec(`insert into run_sources (run_id, stream, store, locator, definition, files, identities, batch) values (?, ?, ?, ?, ?, ?, ?, ?)
			on conflict do update set identities = max(identities, excluded.identities)`, rec.Run, s.Stream, s.Store, s.Locator, s.Definition, s.Files, s.Identities, s.Batch); err != nil {
			return err
		}
	}
	for hash, files := range rec.Files {
		if err := exec(`insert into run_source_files (run_id, hash, files) values (?, ?, ?) on conflict do nothing`, rec.Run, hash, []byte(files)); err != nil {
			return err
		}
	}
	for _, s := range rec.Project {
		if err := exec(`insert into run_project_streams (run_id, stream, store, locator, digest, first, identities, batch) values (?, ?, ?, ?, ?, ?, ?, ?)
			on conflict do update set identities = max(identities, excluded.identities)`, rec.Run, s.Stream, s.Store, s.Locator, s.Digest, s.First, s.Identities, s.Batch); err != nil {
			return err
		}
	}
	for _, e := range rec.Declared {
		if _, err := o.say(ctx, tx, rec.Run, protocol.Suite, protocol.Suite, e.Stream, e.FootprintEntry, now); err != nil {
			return err
		}
	}
	for _, l := range rec.Lost {
		if err := exec(`insert into run_lost (run_id, store, locator, identities) values (?, ?, ?, ?)
			on conflict do update set identities = max(identities, excluded.identities)`, rec.Run, l.Store, l.Locator, l.Identities); err != nil {
			return err
		}
	}
	if err := o.markMissing(ctx, tx, rec.Run); err != nil {
		return err
	}
	// What the dispatchers declared is in no record: the run is not over before each has been back.
	if err := exec(`update run_dispatchers set awaited = 1 where run_id = ?`, rec.Run); err != nil {
		return err
	}
	if err := o.restoring(ctx, tx, rec.Run, restoringStreams); err != nil {
		return err
	}
	what := "the orchestrator did not have this run, and has it back from the record " + by + " held: it had lost its storage"
	if whole == 0 {
		what = "the orchestrator was missing part of this run, and has it back from the record " + by + " held: it had started on an older copy of its storage"
	}
	o.log.Warn("restoring a run from its record", "run", rec.Run, "group", rec.Group, "by", by, "whole", whole == 1)
	if err := o.logRun(ctx, tx, rec.Run, "orchestrator", what+"; every instance runs its prepare rounds again before its cleanup goes on"); err != nil {
		return err
	}
	_, err = o.appendEvent(ctx, tx, rec.Run, rec.Group, protocol.EventRestored)
	return err
}

// restorers are the runs whose streams this process is declaring again.
type restorers struct {
	mu   sync.Mutex
	by   map[string]bool
	done bool // the orchestrator is closing: no more start
	wg   sync.WaitGroup
}

// close waits for those under way, and lets no more start.
func (w *restorers) close() {
	w.mu.Lock()
	w.done = true
	w.mu.Unlock()
	w.wg.Wait()
}

// restorersAtOnce is how many runs' streams are declared again at once: generating one uses every CPU.
const restorersAtOnce = 2

// restoreRetry is how long a run whose streams could not be declared again waits for another try.
var restoreRetry = 5 * time.Second

// Restore moves the restoring runs on: it declares their streams again, and ends the restoring of
// those whose instances have all settled. A run that went on without an instance it waits for is
// restoring again once that one is back.
func (o *Orchestrator) Restore(ctx context.Context) error {
	if !o.issues() {
		return nil
	}
	if err := o.comeBack(ctx); err != nil {
		return err
	}
	rows, err := o.ro.QueryContext(ctx, `select id, restoring from runs where restoring != 0 and state != ? order by claims, opened_at`, protocol.StateClosed)
	if err != nil {
		return err
	}
	var generate, settle []string
	for rows.Next() {
		var id string
		var phase int
		if err := rows.Scan(&id, &phase); err != nil {
			rows.Close()
			return err
		}
		if phase == restoringStreams {
			generate = append(generate, id)
		} else {
			settle = append(settle, id)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, id := range generate {
		w := &o.restorers
		w.mu.Lock()
		if w.done || w.by[id] || len(w.by) >= restorersAtOnce {
			w.mu.Unlock()
			continue
		}
		if w.by == nil {
			w.by = map[string]bool{}
		}
		w.by[id] = true
		w.wg.Add(1)
		w.mu.Unlock()
		go func() {
			defer w.wg.Done()
			if err := o.declareAgain(ctx, id); err != nil && ctx.Err() == nil {
				o.log.Error("cannot declare a restored run's streams again; trying again", "run", id, "err", err)
				select {
				case <-ctx.Done():
				case <-time.After(restoreRetry):
				}
			}
			w.mu.Lock()
			delete(w.by, id)
			w.mu.Unlock()
		}()
	}
	for _, id := range settle {
		err := o.decideThenWrite(ctx, func(q querier) (bool, error) { _, ok, err := o.settledAgain(ctx, q, id); return ok, err }, func(tx *sql.Tx) error {
			r, ok, err := o.settledAgain(ctx, tx, id)
			if err != nil || !ok {
				return err
			}
			return o.restoredNow(ctx, tx, r)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// declareAgain declares what is missing of a restoring run's streams, and moves it on to its
// instances' rounds. Stopped halfway, it starts over: what it declared before is recognized.
func (o *Orchestrator) declareAgain(ctx context.Context, runID string) error {
	did, err := o.generateMissing(ctx, runID)
	if err != nil {
		return err
	}
	return o.streamsDeclared(ctx, runID, did)
}

// generated is what one pass over a restoring run's streams did.
type generated struct {
	story []string
	// lost is how many identities of a stream the orchestrator cannot generate were missing.
	lost map[recordSourceKey]int64
	took time.Duration
}

type recordSourceKey struct{ stream, store, locator string }

func (s recordSource) key() recordSourceKey { return recordSourceKey{s.Stream, s.Store, s.Locator} }

// generateMissing declares the identities of every stream the run has a source for, and not all of.
func (o *Orchestrator) generateMissing(ctx context.Context, runID string) (*generated, error) {
	r, err := o.runRow(ctx, o.ro, runID)
	if err != nil {
		return nil, err
	}
	sources, err := o.runSources(ctx, o.ro, runID)
	if err != nil {
		return nil, err
	}
	began := o.now()
	did := &generated{lost: map[recordSourceKey]int64{}}
	for _, s := range sources {
		has, err := declared(ctx, o.ro, runID, s.Stream, s.Store, s.Locator)
		if err != nil {
			return nil, err
		}
		if s.Identities > 0 && has >= s.Identities {
			continue
		}
		n, why, err := o.regenerate(ctx, r, s)
		if err != nil {
			return nil, err
		}
		if why != "" {
			did.lost[s.key()] = max(1, s.Identities-has) // how many there were is not known until all are declared
			did.story = append(did.story, fmt.Sprintf("cannot generate the %s stream again: %s", s.Stream, why))
			continue
		}
		did.story = append(did.story, fmt.Sprintf("declared the %s stream's %d identities at %s:%s again, from its definition", s.Stream, n, s.Store, s.Locator))
	}
	did.took = o.now().Sub(began).Round(time.Second)
	return did, nil
}

// streamsDeclared moves a restoring run on to its instances' rounds, unless a record that came back
// since the pass began brought a stream the pass never saw: then the run waits for another pass.
func (o *Orchestrator) streamsDeclared(ctx context.Context, runID string, did *generated) error {
	return o.tx(ctx, func(tx *sql.Tx) error {
		r, err := o.runRow(ctx, tx, runID)
		if err != nil || r.restoring != restoringStreams || r.state == protocol.StateClosed {
			return err
		}
		if len(did.story) > 0 {
			text := strings.Join(did.story, "; ")
			if did.took >= time.Second {
				text += ", in " + did.took.String()
			}
			if err := o.logRun(ctx, tx, runID, "orchestrator", text); err != nil {
				return err
			}
		}
		sources, err := o.runSources(ctx, tx, runID)
		if err != nil {
			return err
		}
		lost := map[[2]string]int64{}
		for _, s := range sources {
			has, err := declared(ctx, tx, runID, s.Stream, s.Store, s.Locator)
			if err != nil {
				return err
			}
			if s.Identities > 0 && has >= s.Identities {
				continue
			}
			n, seen := did.lost[s.key()]
			if !seen {
				return nil
			}
			lost[[2]string{s.Store, s.Locator}] += n
		}
		for k, n := range lost {
			if err := o.lose(ctx, tx, runID, k[0], k[1], n); err != nil {
				return err
			}
		}
		if err := o.markMissing(ctx, tx, runID); err != nil {
			return err
		}
		// The footprint is whole on the suite's side: only a round that begins from here counts.
		if _, err := tx.ExecContext(ctx, `update runs set footprint_updated_at = ?, footprint_version = footprint_version + 1 where id = ?`, millis(o.now()), runID); err != nil {
			return err
		}
		if err := o.restoring(ctx, tx, runID, restoringRounds); err != nil {
			return err
		}
		_, err = o.appendEvent(ctx, tx, runID, r.group, protocol.EventRestored)
		return err
	})
}

// lose says n identities more than are there were declared at a place.
func (o *Orchestrator) lose(ctx context.Context, tx *sql.Tx, runID, store, locator string, n int64) error {
	has, err := declaredAt(ctx, tx, runID, store, locator)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `insert into run_lost (run_id, store, locator, identities) values (?, ?, ?, ?)
		on conflict do update set identities = max(identities, excluded.identities)`, runID, store, locator, n+has)
	return err
}

// markMissing looks at which of the streams only the run's project can generate did not all come back.
// The record holds the identities of a small one, and then nothing of it is missing.
func (o *Orchestrator) markMissing(ctx context.Context, tx *sql.Tx, runID string) error {
	all, err := o.projectStreams(ctx, tx, runID)
	if err != nil || len(all) == 0 {
		return err
	}
	lost, err := o.lostPlaces(ctx, tx, runID)
	if err != nil {
		return err
	}
	for _, s := range all {
		// How many there are is not known until the suite has declared them all: until then the record
		// says how many it had.
		missing := lost[[2]string{s.Store, s.Locator}] > 0
		if s.Identities > 0 {
			has, err := declared(ctx, tx, runID, s.Stream, s.Store, s.Locator)
			if err != nil {
				return err
			}
			if missing = has < s.Identities; missing {
				if err := o.lose(ctx, tx, runID, s.Store, s.Locator, s.Identities-has); err != nil {
					return err
				}
			}
		}
		if missing == s.missing {
			continue
		}
		if _, err := tx.ExecContext(ctx, `update run_project_streams set missing = ? where run_id = ? and stream = ? and store = ? and locator = ?`,
			missing, runID, s.Stream, s.Store, s.Locator); err != nil {
			return err
		}
	}
	return nil
}

// missingStreams are the streams a restored run stays open for.
func (o *Orchestrator) missingStreams(ctx context.Context, q querier, r *runRow) ([]protocol.MissingStream, error) {
	if !r.restored || r.state == protocol.StateClosed {
		return nil, nil
	}
	all, err := o.projectStreams(ctx, q, r.id)
	if err != nil {
		return nil, err
	}
	var out []protocol.MissingStream
	for _, s := range all {
		if !s.missing {
			continue
		}
		seed, err := streamSeed(ctx, q, r.id, s.Stream)
		if err != nil {
			return nil, err
		}
		out = append(out, protocol.MissingStream{Stream: s.Stream, Seed: seed, Store: s.Store, Locator: s.Locator, Identities: s.Identities, Batch: s.Batch, Digest: s.Digest, First: s.First})
	}
	return out, nil
}

func describeMissing(missing []protocol.MissingStream) string {
	out := make([]string, len(missing))
	for i, s := range missing {
		out[i] = fmt.Sprintf("the %s stream's identities at %s:%s", s.Stream, s.Store, s.Locator)
	}
	return strings.Join(out, ", ")
}

// roundsAgain has every instance on a run run its prepare rounds again.
func (o *Orchestrator) roundsAgain(ctx context.Context, tx *sql.Tx, r *runRow) error {
	if err := o.restoring(ctx, tx, r.id, restoringRounds); err != nil {
		return err
	}
	_, err := o.appendEvent(ctx, tx, r.id, r.group, protocol.EventRestored)
	return err
}

// comeBack has every instance run its prepare rounds again on a run that went on without one, now that
// one is back: it declares again what it had, and the others may have to clean up after that too.
func (o *Orchestrator) comeBack(ctx context.Context) error {
	type back struct{ run, name, instance string }
	find := func(q querier) ([]back, error) {
		rows, err := q.QueryContext(ctx, `select rd.run_id, rd.name, rd.instance from run_dispatchers rd
			join runs r on r.id = rd.run_id
			join dispatchers d on d.name = rd.name and d.instance = rd.instance
			where rd.awaited = 1 and r.restoring = ? and r.state != ? and d.lease_expires_at > ? order by rd.run_id, rd.name, rd.instance`,
			restoringNot, protocol.StateClosed, millis(o.now()))
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var all []back
		for rows.Next() {
			var b back
			if err := rows.Scan(&b.run, &b.name, &b.instance); err != nil {
				return nil, err
			}
			all = append(all, b)
		}
		return all, rows.Err()
	}
	return o.decideThenWrite(ctx, func(q querier) (bool, error) { all, err := find(q); return len(all) > 0, err }, func(tx *sql.Tx) error {
		all, err := find(tx)
		if err != nil {
			return err
		}
		names := map[string][]string{}
		for _, b := range all {
			// It is reachable again, so the run waits for its rounds however long they take.
			if _, err := tx.ExecContext(ctx, `update run_dispatchers set state = ?, detail = null, last_status = null where run_id = ? and name = ? and instance = ?`,
				protocol.InstanceAcknowledged, b.run, b.name, b.instance); err != nil {
				return err
			}
			names[b.run] = append(names[b.run], b.name+"/"+b.instance)
		}
		for run, who := range names {
			r, err := o.runRow(ctx, tx, run)
			if err != nil {
				return err
			}
			if err := o.logRun(ctx, tx, run, "orchestrator", strings.Join(who, ", ")+" "+plural(int64(len(who)), "is", "are")+" back; every instance runs its prepare rounds again"); err != nil {
				return err
			}
			if err := o.roundsAgain(ctx, tx, r); err != nil {
				return err
			}
		}
		return nil
	})
}

// regenerate declares a stream's identities at a place again, in the reports the suite made. why says
// what kept it from it, when trying again would not help.
func (o *Orchestrator) regenerate(ctx context.Context, r *runRow, s recordSource) (n int64, why string, err error) {
	var packed []byte
	if err := o.ro.QueryRowContext(ctx, `select files from run_source_files where run_id = ? and hash = ?`, r.id, s.Files).Scan(&packed); err != nil {
		return 0, "", err
	}
	files := map[string]string{}
	if err := json.Unmarshal(packed, &files); err != nil {
		return 0, err.Error(), nil //nolint:nilerr // trying again would read the same
	}
	st, err := o.openSource(ctx, o.ro, r, s, files)
	if err != nil {
		return 0, err.Error(), nil //nolint:nilerr // so would this
	}
	var stored error
	_, err = st.Identities(s.Batch, func(ids []string) error {
		if stored = o.mustHaveRoom("declarations"); stored != nil {
			return stored // the reserve is for cleaning up: the run waits for room
		}
		stored = o.tx(ctx, func(tx *sql.Tx) error {
			_, err := o.say(ctx, tx, r.id, protocol.Suite, protocol.Suite, s.Stream,
				protocol.FootprintEntry{Store: s.Store, Locator: s.Locator, Identities: ids, Resolution: protocol.ResolutionExpected}, millis(o.now()))
			return err
		})
		n += int64(len(ids))
		return stored
	})
	switch {
	case stored != nil:
		return n, "", stored
	case err != nil:
		return n, err.Error(), nil //nolint:nilerr // why it cannot is the answer
	case s.Identities == 0:
		// The store was lost while the suite declared them: now it is known how many there are.
		return n, "", o.tx(ctx, func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `update run_sources set identities = ? where run_id = ? and stream = ? and store = ? and locator = ? and identities = 0`,
				n, r.id, s.Stream, s.Store, s.Locator)
			return err
		})
	case n != s.Identities:
		return n, fmt.Sprintf("it generates %d identities, and the suite declared %d", n, s.Identities), nil
	}
	return n, "", nil
}

// settledAgain says whether every instance on a restoring run has settled again on its footprint as
// it is, or is gone. One that is blocked, or whose hook fails, is waited for: a cleanup that went on
// without its declarations would leave what they name behind. The cleanup deadline bounds the wait.
// An unreachable one has the readiness timeout to come back in, as whatever took the orchestrator's
// storage may have taken the dispatcher with it. After that the others clean up without it, and the
// run stays open for it (comeBack).
func (o *Orchestrator) settledAgain(ctx context.Context, q querier, runID string) (*runRow, bool, error) {
	r, err := o.runRow(ctx, q, runID)
	if err != nil || r.restoring != restoringRounds || r.state == protocol.StateClosed {
		return nil, false, err
	}
	ds, err := o.runDispatchers(ctx, q, runID)
	if err != nil {
		return nil, false, err
	}
	waited := millis(o.now()) > r.restoringSince.Int64+o.cfg.ReadinessTimeout.Milliseconds()
	return r, !slices.ContainsFunc(ds, func(d runDispatcherRow) bool {
		if d.state == protocol.InstanceUnreachable {
			return !waited
		}
		return d.state != protocol.InstancePrepared || d.footprintVersion < r.footprintVersion
	}), nil
}

// restoredNow ends a run's restoring: it goes on from the state it is in. A cleanup that was called
// for meanwhile opens now, for its hold and its deadline.
func (o *Orchestrator) restoredNow(ctx context.Context, tx *sql.Tx, r *runRow) error {
	if _, err := tx.ExecContext(ctx, `update runs set restoring = ?, cleanup_at = case when state = ? and cleanup_at >= restoring_since then ? else cleanup_at end where id = ?`,
		restoringNot, protocol.StateCleanup, millis(o.now()), r.id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `update run_dispatchers set awaited = 0 where run_id = ? and state = ?`, r.id, protocol.InstancePrepared); err != nil {
		return err
	}
	ds, err := o.runDispatchers(ctx, tx, r.id)
	if err != nil {
		return err
	}
	missing, err := o.missingStreams(ctx, tx, r)
	if err != nil {
		return err
	}
	var away []string
	for _, d := range ds {
		if d.awaited {
			away = append(away, d.name+"/"+d.instance)
		}
	}
	text := "every instance has settled again"
	if len(away) > 0 {
		text = "every instance that is there has settled again"
	}
	if r.state == protocol.StateCleanup {
		text += "; cleanup goes on"
	} else {
		text += "; the run goes on"
	}
	until := fmt.Sprintf(", until the cleanup deadline (%s)", o.cfg.CleanupDeadline)
	if len(away) > 0 {
		text += ". The run stays open for " + strings.Join(away, ", ") + " to come back and clean up" + until
	}
	if len(missing) > 0 {
		text += ". It stays open for " + describeMissing(missing) + ", which were lost and which only its project can generate again" + until +
			": run `axx stormbreaker restore " + r.id + "` there, at the commit the suite ran at"
	}
	if err := o.logRun(ctx, tx, r.id, "orchestrator", text); err != nil {
		return err
	}
	_, err = o.appendEvent(ctx, tx, r.id, r.group, protocol.EventRestored)
	return err
}

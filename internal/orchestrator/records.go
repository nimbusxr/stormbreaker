package orchestrator

// Run records (ADR 0029): what a run is put together again from when the orchestrator loses its
// storage. A run's identities come from small files, a seed and a window, so a run of millions fits
// in a few kilobytes. The orchestrator issues the record, sealed; the suite and the run's dispatchers
// keep it, and hand it back to an orchestrator that started again. Restoring is in restore.go.

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"sync"

	"github.com/nimbusxr/stormbreaker/protocol"
	"github.com/nimbusxr/stormbreaker/streams"
)

// RecordKeyMin is the fewest characters a record key may have.
const RecordKeyMin = 32

// recordDeclaredLimit is the most the identities a record holds by value may weigh: those the suite
// declared by hand, or from a stream the orchestrator cannot generate. Every dispatcher on the run
// keeps the record in memory, so past this only their number is in it.
const recordDeclaredLimit = 1 << 20

// sealer seals run records, and opens the ones it sealed (AES-256-GCM).
type sealer struct{ aead cipher.AEAD }

func newSealer(key string) (*sealer, error) {
	if len(key) < RecordKeyMin {
		return nil, fmt.Errorf("the record key has %d characters; it needs at least %d (openssl rand -base64 32)", len(key), RecordKeyMin)
	}
	k, err := hkdf.Key(sha256.New, []byte(key), nil, "stormbreaker run records", 32)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(k)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &sealer{aead: aead}, nil
}

// runRecord is what a sealed record holds. Times are Unix milliseconds.
type runRecord struct {
	Run        string `json:"run"`
	Seq        int64  `json:"seq"`
	Group      string `json:"group"`
	Initiator  string `json:"initiator"`
	State      string `json:"state"`
	Failed     bool   `json:"failed,omitempty"`
	FailReason string `json:"failReason,omitempty"`
	Abandoned  bool   `json:"abandoned,omitempty"`
	OpenedAt   int64  `json:"openedAt"`
	WindowFrom int64  `json:"windowFrom"`
	WindowTo   int64  `json:"windowTo,omitempty"`
	// Version is the footprint's when the record was issued.
	Version     int64                `json:"version"`
	Dispatchers []recordDispatcher   `json:"dispatchers"`
	Streams     []protocol.StreamRef `json:"streams,omitempty"`
	Sources     []recordSource       `json:"sources,omitempty"`
	// Files are the sources' specs, as JSON, by their SHA-256.
	Files map[string]json.RawMessage `json:"files,omitempty"`
	// Project are the streams only the run's project can generate.
	Project []projectStream `json:"project,omitempty"`
	// Declared are the identities held by value, a report at a time, as the suite made them.
	Declared []recordReport `json:"declared,omitempty"`
	// Lost are the places where some did not fit, and how many the suite declared there in all.
	Lost []recordPlace `json:"lost,omitempty"`
}

type recordDispatcher struct {
	Name     string `json:"name"`
	Instance string `json:"instance"`
	Required bool   `json:"required,omitempty"`
}

type recordSource struct {
	Stream     string `json:"stream"`
	Store      string `json:"store"`
	Locator    string `json:"locator"`
	Definition string `json:"definition"`
	Files      string `json:"files"`
	Identities int64  `json:"identities"`
	Batch      int    `json:"batch"`
}

// projectStream is a stream only the run's project can generate, and where its identities are declared.
type projectStream struct {
	Stream     string `json:"stream"`
	Store      string `json:"store"`
	Locator    string `json:"locator"`
	Digest     string `json:"digest"`
	First      string `json:"first,omitempty"`
	Identities int64  `json:"identities"` // 0 until the suite has declared them all
	Batch      int    `json:"batch"`
	missing    bool
}

// recordReport is a report of the suite's, and the stream it is from, if it is from one.
type recordReport struct {
	Stream string `json:"stream,omitempty"`
	protocol.FootprintEntry
}

type recordPlace struct {
	Store      string `json:"store"`
	Locator    string `json:"locator"`
	Identities int64  `json:"identities"`
}

func (s *sealer) seal(r *runRecord) ([]byte, error) {
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	if err := json.NewEncoder(z).Encode(r); err != nil {
		return nil, err
	}
	if err := z.Close(); err != nil {
		return nil, err
	}
	return s.aead.Seal(nil, nil, b.Bytes(), []byte(r.Run)), nil
}

// open opens the sealed record of a run. One this key did not seal, or that was sealed for another
// run, does not open.
func (s *sealer) open(runID string, sealed []byte) (*runRecord, error) {
	b, err := s.aead.Open(nil, nil, sealed, []byte(runID))
	if err != nil {
		return nil, err
	}
	z, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	var r runRecord
	if err := json.NewDecoder(io.LimitReader(z, 256<<20)).Decode(&r); err != nil {
		return nil, err
	}
	return &r, nil
}

// recordBook keeps the records of unfinished runs as last sealed: every dispatcher instance on a run
// asks for the same one.
type recordBook struct {
	mu sync.Mutex
	by map[string]*protocol.RunRecord
}

func (b *recordBook) get(runID string, seq int64) *protocol.RunRecord {
	b.mu.Lock()
	defer b.mu.Unlock()
	if r := b.by[runID]; r != nil && r.Seq == seq {
		return r
	}
	return nil
}

func (b *recordBook) set(r *protocol.RunRecord) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.by == nil {
		b.by = map[string]*protocol.RunRecord{}
	}
	if had := b.by[r.RunID]; had == nil || had.Seq < r.Seq {
		b.by[r.RunID] = r
	}
}

func (b *recordBook) drop(runID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.by, runID)
}

// issues says whether this orchestrator issues run records: it has a key to seal them with.
func (o *Orchestrator) issues() bool { return o.sealer != nil }

// bump says the run's record changed: whoever holds it reads it again, and the readiness gate waits
// for the required instances to hold it as it is now.
func (o *Orchestrator) bump(ctx context.Context, q querier, runID string) error {
	if !o.issues() {
		return nil
	}
	_, err := q.ExecContext(ctx, `update runs set record_seq = record_seq + 1 where id = ?`, runID)
	return err
}

// Record is a run's record as it is now, sealed.
func (o *Orchestrator) Record(ctx context.Context, runID string) (*protocol.RunRecord, error) {
	if !o.issues() {
		return nil, refuse(http.StatusNotFound, "this orchestrator issues no run records: it has no --record-key")
	}
	var rec *runRecord
	var held *protocol.RunRecord
	err := o.read(ctx, func(q querier) error {
		r, err := o.runRow(ctx, q, runID)
		if err != nil {
			return err
		}
		if r.state == protocol.StateClosed {
			return refuse(http.StatusGone, "%s is closed: there is nothing left to restore", runID)
		}
		if held = o.recordsHeld.get(runID, r.recordSeq); held != nil {
			return nil
		}
		rec, err = o.gather(ctx, q, r)
		return err
	})
	if err != nil || held != nil {
		return held, err
	}
	sealed, err := o.sealer.seal(rec)
	if err != nil {
		return nil, err
	}
	out := &protocol.RunRecord{RunID: runID, Seq: rec.Seq, Sealed: sealed}
	o.recordsHeld.set(out)
	return out, nil
}

// gather reads what a run's record holds.
func (o *Orchestrator) gather(ctx context.Context, q querier, r *runRow) (*runRecord, error) {
	rec := &runRecord{
		Run: r.id, Seq: r.recordSeq, Group: r.group, Initiator: r.initiator, State: r.state, Failed: r.failed, FailReason: r.failReason.String,
		Abandoned: r.abandoned, OpenedAt: r.openedAt, WindowFrom: r.windowFrom, WindowTo: r.windowTo.Int64, Version: r.footprintVersion,
		Files: map[string]json.RawMessage{},
	}
	ds, err := o.runDispatchers(ctx, q, r.id)
	if err != nil {
		return nil, err
	}
	for _, d := range ds {
		rec.Dispatchers = append(rec.Dispatchers, recordDispatcher{Name: d.name, Instance: d.instance, Required: d.required})
	}
	if rec.Streams, err = o.runStreams(ctx, q, r.id); err != nil {
		return nil, err
	}
	if rec.Sources, err = o.runSources(ctx, q, r.id); err != nil {
		return nil, err
	}
	for _, s := range rec.Sources {
		if _, ok := rec.Files[s.Files]; ok {
			continue
		}
		var b []byte
		if err := q.QueryRowContext(ctx, `select files from run_source_files where run_id = ? and hash = ?`, r.id, s.Files).Scan(&b); err != nil {
			return nil, err
		}
		rec.Files[s.Files] = b
	}
	if rec.Project, err = o.projectStreams(ctx, q, r.id); err != nil {
		return nil, err
	}
	missing, err := o.lostPlaces(ctx, q, r.id)
	if err != nil {
		return nil, err
	}
	partly := map[[2]string]bool{}
	for k := range missing {
		partly[k] = true
	}
	// What the suite declared that no source gives: by value while it fits, then by its number.
	rows, err := q.QueryContext(ctx, `select e.id, coalesce(e.stream, ''), e.store, e.locator, length(b.identities) from footprint_entries e
		join footprint_blobs b on b.entry_id = e.id
		where e.run_id = ? and e.dispatcher = ? and e.resolution = ? and not exists
			(select 1 from run_sources s where s.run_id = e.run_id and s.stream = e.stream and s.store = e.store and s.locator = e.locator)
		order by e.id`, r.id, protocol.Suite, protocol.ResolutionExpected)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	weight := 0
	var fit []int64
	for rows.Next() {
		e := recordReport{FootprintEntry: protocol.FootprintEntry{Resolution: protocol.ResolutionExpected}}
		var id int64
		var weighs int
		if err := rows.Scan(&id, &e.Stream, &e.Store, &e.Locator, &weighs); err != nil {
			return nil, err
		}
		if weight += weighs; weight > recordDeclaredLimit {
			partly[[2]string{e.Store, e.Locator}] = true
			continue
		}
		fit = append(fit, id)
		rec.Declared = append(rec.Declared, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	for i, id := range fit {
		var packed []byte
		if err := q.QueryRowContext(ctx, `select identities from footprint_blobs where entry_id = ?`, id).Scan(&packed); err != nil {
			return nil, err
		}
		unpack(packed, func(id string) { rec.Declared[i].Identities = append(rec.Declared[i].Identities, id) })
	}
	for k := range partly {
		n, err := declaredAt(ctx, q, r.id, k[0], k[1])
		if err != nil {
			return nil, err
		}
		rec.Lost = append(rec.Lost, recordPlace{Store: k[0], Locator: k[1], Identities: n + missing[k]})
	}
	return rec, nil
}

func (o *Orchestrator) runStreams(ctx context.Context, q querier, runID string) ([]protocol.StreamRef, error) {
	rows, err := q.QueryContext(ctx, `select name, seed from run_streams where run_id = ? order by name`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []protocol.StreamRef{}
	for rows.Next() {
		var s protocol.StreamRef
		if err := rows.Scan(&s.Name, &s.Seed); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (o *Orchestrator) runSources(ctx context.Context, q querier, runID string) ([]recordSource, error) {
	rows, err := q.QueryContext(ctx, `select stream, store, locator, definition, files, identities, batch from run_sources
		where run_id = ? order by stream, store, locator`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recordSource
	for rows.Next() {
		var s recordSource
		if err := rows.Scan(&s.Stream, &s.Store, &s.Locator, &s.Definition, &s.Files, &s.Identities, &s.Batch); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (o *Orchestrator) projectStreams(ctx context.Context, q querier, runID string) ([]projectStream, error) {
	rows, err := q.QueryContext(ctx, `select stream, store, locator, digest, first, identities, batch, missing from run_project_streams
		where run_id = ? order by stream, store, locator`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []projectStream
	for rows.Next() {
		var s projectStream
		if err := rows.Scan(&s.Stream, &s.Store, &s.Locator, &s.Digest, &s.First, &s.Identities, &s.Batch, &s.missing); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// lostPlaces are how many identities a restored run came back without, by place, that the suite has
// not declared again since.
func (o *Orchestrator) lostPlaces(ctx context.Context, q querier, runID string) (map[[2]string]int64, error) {
	rows, err := q.QueryContext(ctx, `select store, locator, identities from run_lost where run_id = ?`, runID)
	if err != nil {
		return nil, err
	}
	out := map[[2]string]int64{}
	for rows.Next() {
		var k [2]string
		var n int64
		if err := rows.Scan(&k[0], &k[1], &n); err != nil {
			rows.Close()
			return nil, err
		}
		out[k] = n
	}
	rows.Close()
	for k, n := range out {
		has, err := declaredAt(ctx, q, runID, k[0], k[1])
		if err != nil {
			return nil, err
		}
		if out[k] = n - has; out[k] <= 0 {
			delete(out, k)
		}
	}
	return out, rows.Err()
}

// declaredAt is how many identities the suite has declared at a place.
func declaredAt(ctx context.Context, q querier, runID, store, locator string) (int64, error) {
	var n int64
	err := q.QueryRowContext(ctx, `select coalesce(sum(identity_count), 0) from footprint_entries indexed by footprint_said
		where run_id = ? and dispatcher = ? and instance = ? and store = ? and locator = ? and resolution = ?`,
		runID, protocol.Suite, protocol.Suite, store, locator, protocol.ResolutionExpected).Scan(&n)
	return n, err
}

// sayLost marks a run that closes without identities its suite declared, which came back with neither
// its record nor its suite: nobody was asked to clean them up.
func (o *Orchestrator) sayLost(ctx context.Context, q querier, runID string) error {
	lost, err := o.lostPlaces(ctx, q, runID)
	if err != nil || len(lost) == 0 {
		return err
	}
	for k, n := range lost {
		if err := o.logRun(ctx, q, runID, "orchestrator", fmt.Sprintf("%d identities the suite declared at %s:%s were lost with the orchestrator's storage: they were too many for the run's record, "+
			"and the suite did not declare them again, so nobody cleaned them up", n, k[0], k[1])); err != nil {
			return err
		}
	}
	_, err = q.ExecContext(ctx, `update runs set unfinished = 1 where id = ?`, runID)
	return err
}

// declared is how many identities the suite has declared from a stream at a place.
func declared(ctx context.Context, q querier, runID, stream, store, locator string) (int64, error) {
	var n int64
	err := q.QueryRowContext(ctx, `select coalesce(sum(identity_count), 0) from footprint_entries indexed by footprint_said
		where run_id = ? and dispatcher = ? and instance = ? and store = ? and locator = ? and stream = ? and resolution = ?`,
		runID, protocol.Suite, protocol.Suite, store, locator, stream, protocol.ResolutionExpected).Scan(&n)
	return n, err
}

// defaultBatch is how many identities a stream is declared by, where its suite does not say.
const defaultBatch = 25_000

// sourced is whether what a report declares is in the run's record already: its stream's source is.
func sourced(ctx context.Context, q querier, runID string, rep protocol.FootprintReport) (bool, error) {
	if rep.Stream == "" {
		return false, nil
	}
	for _, e := range rep.Entries {
		var has bool
		if err := q.QueryRowContext(ctx, `select exists(select 1 from run_sources where run_id = ? and stream = ? and store = ? and locator = ?)`,
			runID, rep.Stream, e.Store, e.Locator).Scan(&has); err != nil || !has {
			return false, err
		}
	}
	return true, nil
}

// errEnough stops generating a stream once there is enough of it.
var errEnough = errors.New("enough")

// SetStreamSource takes what a stream the suite declared at a place is generated from, for the run's
// record. Whether it can generate the stream itself it finds out by making the suite's first report
// there again, and comparing. One it cannot, it knows the project's sources of by their digest.
func (o *Orchestrator) SetStreamSource(ctx context.Context, runID, stream string, src protocol.StreamSource) (*protocol.StreamKept, error) {
	if blank(src.Store) || blank(src.Locator) || src.Definition == "" || src.Identities < 0 || src.Batch < 0 {
		return nil, refuse(http.StatusBadRequest, "a stream's source has its definition, the store and locator its identities were declared at, and how many there are")
	}
	r, err := o.runRow(ctx, o.ro, runID)
	if err != nil {
		return nil, err
	}
	if r.state == protocol.StateClosed {
		return nil, refuse(http.StatusConflict, "%s is closed", runID)
	}
	if !o.issues() {
		return &protocol.StreamKept{Why: "this orchestrator issues no run records"}, nil
	}
	// One the run has already, a restored run's say, is not looked at again: only whether all it
	// gives is there.
	var known int64
	switch err := o.ro.QueryRowContext(ctx, `select identities from run_sources where run_id = ? and stream = ? and store = ? and locator = ?`,
		runID, stream, src.Store, src.Locator).Scan(&known); {
	case err == nil && (known == src.Identities || src.Identities == 0):
		return &protocol.StreamKept{Regenerates: true}, nil
	case err != nil && !errors.Is(err, sql.ErrNoRows):
		return nil, err
	}
	files, err := json.Marshal(src.Files)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(files)
	s := recordSource{Stream: stream, Store: src.Store, Locator: src.Locator, Definition: src.Definition, Files: hex.EncodeToString(sum[:]), Identities: src.Identities, Batch: src.Batch}
	why := ""
	if s.Batch, why, err = o.regenerates(ctx, r, s, src.Files); err != nil {
		return nil, err
	}
	return &protocol.StreamKept{Regenerates: why == "", Why: why}, o.tx(ctx, func(tx *sql.Tx) error {
		if why != "" {
			return o.setProjectStream(ctx, tx, r.id, projectStream{Stream: stream, Store: s.Store, Locator: s.Locator, Digest: src.Digest(), First: src.First, Identities: s.Identities, Batch: s.Batch}, why)
		}
		if _, err := tx.ExecContext(ctx, `insert or replace into run_sources (run_id, stream, store, locator, definition, files, identities, batch)
			values (?, ?, ?, ?, ?, ?, ?, ?)`, runID, s.Stream, s.Store, s.Locator, s.Definition, s.Files, s.Identities, s.Batch); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `insert into run_source_files (run_id, hash, files) values (?, ?, ?) on conflict do nothing`, runID, s.Files, files); err != nil {
			return err
		}
		has, err := declared(ctx, tx, runID, s.Stream, s.Store, s.Locator)
		if err != nil {
			return err
		}
		if has < s.Identities {
			// The orchestrator started on an older copy of its store while the suite declared
			// them: it declares what is missing itself.
			if err := o.restoring(ctx, tx, runID, restoringStreams); err != nil {
				return err
			}
		}
		if err := o.bump(ctx, tx, runID); err != nil {
			return err
		}
		_, err = o.appendEvent(ctx, tx, runID, r.group, protocol.EventRecordUpdated)
		return err
	})
}

// setProjectStream keeps what the run's project can generate a stream again from, and what tells it
// that it generates the same. A stream the run was missing it has back once all of it is declared.
func (o *Orchestrator) setProjectStream(ctx context.Context, tx *sql.Tx, runID string, s projectStream, why string) error {
	r, err := o.runRow(ctx, tx, runID)
	if err != nil {
		return err
	}
	place := []any{runID, s.Stream, s.Store, s.Locator}
	var known int64
	var missing bool
	err = tx.QueryRowContext(ctx, `select identities, missing from run_project_streams where run_id = ? and stream = ? and store = ? and locator = ?`, place...).Scan(&known, &missing)
	had := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if !had || (s.Identities > 0 && s.Identities != known) {
		if _, err := tx.ExecContext(ctx, `insert into run_project_streams (run_id, stream, store, locator, digest, first, identities, batch) values (?, ?, ?, ?, ?, ?, ?, ?)
			on conflict do update set digest = excluded.digest, first = excluded.first, identities = excluded.identities, batch = excluded.batch`,
			append(place, s.Digest, s.First, s.Identities, s.Batch)...); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `delete from run_sources where run_id = ? and stream = ? and store = ? and locator = ?`, place...); err != nil {
			return err
		}
		if !had {
			if err := o.logRun(ctx, tx, runID, "orchestrator", fmt.Sprintf("cannot generate the %s stream itself (%s): the run's record holds its identities while they are few, and past that only the suite, or its project, can declare them again", s.Stream, why)); err != nil {
				return err
			}
		}
		if err := o.bump(ctx, tx, runID); err != nil {
			return err
		}
		if _, err := o.appendEvent(ctx, tx, runID, r.group, protocol.EventRecordUpdated); err != nil {
			return err
		}
	}
	if !missing || s.Identities == 0 {
		return nil
	}
	has, err := declared(ctx, tx, runID, s.Stream, s.Store, s.Locator)
	if err != nil || has < s.Identities {
		return err
	}
	if _, err := tx.ExecContext(ctx, `update run_project_streams set missing = 0 where run_id = ? and stream = ? and store = ? and locator = ?`, place...); err != nil {
		return err
	}
	if err := o.logRun(ctx, tx, runID, "orchestrator", fmt.Sprintf("has the %s stream's %d identities at %s:%s again; every instance runs its prepare rounds again", s.Stream, s.Identities, s.Store, s.Locator)); err != nil {
		return err
	}
	if r.restoring == restoringStreams {
		return nil // the rounds are still to come
	}
	return o.roundsAgain(ctx, tx, r)
}

// streamSeed is the seed the run generates a stream from: its id, unless the suite said another.
func streamSeed(ctx context.Context, q querier, runID, stream string) (string, error) {
	seed := runID
	err := q.QueryRowContext(ctx, `select seed from run_streams where run_id = ? and name = ?`, runID, stream).Scan(&seed)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return seed, err
}

// openSource opens a source's stream for its run.
func (o *Orchestrator) openSource(ctx context.Context, q querier, r *runRow, s recordSource, files map[string]string) (*streams.Stream, error) {
	seed, err := streamSeed(ctx, q, r.id, s.Stream)
	if err != nil {
		return nil, err
	}
	work := ""
	if o.cfg.DB != ":memory:" {
		work = filepath.Dir(o.cfg.DB) // the one place the orchestrator is sure to have room and leave to write
	}
	return streams.OpenSources(work, s.Stream, []byte(s.Definition), files, streams.Options{Seed: seed, Run: r.id, Window: fromMillis(r.windowFrom)})
}

// regenerates says why the orchestrator cannot generate a stream as the suite did ("" when it can),
// and how many identities each of the suite's reports holds.
func (o *Orchestrator) regenerates(ctx context.Context, r *runRow, s recordSource, files map[string]string) (batch int, why string, err error) {
	if s.Identities == 0 { // nothing to compare with yet: whether it generates at all
		batch = s.Batch
		if batch == 0 {
			batch = defaultBatch
		}
		st, err := o.openSource(ctx, o.ro, r, s, files)
		if err == nil {
			if _, err = st.Identities(1, func([]string) error { return errEnough }); errors.Is(err, errEnough) {
				err = nil
			}
		}
		if err != nil {
			return batch, err.Error(), nil //nolint:nilerr // why it cannot is the answer
		}
		return batch, "", nil
	}
	// Every report of a stream but its last holds as many identities: a suite that does not say how
	// many made its largest of them.
	place := []any{r.id, protocol.Suite, protocol.Suite, s.Store, s.Locator}
	if err := o.ro.QueryRowContext(ctx, `select coalesce(max(identity_count), 0) from footprint_entries indexed by footprint_said
		where run_id = ? and dispatcher = ? and instance = ? and store = ? and locator = ? and stream = ?`, append(place, s.Stream)...).Scan(&batch); err != nil {
		return 0, "", err
	}
	if batch > 0 && s.Batch > 0 {
		batch = s.Batch
	}
	if batch == 0 {
		return 0, "", refuse(http.StatusConflict, "%s has no identities declared from the %s stream at %s:%s: declare them first, naming the stream", r.id, s.Stream, s.Store, s.Locator)
	}
	st, err := o.openSource(ctx, o.ro, r, s, files)
	if err != nil {
		return batch, err.Error(), nil //nolint:nilerr // why it cannot is the answer
	}
	var first int64
	if _, err = st.Identities(batch, func(ids []string) error {
		first = digest(pack(ids))
		return errEnough
	}); err != nil && !errors.Is(err, errEnough) {
		return batch, err.Error(), nil //nolint:nilerr // why it cannot is the answer
	}
	var same bool
	err = o.ro.QueryRowContext(ctx, `select exists(select 1 from footprint_entries
		where run_id = ? and dispatcher = ? and instance = ? and store = ? and locator = ? and digest = ?)`, append(place, first)...).Scan(&same)
	switch {
	case err != nil:
		return batch, "", err
	case !same:
		return batch, "it generates other identities than the suite did", nil
	}
	return batch, "", nil
}

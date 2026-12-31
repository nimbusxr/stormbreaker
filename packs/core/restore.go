package sbcore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/nimbusxr/stormbreaker/protocol"
	"github.com/nimbusxr/stormbreaker/streams"
)

// An orchestrator can lose its storage in the middle of a run (ADR 0029). The run's dispatchers can
// give it back what they were given, the run's record. The suite can do better while it lives: it
// knows everything it declared and published, the last second's too. So it keeps the record, and
// what it said since, and says it all again to an orchestrator that started again.

// holding is what the suite keeps of its run for that.
type holding struct {
	recovering sync.Mutex // one goroutine tells the orchestrator again

	mu        sync.Mutex
	start     string // the start of the orchestrator that has all the suite said
	record    *protocol.RunRecord
	unwritten bool // its file could not be written; said once
	hand      []declaration
	binds     []*binding
	published []string
}

// declaration is a report of identities declared by hand.
type declaration struct {
	store, locator string
	identities     []string
}

// binding is a stream the run is bound to, and where its identities are declared.
type binding struct {
	name, store, locator string
	stream               *streams.Stream
	source               protocol.StreamSource
}

// issued says whether the orchestrator issues run records: the suite holds one from the start.
func (h *holding) issued() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.record != nil
}

// call makes a call to the orchestrator about the run. It waits out one that does not answer, and
// tells one that started again, or lost the run, all it should know before going on.
func (r *Run) call(ctx context.Context, fn func() error) error {
	return throughRestarts(ctx, func() error { return r.try(ctx, fn) })
}

// try is call once: what it makes of an orchestrator that does not answer is the caller's.
func (r *Run) try(ctx context.Context, fn func() error) error {
	err := fn()
	if !r.strayed(err) {
		return err
	}
	if told := r.tellAgain(ctx); told != nil {
		return told
	}
	if err != nil {
		return fn()
	}
	return nil
}

// strayed says whether the orchestrator that gave err, or none, may be missing something of the run.
func (r *Run) strayed(err error) bool {
	r.held.mu.Lock()
	defer r.held.mu.Unlock()
	if r.held.record == nil {
		return false
	}
	start := r.client.Start()
	return protocol.StatusOf(err) == http.StatusNotFound || (start != "" && start != r.held.start)
}

// tellAgain hands the run's record back, and says again everything the suite said, which changes
// nothing the orchestrator has.
func (r *Run) tellAgain(ctx context.Context) error {
	h := &r.held
	h.recovering.Lock()
	defer h.recovering.Unlock()
	for {
		h.mu.Lock()
		had, record := h.start, h.record
		h.mu.Unlock()
		if record == nil {
			return fmt.Errorf("run %s is lost: the orchestrator lost its storage, and does not take the run's record back", r.id)
		}
		if r.client.Start() == had {
			// Another goroutine told it all already, unless it lost the run since.
			if _, err := r.client.Run(ctx, r.id); protocol.StatusOf(err) != http.StatusNotFound {
				return err
			}
		}
		back := *record
		back.By = "the suite"
		run, err := r.client.Restore(ctx, back)
		switch protocol.StatusOf(err) {
		case http.StatusGone, http.StatusUnprocessableEntity:
			h.mu.Lock()
			h.record = nil
			h.mu.Unlock()
			return fmt.Errorf("run %s is lost: the orchestrator does not take its record back: %w", r.id, err)
		}
		if err != nil {
			return err
		}
		if run.Done() {
			// It has the run, closed: there is nothing left to say of it.
			h.mu.Lock()
			h.start = run.Start
			h.mu.Unlock()
			return nil
		}
		r.sc.Log("stormbreaker: the orchestrator started again; giving it run %s back", r.id)
		// Saying it all can take longer than the run's lease, which the suite is there to keep.
		stop := r.beat(ctx)
		err = r.sayAgain(ctx)
		stop()
		if err != nil {
			return err
		}
		if err := r.client.Heartbeat(ctx, r.id); err != nil && protocol.StatusOf(err) != http.StatusGone {
			return err
		}
		now, err := r.client.Run(ctx, r.id)
		if err != nil {
			return err
		}
		if now.Start != run.Start {
			continue // it started again meanwhile
		}
		h.mu.Lock()
		h.start = now.Start
		h.mu.Unlock()
		r.keep(ctx, now)
		return nil
	}
}

// beat renews the run's lease at once, and then as often as the scenario does, until it is stopped.
func (r *Run) beat(ctx context.Context) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			_ = r.client.Heartbeat(ctx, r.id) // one that fails is followed by the next
			select {
			case <-ctx.Done():
				return
			case <-time.After(r.settings.heartbeat):
			}
		}
	}()
	return func() { cancel(); <-done }
}

// sayAgain says again what the suite declared and published, in the order it did.
func (r *Run) sayAgain(ctx context.Context) error {
	h := &r.held
	h.mu.Lock()
	hand, binds, published := h.hand[:len(h.hand):len(h.hand)], h.binds[:len(h.binds):len(h.binds)], h.published[:len(h.published):len(h.published)]
	h.mu.Unlock()
	for _, d := range hand {
		if err := r.reportOnce(ctx, d.store, d.locator, "", d.identities); err != nil {
			return err
		}
	}
	for _, b := range binds {
		if err := r.client.AddStream(ctx, r.id, protocol.StreamRef{Name: b.name, Seed: r.id}); err != nil {
			return err
		}
		// Where the orchestrator has the stream's source, from the record, it declares the stream
		// itself. Where it does not, or cannot, the suite does.
		h.mu.Lock()
		source := b.source
		h.mu.Unlock()
		kept, err := r.client.SetStreamSource(ctx, r.id, b.name, source)
		if err == nil && kept.Regenerates {
			continue
		}
		if err != nil && protocol.StatusOf(err) != http.StatusConflict {
			return err
		}
		if _, err := b.stream.Identities(DeclareBatch, func(ids []string) error { return r.reportOnce(ctx, b.store, b.locator, b.name, ids) }); err != nil {
			return err
		}
		if _, err := r.client.SetStreamSource(ctx, r.id, b.name, source); err != nil {
			return err
		}
	}
	for _, ev := range published {
		// A state the run is past already, or a run that failed meanwhile, refuses it.
		if _, err := r.client.Publish(ctx, r.id, ev); err != nil && protocol.StatusOf(err) != http.StatusConflict {
			return err
		}
	}
	return nil
}

// reportOnce declares identities at a place, as the suite's, in one report.
func (r *Run) reportOnce(ctx context.Context, store, locator, stream string, identities []string) error {
	_, err := r.client.ReportFootprint(ctx, r.id, protocol.Suite, protocol.Suite, protocol.FootprintReport{Stream: stream, Entries: []protocol.FootprintEntry{{
		Store: store, Locator: locator, Identities: identities, Resolution: protocol.ResolutionExpected,
	}}})
	return err
}

// say declares identities at a place: the next traffic waits for the dispatchers to see them.
func (r *Run) say(ctx context.Context, store, locator, stream string, identities []string) error {
	if err := r.call(ctx, func() error { return r.reportOnce(ctx, store, locator, stream, identities) }); err != nil {
		return fmt.Errorf("declare the run's identities at %s:%s: %w", store, locator, err)
	}
	r.mu.Lock()
	r.dirty = true
	r.mu.Unlock()
	return nil
}

// declareStream declares every identity of a stream, and gives the orchestrator the stream's source
// for the run's record: before the first, as dispatchers prepare for them while the rest are still
// being declared, and again with how many there were.
func (r *Run) declareStream(ctx context.Context, b *binding) (int, error) {
	const tries = 5
	h := &r.held
	source := func() (*protocol.StreamKept, error) {
		var kept *protocol.StreamKept
		err := r.call(ctx, func() error {
			var err error
			kept, err = r.client.SetStreamSource(ctx, r.id, b.name, b.source)
			return err
		})
		return kept, err
	}
	if h.issued() {
		h.mu.Lock()
		h.binds = append(h.binds, b)
		h.mu.Unlock()
		if _, err := source(); err != nil {
			return 0, fmt.Errorf("give the orchestrator the %s stream's source: %w", b.name, err)
		}
		if run, err := r.client.Run(ctx, r.id); err == nil {
			r.keep(ctx, run)
		}
	}
	for try := 1; ; try++ {
		start := r.client.Start()
		n, err := b.stream.Identities(DeclareBatch, func(ids []string) error { return r.say(ctx, b.store, b.locator, b.name, ids) })
		if err != nil || !r.held.issued() {
			return n, err
		}
		h.mu.Lock()
		b.source.Identities = int64(n)
		h.mu.Unlock()
		kept, err := source()
		if (protocol.StatusOf(err) == http.StatusConflict || (err == nil && !kept.Regenerates && r.client.Start() != start)) && try < tries {
			continue // the orchestrator started again meanwhile, and has not all of it
		}
		if err != nil {
			return n, fmt.Errorf("give the orchestrator the %s stream's source: %w", b.name, err)
		}
		if !kept.Regenerates {
			r.sc.Log("stormbreaker: the orchestrator cannot generate stream %s itself (%s): should it lose its storage once this suite is gone, `axx stormbreaker restore %s` declares it again", b.name, kept.Why, r.id)
		}
		return n, nil
	}
}

// errEnough stops generating a stream once there is enough of it.
var errEnough = errors.New("enough")

// sourceOf is what the stream at path is generated from, and what its first report will be: whoever
// has to generate it again compares it with that.
func (r *Run) sourceOf(path string, s *streams.Stream, store, locator string) (protocol.StreamSource, error) {
	src, err := sourceAt(path, r.settings.fixtures, store, locator)
	if err != nil {
		return src, err
	}
	if _, err := s.Identities(DeclareBatch, func(ids []string) error { src.First = protocol.FirstOf(ids); return errEnough }); err != nil && !errors.Is(err, errEnough) {
		return src, err
	}
	return src, nil
}

func sourceAt(path, fixtures, store, locator string) (protocol.StreamSource, error) {
	def, err := os.ReadFile(path)
	if err != nil {
		return protocol.StreamSource{}, err
	}
	files, err := streams.Sources(fixtures)
	return protocol.StreamSource{Definition: string(def), Files: files, Store: store, Locator: locator, Batch: DeclareBatch}, err
}

// publish publishes a lifecycle event on the run.
func (r *Run) publish(ctx context.Context, event string) error {
	r.held.mu.Lock()
	r.held.published = append(r.held.published, event)
	r.held.mu.Unlock()
	err := r.call(ctx, func() error { _, err := r.client.Publish(ctx, r.id, event); return err })
	if err != nil || !r.held.issued() {
		return err
	}
	// The record has when the window closed, which the event does not.
	if run, err := r.client.Run(ctx, r.id); err == nil {
		r.keep(ctx, run)
	}
	return nil
}

// View reads the run as the orchestrator has it, waiting out one that does not answer.
func (r *Run) View(ctx context.Context) (*protocol.Run, error) {
	var run *protocol.Run
	err := r.call(ctx, func() error {
		var err error
		run, err = r.client.Run(ctx, r.id)
		return err
	})
	if err != nil {
		return nil, err
	}
	return run, nil
}

// keep holds the run's record as it is now, in memory and in a file: should the orchestrator, the
// suite and every dispatcher on the run go away together, `stormbreaker runs restore` gives it back.
func (r *Run) keep(ctx context.Context, run *protocol.Run) {
	h := &r.held
	h.mu.Lock()
	held := h.record
	h.mu.Unlock()
	if run.Record == 0 || (held != nil && held.Seq == run.Record && held.Start == run.Start) {
		return
	}
	rec, err := r.client.Record(ctx, r.id)
	if err != nil {
		return // the one it holds, and what it said since, do; the next time reads it
	}
	h.mu.Lock()
	h.record = rec
	h.mu.Unlock()
	if err := r.write(rec); err != nil {
		h.mu.Lock()
		said := h.unwritten
		h.unwritten = true
		h.mu.Unlock()
		if !said {
			r.sc.Log("stormbreaker: could not write run %s's record to a file: %v", r.id, err)
		}
	}
}

// recordSuffix ends the name of a run's record file.
const recordSuffix = ".record.json"

func (r *Run) recordFile() string {
	if r.settings.records == "" {
		return ""
	}
	return filepath.Join(r.settings.records, r.id+recordSuffix)
}

func (r *Run) write(rec *protocol.RunRecord) error {
	file := r.recordFile()
	if file == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		return err
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	tmp := file + ".new"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, file)
}

// recordsKept is how long the record files of runs that never closed stay: past the orchestrator's
// own retention, it would not take them back.
const recordsKept = 14 * 24 * time.Hour

// dropRecord removes the run's record file, once the run has closed, and those too old to matter.
func (r *Run) dropRecord() {
	file := r.recordFile()
	if file == "" {
		return
	}
	_ = os.Remove(file)
	entries, _ := os.ReadDir(filepath.Dir(file))
	for _, e := range entries {
		if info, err := e.Info(); err == nil && strings.HasPrefix(e.Name(), "run-") && strings.HasSuffix(e.Name(), recordSuffix) && time.Since(info.ModTime()) > recordsKept {
			_ = os.Remove(filepath.Join(filepath.Dir(file), e.Name()))
		}
	}
}

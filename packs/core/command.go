package sbcore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"

	"github.com/nimbusxr/axx/core"

	"github.com/nimbusxr/stormbreaker/protocol"
	"github.com/nimbusxr/stormbreaker/streams"
)

// commands are what the pack adds to the project's axx.
func commands() []core.Command {
	return []core.Command{{
		Name:  "stormbreaker",
		Short: "Look after the runs of this project's stormbreaker suites",
		Commands: []core.Command{{
			Name: "restore", Args: "<run or its record>...", MinArgs: 1, MaxArgs: -1,
			Short: "Declare again the streams a run lost with its orchestrator's storage",
			Long: `Give a run back the streams only this project can generate.

An orchestrator that lost its storage puts its runs together again from the
records their suites and dispatchers held, and generates their streams itself.
It cannot generate one whose fixtures call Go functions of this project. Such a
run cleans up what did come back, and stays open for the rest until its cleanup
deadline (24h): its journal names the stream. This command generates it again and
declares it, and the run's dispatchers clean up after it.

Name the run by its id. If the orchestrator does not have the run at all, as
every dispatcher on it went away too, give the record its suite wrote instead:
.axx/stormbreaker/<run>.record.json.

Run it at the commit the suite ran at. It compares the stream's files, its first
identities and how many there are with what the suite declared, and declares
nothing where they differ. The dispatchers have to be running.`,
			Run: restoreCommand,
		}},
	}}
}

// restoredRun is a run `axx stormbreaker restore` went over.
type restoredRun struct {
	Run       string           `json:"run"`
	State     string           `json:"state"`
	Restoring bool             `json:"restoring"`
	Declared  []restoredStream `json:"declared"`
}

type restoredStream struct {
	Stream     string `json:"stream"`
	Store      string `json:"store"`
	Locator    string `json:"locator"`
	Identities int64  `json:"identities"`
}

func restoreCommand(call *core.CommandCall) error {
	var section json.RawMessage
	if err := call.Settings(&section); err != nil {
		return err
	}
	st, err := load(core.NewSuite(core.SuiteOptions{PackConfig: map[string]json.RawMessage{Name: section}, ProjectDir: call.ProjectDir, Logger: call.Logger}))
	if err != nil {
		return err
	}
	if st.url == "" {
		return fmt.Errorf("no orchestrator: set packs.%s.url in axx.yaml", Name)
	}
	client := protocol.NewClient(st.url, st.token)
	done := []restoredRun{}
	for _, arg := range call.Args {
		run, err := findRun(call.Context, client, arg)
		if err != nil {
			return err
		}
		if run.Done() && run.Unfinished {
			return fmt.Errorf("run %s closed unfinished at %s, past its cleanup deadline: it takes nothing back any more, and its journal says what was left", run.ID, run.ClosedAt)
		}
		out := restoredRun{Run: run.ID, Declared: []restoredStream{}}
		for _, m := range run.Missing {
			n, err := declareMissing(call.Context, client, st.fixtures, run, m, call.Stderr)
			if err != nil {
				return fmt.Errorf("run %s: the %s stream: %w", run.ID, m.Stream, err)
			}
			out.Declared = append(out.Declared, restoredStream{Stream: m.Stream, Store: m.Store, Locator: m.Locator, Identities: n})
		}
		if err := throughRestarts(call.Context, func() (err error) { run, err = client.Run(call.Context, run.ID); return err }); err != nil {
			return err
		}
		out.State, out.Restoring = run.State, run.Restoring
		done = append(done, out)
	}
	return call.Emit(done, func(w io.Writer) error {
		for _, r := range done {
			for _, s := range r.Declared {
				fmt.Fprintf(w, "%s: declared the %s stream's %d identities at %s:%s again\n", r.Run, s.Stream, s.Identities, s.Store, s.Locator)
			}
			switch {
			case r.State == protocol.StateClosed:
				fmt.Fprintf(w, "%s: closed\n", r.Run)
			case len(r.Declared) == 0:
				fmt.Fprintf(w, "%s: nothing for this project to declare; it is in %s, and its dispatchers clean up after it\n", r.Run, r.State)
			default:
				fmt.Fprintf(w, "%s: its dispatchers clean up after it now\n", r.Run)
			}
		}
		return nil
	})
}

// findRun is the run arg names: by its id, or by the file of its record, which goes back to the
// orchestrator first. It does not wait for an orchestrator that is not there: the person who ran this
// would rather know.
func findRun(ctx context.Context, client *protocol.Client, arg string) (*protocol.Run, error) {
	b, err := os.ReadFile(arg)
	if errors.Is(err, fs.ErrNotExist) {
		run, err := client.Run(ctx, arg)
		if protocol.StatusOf(err) == http.StatusNotFound {
			return nil, fmt.Errorf("the orchestrator has no run %s, and there is no such file: give it the record the run's suite wrote, <run>%s", arg, recordSuffix)
		}
		return run, err
	}
	if err != nil {
		return nil, err
	}
	var rec protocol.RunRecord
	if err := json.Unmarshal(b, &rec); err != nil || rec.RunID == "" || len(rec.Sealed) == 0 {
		return nil, fmt.Errorf("%s is not a run's record", arg)
	}
	rec.By = "an operator"
	return client.Restore(ctx, rec)
}

// declareMissing generates a stream the run lost, and declares it once it is sure to be the same.
func declareMissing(ctx context.Context, client *protocol.Client, fixtures string, run *protocol.Run, m protocol.MissingStream, progress io.Writer) (int64, error) {
	path, err := streams.Find(fixtures, m.Stream)
	if err != nil {
		return 0, err
	}
	source, err := sourceAt(path, fixtures, m.Store, m.Locator)
	if err != nil {
		return 0, err
	}
	if source.Digest() != m.Digest {
		return 0, errors.New("its definition and fixtures are not the ones the suite ran with: run this at the commit the suite ran at")
	}
	def, err := streams.Load(path)
	if err != nil {
		return 0, err
	}
	s, err := streams.Open(def, fixtures, streams.Options{Seed: m.Seed, Run: run.ID, Window: run.WindowFrom})
	if err != nil {
		return 0, err
	}
	// Once over all of it before declaring any: its files are the same, but the functions they call are
	// this build's, and dispatchers delete what is declared.
	fmt.Fprintf(progress, "run %s: generating the %s stream again, to compare it with what the suite declared\n", run.ID, m.Stream)
	first := ""
	n, err := s.Identities(m.Batch, func(ids []string) error {
		if first == "" {
			first = protocol.FirstOf(ids)
		}
		return ctx.Err()
	})
	if err != nil {
		return 0, err
	}
	if (m.First != "" && first != m.First) || (m.Identities > 0 && int64(n) != m.Identities) {
		return 0, errors.New("it generates other identities than the suite declared, from the same files: a Go function they call has changed since. Run this at the commit the suite ran at")
	}
	fmt.Fprintf(progress, "run %s: declaring its %d identities at %s:%s\n", run.ID, n, m.Store, m.Locator)
	if _, err := s.Identities(m.Batch, func(ids []string) error {
		return throughRestarts(ctx, func() error {
			_, err := client.ReportFootprint(ctx, run.ID, protocol.Suite, protocol.Suite, protocol.FootprintReport{Stream: m.Stream, Entries: []protocol.FootprintEntry{{
				Store: m.Store, Locator: m.Locator, Identities: ids, Resolution: protocol.ResolutionExpected,
			}}})
			return err
		})
	}); err != nil {
		return 0, err
	}
	source.Identities, source.Batch, source.First = int64(n), m.Batch, first
	return int64(n), throughRestarts(ctx, func() error { _, err := client.SetStreamSource(ctx, run.ID, m.Stream, source); return err })
}

package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/nimbusxr/stormbreaker/protocol"
)

// runsCmd lists an orchestrator's runs, for an operator: where each is, since when, and whether
// it holds its group.
func runsCmd(app *App) *cobra.Command {
	var url, token, group string
	var states []string
	var limit int
	cmd := &cobra.Command{
		Use:   "runs",
		Short: "List an orchestrator's runs, newest first",
		Long: "Lists runs: their group, state, whether they hold their group's dispatchers, their claims,\n" +
			"and when they opened. --state (repeatable) and --group narrow it.\n\n" +
			"The orchestrator is --url (STORMBREAKER_ORCHESTRATOR_URL), with --token (STORMBREAKER_TOKEN).",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			c, err := client(url, token)
			if err != nil {
				return err
			}
			list, err := c.Runs(cmd.Context(), states, group, 0, limit)
			if err != nil {
				return err
			}
			w := tabwriter.NewWriter(app.Out, 0, 0, 2, ' ', 0)
			fmt.Fprintln(w, "RUN\tGROUP\tSTATE\tHOLDS\tCLAIMS\tOPENED")
			for _, r := range list.Runs {
				state := r.State
				switch {
				case r.Failed:
					state += " (failed)"
				case r.Abandoned:
					state += " (abandoned)"
				}
				fmt.Fprintf(w, "%s\t%s\t%s\t%v\t%d\t%s\n", r.ID, r.Group, state, r.Holds, r.Claims, r.OpenedAt.Local().Format(time.DateTime))
			}
			return w.Flush()
		},
	}
	cmd.PersistentFlags().StringVar(&url, "url", env("STORMBREAKER_ORCHESTRATOR_URL", ""), "the orchestrator's URL")
	cmd.PersistentFlags().StringVar(&token, "token", env("STORMBREAKER_TOKEN", ""), "its bearer token, if it asks for one")
	cmd.Flags().StringArrayVar(&states, "state", nil, "a state to list (opened, traffic-complete, settled, cleanup, closed); repeat for several")
	cmd.Flags().StringVar(&group, "group", "", "only this group's runs")
	cmd.Flags().IntVar(&limit, "limit", 50, "the most runs to list")
	cmd.AddCommand(runsRestoreCmd(app, &url, &token))
	return cmd
}

// runsRestoreCmd gives an orchestrator that lost a run the record its suite wrote to a file: the last
// resort, when the suite and every dispatcher on the run went away with it (ADR 0029).
func runsRestoreCmd(app *App, url, token *string) *cobra.Command {
	return &cobra.Command{
		Use:   "restore <run>.record.json...",
		Short: "Give the orchestrator runs it lost, from the records their suites wrote",
		Long: "An orchestrator that lost its storage gets its runs back from the suites and dispatchers that\n" +
			"were on them. If they all went away together, give it the record the run's suite wrote as it ran,\n" +
			"in .axx/stormbreaker beside its axx.yaml. With no suite to renew it, the run is then abandoned,\n" +
			"and its dispatchers, which have to be running, clean up what it created.\n\n" +
			"A run the orchestrator still has is left as it is.",
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, files []string) error {
			c, err := client(*url, *token)
			if err != nil {
				return err
			}
			for _, file := range files {
				b, err := os.ReadFile(file)
				if err != nil {
					return err
				}
				var rec protocol.RunRecord
				if err := json.Unmarshal(b, &rec); err != nil || rec.RunID == "" || len(rec.Sealed) == 0 {
					return fmt.Errorf("%s is not a run's record", file)
				}
				rec.By = "an operator"
				run, err := c.Restore(cmd.Context(), rec)
				if err != nil {
					return err
				}
				what := run.State
				if run.Restoring {
					what += ", restoring"
				}
				fmt.Fprintf(app.Out, "%s: %s\n", run.ID, what)
			}
			return nil
		},
	}
}

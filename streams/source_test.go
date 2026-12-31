package streams

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func write(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAStreamOpensFromItsSourcesElsewhere(t *testing.T) {
	root := t.TempDir()
	write(t, root, map[string]string{
		"parcel.factory.yaml":        "factory:\n  family: json\nidentity:\n  - path: reference\n    format: uuid-name-based\n",
		"parcel.prototype.yaml":      "data:\n  country: DE\n",
		"shop/standard.fixture.yaml": "factory: parcel\ndata:\n  sender: kestrel-books\n",
		"parcels.stream.yaml":        "count: 50\nmix: [{fixture: parcel#standard, weight: 1}]\n",
		"notes.yaml":                 "a team's own file, which goes nowhere",
		".git/old.fixture.yaml":      "factory: parcel\n",
	})
	files, err := Sources(root)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)
	if want := []string{"parcel.factory.yaml", "parcel.prototype.yaml", "shop/standard.fixture.yaml"}; !slices.Equal(names, want) {
		t.Fatalf("the sources are %v, want %v", names, want)
	}

	opts := Options{Seed: "a-seed", Run: "run-1", Window: time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)}
	definition, err := os.ReadFile(filepath.Join(root, "parcels.stream.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	def, err := Parse("parcels", definition)
	if err != nil {
		t.Fatal(err)
	}
	here, err := Open(def, root, opts)
	if err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	there, err := OpenSources(work, "parcels", definition, files, opts)
	if err != nil {
		t.Fatal(err)
	}
	if left, _ := os.ReadDir(work); len(left) != 0 {
		t.Errorf("it left %v behind", left)
	}
	ids := func(s *Stream) (out []string) {
		if _, err := s.Identities(7, func(b []string) error { out = append(out, b...); return nil }); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if a, b := ids(here), ids(there); len(a) != 50 || !slices.Equal(a, b) {
		t.Errorf("the stream gives %d identities here and %d others there", len(a), len(b))
	}
}

func TestSourcesThatWouldLandElsewhereAreRefused(t *testing.T) {
	work := t.TempDir()
	for _, name := range []string{"../out.fixture.yaml", "/etc/out.fixture.yaml", "a/../../out.fixture.yaml", "script.sh", "sub/axx-fixtures.pairings.yaml"} {
		if _, err := OpenSources(work, "parcels", []byte("count: 1\nmix: [{fixture: parcel#standard, weight: 1}]\n"), map[string]string{name: "x"}, Options{}); err == nil || !strings.Contains(err.Error(), "not a fixture factory's spec") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(work), "out.fixture.yaml")); !os.IsNotExist(err) {
		t.Error("a file landed outside the working directory")
	}
}

func TestSourcesHaveALimit(t *testing.T) {
	root := t.TempDir()
	write(t, root, map[string]string{"huge.fixture.yaml": strings.Repeat("# a line of a fixture\n", SourceLimit/20)})
	if _, err := Sources(root); err == nil {
		t.Error("sources past the limit were read")
	}
}

// The orchestrator generates from specs a suite sent it, beside its own secrets: an expression in them
// must reach neither its environment nor its files.
func TestSourcesReachNothingOfWhereTheyAreOpened(t *testing.T) {
	t.Setenv("ORCHESTRATOR_SECRET", "not-for-suites")
	work := t.TempDir()
	write(t, work, map[string]string{"secret": "not-for-suites"})
	for _, value := range []string{"${env:ORCHESTRATOR_SECRET}", "${env:ORCHESTRATOR_SECRET:-none}", "${sys:user.home}", "${file:secret}", "${file:../secret}", "${base64(env:ORCHESTRATOR_SECRET)}"} {
		for _, schema := range []string{"", "  schema: ../secret\n", "  schema: " + filepath.Join(work, "secret") + "\n"} {
			st, err := OpenSources(work, "parcels", []byte("count: 1\nmix: [{fixture: parcel#standard, weight: 1}]\n"), map[string]string{
				"parcel.factory.yaml":   "factory:\n  family: json\n" + schema + "identity:\n  - path: reference\n    format: uuid-name-based\n",
				"parcel.prototype.yaml": "data:\n  reference: \"" + value + "\"\n",
				"standard.fixture.yaml": "factory: parcel\n",
			}, Options{Seed: "s", Run: "run-1"})
			var said []string
			if err == nil {
				_, err = st.Identities(1, func(ids []string) error { said = append(said, ids...); return nil })
			}
			if err != nil {
				said = append(said, err.Error())
			}
			for _, s := range said {
				if strings.Contains(s, "not-for-suites") || strings.Contains(s, "bm90LWZvci1zdWl0ZXM") {
					t.Errorf("%s, with %q, gave %q", value, schema, s)
				}
			}
		}
	}
}

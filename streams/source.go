package streams

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/nimbusxr/axx/fixtures"
)

// specs are the endings of the files the fixture factory generates from: factories, fixtures,
// prototypes, and the lock of what its recorded functions answered. Schemas are not among them: they
// say how records are checked and sent, not what is in them.
var specs = []string{".factory.yaml", ".fixture.yaml", ".prototype.yaml"}

const pairings = "axx-fixtures.pairings.yaml"

// SourceLimit is the most the specs of a project may weigh to go with its streams: 8 MiB.
const SourceLimit = 8 << 20

// Sources reads the fixture factory's specs under root, by their slash-separated path in it: with a
// stream's definition, all its records are generated from (OpenSources). It fails past SourceLimit.
func Sources(root string) (map[string]string, error) {
	files := map[string]string{}
	total := 0
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" && p != root {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel != pairings && !isSpec(d.Name()) {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if total += len(b); total > SourceLimit {
			return fmt.Errorf("the fixture factory's specs under %s weigh more than %d MiB", root, SourceLimit>>20)
		}
		files[rel] = string(b)
		return nil
	})
	return files, err
}

func isSpec(name string) bool {
	for _, s := range specs {
		if strings.HasSuffix(name, s) {
			return true
		}
	}
	return false
}

// OpenSources opens a stream for a run from its definition and the specs Sources read, wherever they
// were read: it writes them under work for as long as it takes to load them. The records are the ones
// Open gives over the original files, where every function they call is axx's or one of opts': what
// Register added here is this program's own, and nothing the sources' project knows of.
func OpenSources(work, name string, definition []byte, files map[string]string, opts Options) (*Stream, error) {
	def, err := Parse(name, definition)
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp(work, "stream-")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	for rel, content := range files {
		// The files came over the network: one that would land anywhere else is refused.
		if !filepath.IsLocal(filepath.FromSlash(rel)) || (rel != pairings && !isSpec(rel)) {
			return nil, fmt.Errorf("stream %s: %q is not a fixture factory's spec under its directory", name, rel)
		}
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			return nil, err
		}
	}
	lib, err := fixtures.Load(fixtures.DefaultConfig(dir), opts.Functions...)
	if err != nil {
		return nil, err
	}
	return OpenWith(def, lib, opts)
}

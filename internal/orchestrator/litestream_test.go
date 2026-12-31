//go:build scale

package orchestrator_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/nimbusxr/stormbreaker/protocol"
)

// TestLitestreamCopiesARunningOrchestrator has Litestream copy an orchestrator's database while it
// takes footprint reports as fast as it can, which takes the write-ahead log past where the
// orchestrator's own checkpoints wait for readers, as Litestream always is one. It compares the
// reports' latency with and without Litestream, then kills both, deletes the database, restores it,
// and checks the copy: whole, and missing no more than the last moments.
//
// It runs where Litestream is, and skips where it is not. In its own image, with the binaries built
// for it:
//
//	CGO_ENABLED=0 GOOS=linux go build -o work/stormbreaker ./cmd/stormbreaker
//	CGO_ENABLED=0 GOOS=linux go test -tags scale -c -o work/orchestrator.test ./internal/orchestrator
//	docker run --rm -v "$PWD/work:/work" -e STORMBREAKER_BIN=/work/stormbreaker --entrypoint /work/orchestrator.test \
//	  litestream/litestream:0.5.21 -test.run Litestream -test.v
//
// The copy goes to a directory, or to the S3 bucket in STORMBREAKER_BUCKET (s3://name), which has to be
// there. STORMBREAKER_BUCKET_ENDPOINT is where a store other than AWS's answers, such as floci's
// container on the same Docker network: http://floci:4566, with any credentials and AWS_REGION set.
func TestLitestreamCopiesARunningOrchestrator(t *testing.T) {
	litestream, err := exec.LookPath("litestream")
	bin := os.Getenv("STORMBREAKER_BIN")
	if err != nil || bin == "" {
		t.Skip("needs litestream, and an orchestrator in STORMBREAKER_BIN")
	}
	const each = 12 * time.Second
	work := t.TempDir()
	db := filepath.Join(work, "o.db")
	config := filepath.Join(work, "litestream.yml")
	replica := fmt.Sprintf("      type: file\n      path: %s\n", filepath.Join(work, "bucket"))
	if bucket := os.Getenv("STORMBREAKER_BUCKET"); bucket != "" {
		replica = fmt.Sprintf("      url: %s/%s\n", bucket, fmt.Sprintf("orchestrator-%d", time.Now().UnixNano()))
		if endpoint := os.Getenv("STORMBREAKER_BUCKET_ENDPOINT"); endpoint != "" {
			replica += fmt.Sprintf("      endpoint: %s\n      force-path-style: true\n", endpoint)
		}
	}
	if err := os.WriteFile(config, []byte(fmt.Sprintf("dbs:\n  - path: %s\n    replica:\n%s", db, replica)), 0o600); err != nil {
		t.Fatal(err)
	}
	addr := freeAddr(t)
	orchestrator := exec.Command(bin, "orchestrator", "serve", "--db", db, "--addr", addr, "--token", "tok", "--disk-reserve", "0")
	if err := orchestrator.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = orchestrator.Process.Kill() }()
	c := protocol.NewClient("http://"+addr, "tok")
	c.HTTP = &http.Client{Timeout: 30 * time.Second}
	waitUp(t, c)
	secret, _ := protocol.NewSecret()
	ctx := t.Context()
	if _, err := c.Register(ctx, protocol.Registration{Name: "tracking", Instance: "shared", Team: "t", CallbackURL: "http://127.0.0.1:9/events", Secret: secret}); err != nil {
		t.Fatal(err)
	}
	if err := c.JoinGroup(ctx, "delivery", "tracking"); err != nil {
		t.Fatal(err)
	}
	run, err := c.OpenRun(ctx, protocol.OpenRun{Initiator: "litestream", Group: "delivery"})
	if err != nil {
		t.Fatal(err)
	}

	type ack struct {
		at time.Time
		id string
	}
	var acks []ack
	load := func(name string) {
		loading, stop := context.WithTimeout(ctx, each)
		defer stop()
		var mu sync.Mutex
		var took []time.Duration
		var largest int64
		var wg sync.WaitGroup
		for w := range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for n := 0; loading.Err() == nil; n++ {
					ids := make([]string, 5000)
					for i := range ids {
						ids[i] = fmt.Sprintf("%016x-%s-%d-%d", uint64(n*5000+i)*0x9E3779B97F4A7C15, name, w, n)
					}
					began := time.Now()
					_, err := c.ReportFootprint(ctx, run.ID, protocol.Suite, "", protocol.FootprintReport{Entries: []protocol.FootprintEntry{
						{Store: "parcels", Locator: fmt.Sprintf("/%s/%d/%d", name, w, n), Identities: ids, Resolution: protocol.ResolutionExpected},
					}})
					if err != nil {
						t.Errorf("%s: %v", name, err)
						return
					}
					mu.Lock()
					took = append(took, time.Since(began))
					acks = append(acks, ack{time.Now(), fmt.Sprintf("/%s/%d/%d", name, w, n)})
					mu.Unlock()
				}
			}()
		}
		for loading.Err() == nil {
			if fi, err := os.Stat(db + "-wal"); err == nil {
				largest = max(largest, fi.Size())
			}
			time.Sleep(20 * time.Millisecond)
		}
		wg.Wait()
		if len(took) == 0 {
			t.Fatal("no report was taken")
		}
		slices.Sort(took)
		at := func(q float64) time.Duration { return took[int(q*float64(len(took)-1))].Round(100 * time.Microsecond) }
		t.Logf("%-16s %5.0f reports/s of 5,000 identities; p50 %s, p99 %s, max %s; write-ahead log at most %d MB",
			name, float64(len(took))/each.Seconds(), at(0.5), at(0.99), at(1), largest>>20)
	}

	load("alone")
	replicate := exec.Command(litestream, "replicate", "-config", config)
	replicate.Stdout, replicate.Stderr = os.Stdout, os.Stderr
	if err := replicate.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = replicate.Process.Kill() }()
	time.Sleep(3 * time.Second) // its first snapshot
	load("with-litestream")

	killed := time.Now()
	for _, p := range []*exec.Cmd{orchestrator, replicate} {
		_ = p.Process.Signal(syscall.SIGKILL)
		_ = p.Wait()
	}
	entries, _ := os.ReadDir(work)
	for _, e := range entries {
		if e.Name() != "bucket" && e.Name() != "litestream.yml" {
			if err := os.RemoveAll(filepath.Join(work, e.Name())); err != nil {
				t.Fatal(err)
			}
		}
	}
	began := time.Now()
	if out, err := exec.Command(litestream, "restore", "-config", config, "-if-db-not-exists", "-if-replica-exists", db).CombinedOutput(); err != nil {
		t.Fatalf("restore: %v\n%s", err, out)
	}
	restored := time.Since(began)
	copied, err := sql.Open("sqlite", "file:"+db)
	if err != nil {
		t.Fatal(err)
	}
	defer copied.Close()
	var whole string
	var vacuum int
	if err := copied.QueryRow(`pragma integrity_check`).Scan(&whole); err != nil || whole != "ok" {
		t.Fatalf("integrity_check: %q, %v", whole, err)
	}
	if err := copied.QueryRow(`pragma auto_vacuum`).Scan(&vacuum); err != nil || vacuum != 2 {
		t.Errorf("auto_vacuum is %d after the restore, %v", vacuum, err)
	}
	has := map[string]bool{}
	rows, err := copied.Query(`select locator from footprint_entries where run_id = ?`, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var l string
		if err := rows.Scan(&l); err != nil {
			t.Fatal(err)
		}
		has[l] = true
	}
	missing, oldest := 0, time.Duration(0)
	for _, a := range acks {
		if !has[a.id] {
			missing++
			oldest = max(oldest, killed.Sub(a.at))
		}
	}
	t.Logf("restored in %s: %d of %d reports are missing, the oldest acknowledged %s before the kill", restored.Round(time.Millisecond), missing, len(acks), oldest.Round(time.Millisecond))
	if oldest > 10*time.Second {
		t.Errorf("a report acknowledged %s before the kill was not copied", oldest)
	}
}

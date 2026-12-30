//go:build scale

package sbkafka

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/nimbusxr/stormbreaker/arrival"
	"github.com/nimbusxr/stormbreaker/streams"
)

func layerStream(t *testing.T, count int64) *streams.Stream {
	t.Helper()
	def, err := streams.Parse("scale", fmt.Appendf(nil, "count: %d\nmix: [{fixture: parcel-registered#registered, weight: 1}]\n", count))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	entries, _ := os.ReadDir("testdata/root")
	for _, e := range entries {
		b, _ := os.ReadFile(filepath.Join("testdata/root", e.Name()))
		if pad := os.Getenv("STORMBREAKER_SCALE_PAD"); pad != "" && e.Name() == "parcel-registered.prototype.yaml" {
			var n int
			_, _ = fmt.Sscan(pad, &n)
			b = []byte(strings.Replace(string(b), "data:\n", "data:\n  padding: "+strings.Repeat("x", n)+"\n", 1))
		}
		_ = os.WriteFile(filepath.Join(root, e.Name()), b, 0o644)
	}
	s, err := streams.Open(def, root, streams.Options{Seed: "seed", Run: "run", Window: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// generate builds and encodes the keys in [0,count) with n workers taking chunks in turn.
func generate(t *testing.T, s *streams.Stream, count int64, n int) (time.Duration, int64) {
	t.Helper()
	const chunk = 1024
	var next, bytes atomic.Int64
	var wg sync.WaitGroup
	begin := time.Now()
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				from := next.Add(chunk) - chunk
				if from >= count {
					return
				}
				for rec, err := range s.Range(from, min(from+chunk, count)) {
					if err != nil {
						t.Error(err)
						return
					}
					bytes.Add(int64(len(rec.Identity()) + len(rec.Data.CompactJSON())))
				}
			}
		}()
	}
	wg.Wait()
	return time.Since(begin), bytes.Load() / count
}

// TestKafkaLayers measures each layer of a publish on its own.
//
//	STORMBREAKER_SCALE_KAFKA=localhost:19092 go test -tags scale -run KafkaLayers -v ./packs/kafka
func TestKafkaLayers(t *testing.T) {
	t.Run("generate", func(t *testing.T) {
		const count = 1_000_000
		s := layerStream(t, count)
		for _, n := range []int{1, 2, 4, 8, 12, 16} {
			took, size := generate(t, s, count, n)
			t.Logf("%2d workers: %9.0f records/s (%d bytes each)", n, float64(count)/took.Seconds(), size)
		}
	})
	t.Run("schedule", func(t *testing.T) {
		for _, rate := range []float64{200_000, 500_000, 1_000_000, 2_000_000} {
			n := int64(rate) * 5
			res, err := arrival.Run(context.Background(), rate, arrival.Count(n), func(context.Context, int64) error { return nil },
				arrival.Options{MaxDrift: -1, MaxInFlight: 1 << 40})
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%8.0f/s asked: %9.0f/s sent, drift p99 %s", rate, float64(res.Sent)/res.Elapsed.Seconds(), res.Drift.Quantile(0.99))
		}
	})
	t.Run("broker", func(t *testing.T) {
		brokers := os.Getenv("STORMBREAKER_SCALE_KAFKA")
		if brokers == "" {
			t.Skip("set STORMBREAKER_SCALE_KAFKA to a broker")
		}
		// Real records, made once: this measures only the producer and the broker.
		const pool = 200_000
		s := layerStream(t, pool)
		keys, values := make([][]byte, 0, pool), make([][]byte, 0, pool)
		for rec, err := range s.All() {
			if err != nil {
				t.Fatal(err)
			}
			keys, values = append(keys, []byte(rec.Identity())), append(values, rec.Data.CompactJSON())
		}
		for _, c := range []struct {
			name string
			opts []kgo.Opt
		}{
			{"defaults", nil},
			{"linger 5ms, buffer 2M", []kgo.Opt{kgo.ProducerLinger(5 * time.Millisecond), kgo.MaxBufferedRecords(2_000_000)}},
			{"linger 5ms, buffer 2M, no compression", []kgo.Opt{kgo.ProducerLinger(5 * time.Millisecond), kgo.MaxBufferedRecords(2_000_000), kgo.ProducerBatchCompression(kgo.NoCompression())}},
			{"leader acks, linger 5ms, buffer 2M", []kgo.Opt{kgo.ProducerLinger(5 * time.Millisecond), kgo.MaxBufferedRecords(2_000_000), kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite()}},
		} {
			topic := fmt.Sprintf("layers-%d", time.Now().UnixNano())
			admin, err := kgo.NewClient(kgo.SeedBrokers(brokers))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := kadm.NewClient(admin).CreateTopic(context.Background(), 12, 1, nil, topic); err != nil {
				t.Fatal(err)
			}
			time.Sleep(2 * time.Second)
			cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(brokers), kgo.DefaultProduceTopic(topic)}, c.opts...)...)
			if err != nil {
				t.Fatal(err)
			}
			var done, failed atomic.Int64
			var sent int64
			begin := time.Now()
			for time.Since(begin) < 10*time.Second {
				for range 4096 {
					at := int(sent) % pool
					cl.Produce(context.Background(), &kgo.Record{Key: keys[at], Value: values[at]}, func(_ *kgo.Record, err error) {
						done.Add(1)
						if err != nil {
							failed.Add(1)
						}
					})
					sent++
				}
			}
			if err := cl.Flush(context.Background()); err != nil {
				t.Error(err)
			}
			took := time.Since(begin)
			t.Logf("%-38s %9.0f records/s acked, %d failed, %.0f MB/s", c.name, float64(done.Load())/took.Seconds(), failed.Load(), float64(done.Load())*float64(len(keys[0])+len(values[0]))/took.Seconds()/1e6)
			cl.Close()
			_, _ = kadm.NewClient(admin).DeleteTopic(context.Background(), topic)
			admin.Close()
		}
	})
}

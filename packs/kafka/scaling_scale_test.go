//go:build scale

package sbkafka

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nimbusxr/axx/core"
	"github.com/nimbusxr/axx/packs/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/nimbusxr/stormbreaker/arrival"
	"github.com/nimbusxr/stormbreaker/streams"
)

func scalingEnv(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return n
	}
	return def
}

// scalingStream is a stream of count records of about size bytes (key and value).
func scalingStream(t *testing.T, root string, count int64, size, base int) *streams.Stream {
	t.Helper()
	entries, err := os.ReadDir("testdata/root")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join("testdata/root", e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if pad := size - base - len(`,"padding":""`); e.Name() == "parcel-registered.prototype.yaml" && pad > 0 {
			b = []byte(strings.Replace(string(b), "data:\n", "data:\n  padding: "+strings.Repeat("x", pad)+"\n", 1))
		}
		if err := os.WriteFile(filepath.Join(root, e.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	def, err := streams.Parse("scale", fmt.Appendf(nil, "count: %d\nmix: [{fixture: parcel-registered#registered, weight: 1}]\n", count))
	if err != nil {
		t.Fatal(err)
	}
	s, err := streams.Open(def, root, streams.Options{Seed: "seed", Run: "run", Window: time.Unix(1_700_000_000, 0)})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestKafkaScaling finds the highest rate a machine and its brokers sustain, for records of each
// size: through the publish step's own code, every record counted on the topic. It doubles the rate
// until a publish falls short, then narrows in on the last that held.
//
//	STORMBREAKER_SCALE_KAFKA=broker:9092 SCALING_SIZES=140,1024 SCALING_RF=3 SCALING_PARTITIONS=36 \
//	  SCALING_LABEL=three-brokers SCALING_OUT=results.csv go test -tags scale -run KafkaScaling -v ./packs/kafka
func TestKafkaScaling(t *testing.T) {
	brokers := os.Getenv("STORMBREAKER_SCALE_KAFKA")
	if brokers == "" {
		t.Skip("set STORMBREAKER_SCALE_KAFKA to a broker")
	}
	seconds := scalingEnv("SCALING_SECONDS", 6)
	partitions, rf := int32(scalingEnv("SCALING_PARTITIONS", 12)), int16(scalingEnv("SCALING_RF", 1))
	label := os.Getenv("SCALING_LABEL")
	sizes := []int{140, 1024, 4096, 16384}
	if v := os.Getenv("SCALING_SIZES"); v != "" {
		sizes = nil
		for _, f := range strings.Split(v, ",") {
			n, err := strconv.Atoi(f)
			if err != nil {
				t.Fatal(err)
			}
			sizes = append(sizes, n)
		}
	}
	admin, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	adm := kadm.NewClient(admin)

	suite := core.NewSuite(core.SuiteOptions{
		PackConfig: map[string]json.RawMessage{}, Interpolate: func(s string) string { return s },
		ResolvePath: func(p string) (string, error) { return p, nil },
	})
	sc := core.NewScenario(context.Background(), core.ScenarioInfo{Name: "scaling"}, suite, &sink{})
	svc := &kafka.Service{Name: "events", Brokers: brokers}
	if err := kafka.Context(sc).AddService(svc); err != nil {
		t.Fatal(err)
	}

	type outcome struct {
		rate             float64
		ok               bool
		sent             float64
		landed, want     int64
		p50, p99, driftP time.Duration
		why              string
	}
	attempt := func(size, base, rate int) outcome {
		topic := fmt.Sprintf("scaling-%d", time.Now().UnixNano())
		if _, err := adm.CreateTopic(context.Background(), partitions, rf, nil, topic); err != nil {
			t.Fatal(err)
		}
		defer func() {
			_, _ = adm.DeleteTopic(context.Background(), topic)
			time.Sleep(1500 * time.Millisecond)
		}()
		for ready := false; !ready; time.Sleep(100 * time.Millisecond) {
			md, err := adm.Metadata(context.Background(), topic)
			if err != nil {
				t.Fatal(err)
			}
			ps := md.Topics[topic].Partitions
			ready = int32(len(ps)) == partitions
			for _, p := range ps {
				ready = ready && p.Err == nil && p.Leader >= 0 && int16(len(p.ISR)) == rf
			}
		}
		count := int64(rate * seconds)
		stream := scalingStream(t, t.TempDir(), count, size, base)
		ser, err := svc.Serializer(sc, topic)
		if err != nil {
			t.Fatal(err)
		}
		opts, err := svc.ProducerOpts(sc, topic)
		if err != nil {
			t.Fatal(err)
		}
		enc := &encoder{b: &binding{topic: topic}, ser: ser, fixtures: "testdata/root", schemas: map[string]string{}}
		res, runErr := drive(context.Background(), opts, stream, enc, float64(rate), &settings{}, &arrival.Live{})
		o := outcome{rate: float64(rate), want: count}
		if res != nil {
			if res.Elapsed > 0 {
				o.sent = float64(res.Sent) / res.Elapsed.Seconds()
			}
			o.p50, o.p99, o.driftP = res.Latency.Quantile(0.5), res.Latency.Quantile(0.99), res.Drift.Quantile(0.99)
		}
		ends, err := adm.ListEndOffsets(context.Background(), topic)
		if err != nil {
			t.Fatal(err)
		}
		ends.Each(func(l kadm.ListedOffset) { o.landed += l.Offset })
		switch {
		case runErr != nil:
			o.why = runErr.Error()
			if i := strings.Index(o.why, ":"); i > 0 {
				o.why = o.why[:i]
			}
		case res.Failed > 0:
			o.why = fmt.Sprintf("%d failed: %s", res.Failed, res.FirstError)
		case o.landed != count:
			o.why = fmt.Sprintf("%d of %d landed", o.landed, count)
		case o.sent < 0.98*float64(rate):
			o.why = "short of the rate"
		default:
			o.ok = true
		}
		return o
	}

	out, err := os.OpenFile(os.Getenv("SCALING_OUT"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	warmed := false
	for _, size := range sizes {
		// What a record is before any padding.
		var base int
		for rec, err := range scalingStream(t, t.TempDir(), 1, 0, 0).All() {
			if err != nil {
				t.Fatal(err)
			}
			base = len(rec.Identity()) + len(rec.Data.CompactJSON())
		}
		// A broker just started has a cold JVM: this measures what it does warm.
		if !warmed {
			warmed = true
			attempt(1024, base, 100_000)
			attempt(1024, base, 100_000)
		}
		start := scalingEnv("SCALING_START_"+strconv.Itoa(size), 0)
		if start == 0 {
			start = max(50_000_000/size, 1000)
		}
		var best outcome
		var why string
		lo, hi, rate := 0, 0, start
		for tries := 0; tries < scalingEnv("SCALING_TRIES", 12); tries++ {
			o := attempt(size, base, rate)
			// One stall is not a limit: a rate falls short only if it does so twice.
			if !o.ok {
				o = attempt(size, base, rate)
			}
			t.Logf("%s %d cores %6d B: %8d/s asked, %8.0f/s sent, ok=%v %s", label, runtime.GOMAXPROCS(0), size, rate, o.sent, o.ok, o.why)
			if o.ok {
				lo, best = rate, o
			} else {
				hi, why = rate, o.why
			}
			switch {
			case lo > 0 && hi > 0:
				rate = (lo + hi) / 2
			case hi > 0:
				rate = hi / 2
			default:
				rate = lo * 2
			}
			if hi > 0 && lo > 0 && float64(hi-lo)/float64(lo) < 0.08 {
				break
			}
			if rate < 500 {
				break
			}
		}
		fmt.Fprintf(out, "%s,%d,%d,%.0f,%.0f,%s,%s,%s,%s\n", label, runtime.GOMAXPROCS(0), size, best.sent, best.sent*float64(size)/1e6,
			best.p50.Round(100*time.Microsecond), best.p99.Round(100*time.Microsecond), best.driftP.Round(10*time.Microsecond), why)
		_ = out.Sync()
	}
}

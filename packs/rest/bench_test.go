package sbrest

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/nimbusxr/axx/packs/rest"

	"github.com/nimbusxr/stormbreaker/streams"
)

// BenchmarkBuild is a stream's request, from generating its record to the request ready to send.
func BenchmarkBuild(b *testing.B) {
	def, err := streams.Parse("bench", fmt.Appendf(nil, "count: %d\nmix: [{fixture: parcel#standard, weight: 1}]\n", b.N))
	if err != nil {
		b.Fatal(err)
	}
	s, err := streams.Open(def, "testdata/root", streams.Options{Seed: "seed", Run: "run", Window: time.Unix(1_700_000_000, 0)})
	if err != nil {
		b.Fatal(err)
	}
	bd := &binding{
		name: "bench", method: http.MethodPost, path: "/parcels/{reference}", service: &rest.Service{Name: "fast", URL: "http://127.0.0.1:1"}, stream: s,
		pathMeta: "path", queryMeta: "query", headMeta: "headers", pathSet: map[string]string{}, querySet: map[string]string{}, headerSet: map[string]string{},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for rec, err := range s.All() {
		if err == nil {
			_, err = bd.request(context.Background(), rec)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}

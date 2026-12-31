package sbkafka

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nimbusxr/axx/core"
	"github.com/nimbusxr/axx/packs/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr/srfake"

	"github.com/nimbusxr/stormbreaker/streams"
)

const confluent = "io.confluent.kafka.serializers."

// topicOf is a scenario's topic, with a topic client that has these properties.
func topicOf(t *testing.T, topic string, props [][]string) (*core.Scenario, *kafka.Service) {
	t.Helper()
	suite := core.NewSuite(core.SuiteOptions{Interpolate: func(s string) string { return s }, ResolvePath: func(p string) (string, error) { return p, nil }})
	sc := core.NewScenario(context.Background(), core.ScenarioInfo{Name: "events"}, suite, &sink{})
	svc := &kafka.Service{Name: "events", Brokers: "localhost:1"}
	if err := kafka.Context(sc).AddService(svc); err != nil {
		t.Fatal(err)
	}
	if props == nil {
		return sc, svc
	}
	for _, s := range kafka.Pack().Manifest().Steps {
		if s.ID == "kafka.client.props" {
			a := args(topic, nil)
			a.Table = &core.Table{Rows: props}
			if err := s.Run(sc, a); err != nil {
				t.Fatal(err)
			}
		}
	}
	return sc, svc
}

// registered are the properties of a topic client whose values are of a Confluent (de)serializer.
func registered(url, kind string) [][]string {
	return [][]string{
		{"producer.value.serializer", confluent + kind + "Serializer"},
		{"producer.schema.registry.url", url},
		{"consumer.value.deserializer", confluent + kind + "Deserializer"},
		{"consumer.schema.registry.url", url},
	}
}

// written encodes one record of a fixture, with the schema a step names, if it does.
func written(t *testing.T, sc *core.Scenario, svc *kafka.Service, fixture, named string) (*streams.Record, *kgo.Record, error) {
	t.Helper()
	def, err := streams.Parse("one", []byte("count: 1\nmix: [{fixture: "+fixture+", weight: 1}]\n"))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := streams.Open(def, "testdata/root", streams.Options{Seed: "seed", Run: "run", Window: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	ser, err := svc.Serializer(sc, "events")
	if err != nil {
		t.Fatal(err)
	}
	enc := newEncoder(context.Background(), &binding{topic: "events"}, ser, "testdata/root")
	if named != "" {
		if enc.schema, err = namedSchema(named, func(p string) (string, error) { return filepath.Join("testdata/root", p), nil }); err != nil {
			t.Fatal(err)
		}
	}
	for rec, err := range stream.All() {
		if err != nil {
			t.Fatal(err)
		}
		kr, err := enc.record(context.Background(), rec)
		return rec, kr, err
	}
	t.Fatal("no record")
	return nil, nil, nil
}

// A record's value is what the topic's own consumer reads: axx's deserializer, with the schema the
// value names in the registry.
func TestEachKindOfSchemaIsReadBack(t *testing.T) {
	for name, c := range map[string]struct {
		kind, fixture, named string
		identity             string
		want                 map[string]any
	}{
		"an Avro factory":            {"KafkaAvro", "depot-scan#sorted", "", "scanId", map[string]any{"depot": "DE-BER-1", "status": "SORTED"}},
		"a Protobuf factory":         {"protobuf.KafkaProtobuf", "collection-booked#booked", "", "collectionId", map[string]any{"depot": "DE-BER-1", "slot": "AFTERNOON", "weightGrams": 2400.0}},
		"a JSON factory's schema":    {"json.KafkaJsonSchema", "parcel-registered#registered", "", "reference", map[string]any{"sender": "kestrel-books", "type": "ParcelRegistered"}},
		"an Avro schema by name":     {"KafkaAvro", "depot-scan#sorted", "depot-scan.avsc", "scanId", map[string]any{"depot": "DE-BER-1"}},
		"a JSON Schema by name":      {"json.KafkaJsonSchema", "depot-scan#sorted", "parcel-registered.schema.json", "scanId", map[string]any{"reference": "PX-LAB-1"}},
		"a Protobuf message by name": {"protobuf.KafkaProtobuf", "collection-booked#booked", "collection-booked.proto#CollectionBooked", "collectionId", map[string]any{"slot": "AFTERNOON"}},
	} {
		t.Run(name, func(t *testing.T) {
			reg := srfake.New()
			defer reg.Close()
			sc, svc := topicOf(t, "events", registered(reg.URL(), c.kind))
			rec, kr, err := written(t, sc, svc, c.fixture, c.named)
			if err != nil {
				t.Fatal(err)
			}
			if kr.Value[0] != 0 || !reg.SubjectExists("events-value") {
				t.Errorf("not in the wire format of a registered schema: % x", kr.Value[:6])
			}
			de, err := svc.Deserializer(sc, "events")
			if err != nil {
				t.Fatal(err)
			}
			got, err := de.Decode(context.Background(), kr)
			if err != nil {
				t.Fatal(err)
			}
			var v map[string]any
			if err := json.Unmarshal([]byte(*got.Value), &v); err != nil {
				t.Fatalf("%v: %s", err, *got.Value)
			}
			c.want[c.identity] = rec.Identity()
			for k, want := range c.want {
				if v[k] != want {
					t.Errorf("%s is %v, not %v: %s", k, v[k], want, *got.Value)
				}
			}
		})
	}
}

// What a producer cannot write is refused, rather than sent as text that its consumers cannot read.
func TestAValueTheProducerCannotWriteIsRefused(t *testing.T) {
	reg := srfake.New()
	defer reg.Close()
	for name, c := range map[string]struct {
		props                [][]string
		fixture, named, want string
	}{
		"JSON through an Avro producer":         {registered(reg.URL(), "KafkaAvro"), "parcel-registered#registered", "", "serializes values with KafkaAvroSerializer"},
		"JSON through a Protobuf producer":      {registered(reg.URL(), "protobuf.KafkaProtobuf"), "parcel-registered#registered", "", "serializes values with KafkaProtobufSerializer"},
		"Protobuf through a text producer":      {nil, "collection-booked#booked", "", "KafkaProtobufSerializer"},
		"Avro through a JSON Schema producer":   {registered(reg.URL(), "json.KafkaJsonSchema"), "depot-scan#sorted", "", "KafkaAvroSerializer"},
		"a JSON Schema through a text producer": {nil, "parcel-registered#registered", "parcel-registered.schema.json", "KafkaJsonSchemaSerializer"},
		"a message the Protobuf file has not":   {registered(reg.URL(), "protobuf.KafkaProtobuf"), "collection-booked#booked", "collection-booked.proto#Nothing", "Nothing"},
		"a Protobuf file's one message, of two": {registered(reg.URL(), "protobuf.KafkaProtobuf"), "collection-booked#booked", "collection-booked.proto", "CollectionCancelled"},
	} {
		t.Run(name, func(t *testing.T) {
			sc, svc := topicOf(t, "events", c.props)
			_, kr, err := written(t, sc, svc, c.fixture, c.named)
			if err == nil {
				t.Fatalf("it was written: %q", kr.Value)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("the error says nothing of %s: %v", c.want, err)
			}
		})
	}
}

func TestAJSONFactoryIsTextWithoutASchemasSerializer(t *testing.T) {
	sc, svc := topicOf(t, "events", nil)
	rec, kr, err := written(t, sc, svc, "parcel-registered#registered", "")
	if err != nil {
		t.Fatal(err)
	}
	if string(kr.Value) != string(rec.Data.CompactJSON()) {
		t.Errorf("%s", kr.Value)
	}
}

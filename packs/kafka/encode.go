package sbkafka

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"github.com/nimbusxr/axx/packs/kafka"

	"github.com/nimbusxr/stormbreaker/streams"
)

// A schema a value is written with: the kind its Confluent serializer writes, its file and, for
// Protobuf, its message in it.
type schema struct {
	kind          string
	file, message string
}

const (
	avroSchema     = "Avro"
	jsonSchema     = "JSON Schema"
	protobufSchema = "Protobuf"
)

// namedSchema is the schema a step names: JSON Schema (.json), Protobuf (.proto, its message after
// a #) or else Avro.
func namedSchema(ref string, resolve func(string) (string, error)) (*schema, error) {
	s := &schema{kind: avroSchema, file: ref}
	if file, message, _ := strings.Cut(ref, "#"); strings.HasSuffix(file, ".proto") {
		s = &schema{kind: protobufSchema, file: file, message: message}
	} else if strings.HasSuffix(ref, ".json") {
		s.kind = jsonSchema
	}
	path, err := resolve(s.file)
	if err != nil {
		return nil, err
	}
	s.file = path
	return s, nil
}

// encoder turns records into Kafka records for one binding, as its topic's producer writes them.
type encoder struct {
	b        *binding
	ser      *kafka.Serializer
	fixtures string
	writes   string  // the producer's value serializer (String, KafkaAvro, KafkaJsonSchema...)
	schema   *schema // the one a step names; nil for each record's own

	mu    sync.Mutex
	texts map[string]string // by file
}

func newEncoder(ctx context.Context, b *binding, ser *kafka.Serializer, fixtures string) *encoder {
	return &encoder{b: b, ser: ser, fixtures: fixtures, writes: valueSerializer(ctx, ser), texts: map[string]string{}}
}

var refusal = regexp.MustCompile(`serializes values with (\w+)Serializer`)

// valueSerializer is the serializer a producer writes values with. axx's Serializer tells it only
// when it refuses a schema of another kind, which it does before it reads the schema.
func valueSerializer(ctx context.Context, ser *kafka.Serializer) string {
	_, err := ser.JSONSchemaValue(ctx, "", nil)
	if m := refusal.FindStringSubmatch(fmt.Sprint(err)); m != nil {
		return m[1]
	}
	return "KafkaJsonSchema"
}

// value is a record's data as its event's value. The record's family says what it is; that a JSON
// factory declares a schema does not make its events JSON Schema's, but the producer's serializer does.
func (e *encoder) value(ctx context.Context, rec *streams.Record) ([]byte, error) {
	payload := rec.Data.CompactJSON()
	if e.schema != nil {
		return e.encode(ctx, e.schema, payload)
	}
	own := schema{}
	switch {
	case rec.Family == "avro":
		own.kind = avroSchema
	case rec.Family == "protobuf":
		own.kind = protobufSchema
	case rec.Family == "json" && e.writes == "KafkaJsonSchema":
		own.kind = jsonSchema
	case strings.HasPrefix(e.writes, "Kafka"):
		return nil, fmt.Errorf("the %s topic client serializes values with %sSerializer, and a %s fixture has no schema of its kind: "+
			`publish with "is published using schema <file>"`, e.b.topic, e.writes, rec.Family)
	default:
		return payload, nil
	}
	file, part, _ := strings.Cut(rec.Schema, "#")
	switch {
	case file == "":
		return nil, fmt.Errorf("its factory declares no schema to write it with as %s", own.kind)
	case own.kind == protobufSchema && !strings.HasSuffix(file, ".proto"),
		own.kind == jsonSchema && (part != "" || !strings.HasSuffix(file, ".json")):
		return nil, fmt.Errorf("its factory's schema, %s, is not one the Schema Registry takes as %s: "+
			`publish with "is published using schema <file>"`, rec.Schema, own.kind)
	}
	own.file, own.message = filepath.Join(e.fixtures, filepath.FromSlash(file)), part
	return e.encode(ctx, &own, payload)
}

func (e *encoder) encode(ctx context.Context, s *schema, payload []byte) ([]byte, error) {
	if s.kind == protobufSchema {
		return e.ser.ProtobufJSON(ctx, s.file, s.message, payload)
	}
	text, err := e.text(s.file)
	if err != nil {
		return nil, err
	}
	if s.kind == jsonSchema {
		return e.ser.JSONSchemaValue(ctx, text, payload)
	}
	return e.ser.AvroJSON(ctx, text, payload)
}

// text is a schema file's, read once.
func (e *encoder) text(file string) (string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if t, ok := e.texts[file]; ok {
		return t, nil
	}
	b, err := os.ReadFile(file)
	if err != nil {
		return "", err
	}
	e.texts[file] = string(b)
	return e.texts[file], nil
}

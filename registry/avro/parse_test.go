package avro_test

import (
	"strings"
	"testing"

	"github.com/jedi-knights/holocron/registry/avro"
)

func TestParse_Primitives(t *testing.T) {
	cases := []struct {
		text string
		kind avro.Kind
	}{
		{`"null"`, avro.KindNull},
		{`"boolean"`, avro.KindBoolean},
		{`"int"`, avro.KindInt},
		{`"long"`, avro.KindLong},
		{`"float"`, avro.KindFloat},
		{`"double"`, avro.KindDouble},
		{`"bytes"`, avro.KindBytes},
		{`"string"`, avro.KindString},
		{`{"type":"string"}`, avro.KindString},
	}
	for _, tc := range cases {
		t.Run(tc.text, func(t *testing.T) {
			s, err := avro.Parse(tc.text)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if s.Kind != tc.kind {
				t.Errorf("kind: got %s, want %s", s.Kind, tc.kind)
			}
		})
	}
}

func TestParse_RecordWithFields(t *testing.T) {
	text := `{
		"type": "record",
		"name": "User",
		"namespace": "com.example",
		"doc": "a user",
		"fields": [
			{"name": "id", "type": "long"},
			{"name": "email", "type": ["null", "string"], "default": null},
			{"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["ACTIVE", "INACTIVE"]}}
		]
	}`
	s, err := avro.Parse(text)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if s.Kind != avro.KindRecord {
		t.Fatalf("kind: got %s, want record", s.Kind)
	}
	if s.Name != "User" || s.Namespace != "com.example" {
		t.Errorf("name/namespace: got %q/%q", s.Name, s.Namespace)
	}
	if len(s.Fields) != 3 {
		t.Fatalf("fields: got %d, want 3", len(s.Fields))
	}
	if s.Fields[0].Name != "id" || s.Fields[0].Type.Kind != avro.KindLong {
		t.Errorf("field[0]: got %+v", s.Fields[0])
	}
	if !s.Fields[1].HasDefault || string(s.Fields[1].Default) != "null" {
		t.Errorf("field[1] default: HasDefault=%v Default=%q", s.Fields[1].HasDefault, s.Fields[1].Default)
	}
	if s.Fields[1].Type.Kind != avro.KindUnion || len(s.Fields[1].Type.Branches) != 2 {
		t.Errorf("field[1] union: %+v", s.Fields[1].Type)
	}
	status := s.Fields[2].Type
	if status.Kind != avro.KindEnum || status.Name != "Status" {
		t.Errorf("field[2] enum: %+v", status)
	}
	if len(status.Symbols) != 2 || status.Symbols[0] != "ACTIVE" {
		t.Errorf("status symbols: %v", status.Symbols)
	}
}

func TestParse_SelfReferentialRecord(t *testing.T) {
	// A linked-list node — field "next" is typed as Node, which is
	// the enclosing record. The parser must register the name
	// BEFORE walking fields so this resolves to KindRef rather than
	// erroring.
	text := `{
		"type": "record",
		"name": "Node",
		"fields": [
			{"name": "value", "type": "int"},
			{"name": "next", "type": ["null", "Node"], "default": null}
		]
	}`
	s, err := avro.Parse(text)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	next := s.Fields[1].Type
	if next.Kind != avro.KindUnion {
		t.Fatalf("next kind: %s", next.Kind)
	}
	// Branch 1 is the named reference "Node".
	if next.Branches[1].Kind != avro.KindRef || next.Branches[1].Name != "Node" {
		t.Errorf("next branch[1]: %+v", next.Branches[1])
	}
}

func TestParse_Array(t *testing.T) {
	s, err := avro.Parse(`{"type":"array","items":"string"}`)
	if err != nil {
		t.Fatal(err)
	}
	if s.Kind != avro.KindArray || s.Items == nil || s.Items.Kind != avro.KindString {
		t.Errorf("got %+v", s)
	}
}

func TestParse_Map(t *testing.T) {
	s, err := avro.Parse(`{"type":"map","values":"int"}`)
	if err != nil {
		t.Fatal(err)
	}
	// Map stores element type on Items (shared slot with array).
	if s.Kind != avro.KindMap || s.Items == nil || s.Items.Kind != avro.KindInt {
		t.Errorf("got %+v", s)
	}
}

func TestParse_Fixed(t *testing.T) {
	s, err := avro.Parse(`{"type":"fixed","name":"MD5","size":16}`)
	if err != nil {
		t.Fatal(err)
	}
	if s.Kind != avro.KindFixed || s.Name != "MD5" || s.Size != 16 {
		t.Errorf("got %+v", s)
	}
}

func TestParse_Errors(t *testing.T) {
	cases := []struct {
		name, text, want string
	}{
		{"empty", ``, "empty schema"},
		{"not-json", `{not json`, "not valid JSON"},
		{"empty-union", `[]`, "empty union"},
		{"union-of-union", `[["null","int"],"string"]`, "unions must not contain other unions"},
		{"dup-primitive-union", `["int","int"]`, "duplicate int branch"},
		{"unknown-primitive", `"frogs"`, "unknown type name"},
		{"record-no-name", `{"type":"record","fields":[]}`, "missing required \"name\""},
		{"record-no-fields", `{"type":"record","name":"R"}`, "missing \"fields\""},
		{"dup-field-name", `{"type":"record","name":"R","fields":[{"name":"x","type":"int"},{"name":"x","type":"int"}]}`, "duplicate field name"},
		{"enum-no-symbols", `{"type":"enum","name":"E"}`, "missing \"symbols\""},
		{"enum-dup-symbol", `{"type":"enum","name":"E","symbols":["A","A"]}`, "duplicate symbol"},
		{"enum-bad-default", `{"type":"enum","name":"E","symbols":["A"],"default":"X"}`, "default \"X\" not in symbols"},
		{"fixed-no-size", `{"type":"fixed","name":"F"}`, "missing \"size\""},
		{"fixed-negative-size", `{"type":"fixed","name":"F","size":-1}`, "non-negative integer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := avro.Parse(tc.text)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error text: got %q, want containing %q", err.Error(), tc.want)
			}
		})
	}
}

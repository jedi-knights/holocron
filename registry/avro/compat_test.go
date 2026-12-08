package avro_test

import (
	"strings"
	"testing"

	"github.com/jedi-knights/holocron/registry/avro"
)

// mustParse is a test helper so a compat-table entry can embed the
// schema as plain Avro JSON without ceremony.
func mustParse(t *testing.T, text string) *avro.Schema {
	t.Helper()
	s, err := avro.Parse(text)
	if err != nil {
		t.Fatalf("Parse %q: %v", text, err)
	}
	return s
}

// TestCheckCompatible drives the compat checker through the spec
// cases we claim to cover. Each row names the direction (reader
// then writer) because mixing them up is the #1 bug in a compat
// table — we want the row to read "can reader read writer's data?"
func TestCheckCompatible(t *testing.T) {
	cases := []struct {
		name          string
		readerText    string
		writerText    string
		wantErrSubstr string // "" = must be compatible
	}{
		// Primitives — same type always compatible.
		{"string = string", `"string"`, `"string"`, ""},
		{"int = int", `"int"`, `"int"`, ""},

		// Promotion (writer → reader).
		{"int → long", `"long"`, `"int"`, ""},
		{"int → float", `"float"`, `"int"`, ""},
		{"int → double", `"double"`, `"int"`, ""},
		{"long → float", `"float"`, `"long"`, ""},
		{"long → double", `"double"`, `"long"`, ""},
		{"float → double", `"double"`, `"float"`, ""},
		{"string ↔ bytes", `"bytes"`, `"string"`, ""},
		{"bytes ↔ string", `"string"`, `"bytes"`, ""},

		// Promotion is NOT symmetric.
		{"long ↛ int", `"int"`, `"long"`, "incompatible primitive types"},
		{"double ↛ int", `"int"`, `"double"`, "incompatible primitive types"},

		// Record: adding a field with a default is backward-compatible.
		// Reader has the extra field; writer data lacks it; reader's
		// default fills in.
		{
			"record: reader adds field with default",
			`{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"b","type":"string","default":""}]}`,
			`{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}`,
			"",
		},

		// Record: adding a field WITHOUT a default is NOT compatible.
		// Writer doesn't produce it; reader has nothing to fill in.
		{
			"record: reader adds required field",
			`{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}`,
			`{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}`,
			"reader requires field absent from writer",
		},

		// Record: writer has extra fields reader doesn't care about.
		// Writer produces them; reader ignores them; compatible.
		{
			"record: writer has extra fields",
			`{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}`,
			`{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}`,
			"",
		},

		// Record: shared field with type promotion is compatible.
		{
			"record: shared field int → long",
			`{"type":"record","name":"R","fields":[{"name":"a","type":"long"}]}`,
			`{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}`,
			"",
		},

		// Enum: reader's symbol set is a superset — compatible.
		{
			"enum: reader superset",
			`{"type":"enum","name":"E","symbols":["A","B","C"]}`,
			`{"type":"enum","name":"E","symbols":["A","B"]}`,
			"",
		},

		// Enum: writer has a symbol reader doesn't know — incompatible
		// unless reader has a default.
		{
			"enum: writer symbol absent, no default",
			`{"type":"enum","name":"E","symbols":["A"]}`,
			`{"type":"enum","name":"E","symbols":["A","B"]}`,
			"writer symbol \"B\" absent from reader",
		},
		{
			"enum: writer symbol absent, reader default resolves it",
			`{"type":"enum","name":"E","symbols":["A"],"default":"A"}`,
			`{"type":"enum","name":"E","symbols":["A","B"]}`,
			"",
		},

		// Union writer → non-union reader: every writer branch must
		// match reader.
		{
			"writer union ⊂ reader single",
			`"long"`,
			`["int","long"]`,
			"",
		},
		{
			"writer union with incompatible branch",
			`"long"`,
			`["int","string"]`,
			"incompatible primitive types",
		},

		// Non-union writer → union reader: writer must match some
		// branch.
		{
			"writer non-union matches reader union branch",
			`["null","string"]`,
			`"string"`,
			"",
		},
		{
			"writer non-union doesn't match reader union",
			`["null","string"]`,
			`"int"`,
			"does not match any reader-union branch",
		},

		// Array: items must be compatible.
		{
			"array of int → array of long",
			`{"type":"array","items":"long"}`,
			`{"type":"array","items":"int"}`,
			"",
		},
		{
			"array items mismatch",
			`{"type":"array","items":"int"}`,
			`{"type":"array","items":"string"}`,
			"incompatible primitive types",
		},

		// Map: values recurse.
		{
			"map of string",
			`{"type":"map","values":"string"}`,
			`{"type":"map","values":"string"}`,
			"",
		},

		// Fixed: name and size must match.
		{
			"fixed same name & size",
			`{"type":"fixed","name":"MD5","size":16}`,
			`{"type":"fixed","name":"MD5","size":16}`,
			"",
		},
		{
			"fixed size mismatch",
			`{"type":"fixed","name":"MD5","size":16}`,
			`{"type":"fixed","name":"MD5","size":32}`,
			"size mismatch",
		},
		{
			"fixed name mismatch",
			`{"type":"fixed","name":"MD5","size":16}`,
			`{"type":"fixed","name":"SHA1","size":16}`,
			"fixed name mismatch",
		},

		// Kind mismatch outside primitives / unions is an immediate
		// error.
		{
			"record vs enum",
			`{"type":"record","name":"R","fields":[]}`,
			`{"type":"enum","name":"R","symbols":["A"]}`,
			"kind mismatch",
		},

		// Aliases — reader declares what old names it accepts.
		{
			"record: reader type alias matches writer old name",
			`{"type":"record","name":"UserV2","aliases":["User"],"fields":[{"name":"id","type":"long"}]}`,
			`{"type":"record","name":"User","fields":[{"name":"id","type":"long"}]}`,
			"",
		},
		{
			"record: name mismatch without alias",
			`{"type":"record","name":"UserV2","fields":[{"name":"id","type":"long"}]}`,
			`{"type":"record","name":"User","fields":[{"name":"id","type":"long"}]}`,
			"record name mismatch",
		},
		{
			"record: field alias matches writer old field name",
			`{"type":"record","name":"R","fields":[{"name":"email","aliases":["email_addr"],"type":"string"}]}`,
			`{"type":"record","name":"R","fields":[{"name":"email_addr","type":"string"}]}`,
			"",
		},
		{
			"record: field alias with promotable type",
			`{"type":"record","name":"R","fields":[{"name":"ts","aliases":["t"],"type":"long"}]}`,
			`{"type":"record","name":"R","fields":[{"name":"t","type":"int"}]}`,
			"",
		},
		{
			"record: no name match, no alias, no default",
			`{"type":"record","name":"R","fields":[{"name":"email","aliases":["ignored"],"type":"string"}]}`,
			`{"type":"record","name":"R","fields":[{"name":"other","type":"string"}]}`,
			"reader requires field absent from writer",
		},
		{
			"enum: reader alias matches writer old name",
			`{"type":"enum","name":"StatusV2","aliases":["Status"],"symbols":["A","B"]}`,
			`{"type":"enum","name":"Status","symbols":["A"]}`,
			"",
		},
		{
			"enum: name mismatch without alias",
			`{"type":"enum","name":"StatusV2","symbols":["A"]}`,
			`{"type":"enum","name":"Status","symbols":["A"]}`,
			"enum name mismatch",
		},
		{
			"fixed: reader alias matches writer old name",
			`{"type":"fixed","name":"MD5V2","aliases":["MD5"],"size":16}`,
			`{"type":"fixed","name":"MD5","size":16}`,
			"",
		},
		{
			"fixed: name mismatch without alias",
			`{"type":"fixed","name":"MD5V2","size":16}`,
			`{"type":"fixed","name":"MD5","size":16}`,
			"fixed name mismatch",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := mustParse(t, tc.readerText)
			writer := mustParse(t, tc.writerText)
			err := avro.CheckCompatible(reader, writer)
			switch {
			case tc.wantErrSubstr == "" && err != nil:
				t.Errorf("expected compatible, got error: %v", err)
			case tc.wantErrSubstr != "" && err == nil:
				t.Errorf("expected error containing %q, got nil", tc.wantErrSubstr)
			case tc.wantErrSubstr != "" && err != nil && !strings.Contains(err.Error(), tc.wantErrSubstr):
				t.Errorf("error text: got %q, want containing %q", err.Error(), tc.wantErrSubstr)
			}
		})
	}
}

// TestCheckCompatible_NilInputs guards against the panic that
// otherwise would be the default nil-pointer dereference on an
// empty parse result.
func TestCheckCompatible_NilInputs(t *testing.T) {
	ok := mustParse(t, `"int"`)
	if err := avro.CheckCompatible(nil, ok); err == nil {
		t.Error("nil reader: expected error")
	}
	if err := avro.CheckCompatible(ok, nil); err == nil {
		t.Error("nil writer: expected error")
	}
}

// TestCheckCompatible_NamedRefResolution covers the new resolver.
// Each case exercises a shape the pre-resolution compat would
// have rejected conservatively: a ref on one side and an inline
// definition on the other, or two refs that happen to name
// equivalent record shapes. The cycle guard is covered by the
// self-referential record case — an infinite loop there would
// hang the test rather than fail it, so `go test -timeout` is
// the backstop.
func TestCheckCompatible_NamedRefResolution(t *testing.T) {
	cases := []struct {
		name          string
		readerText    string
		writerText    string
		wantErrSubstr string
	}{
		// Ref on one side, inline on the other — compat must look
		// through the ref to the defining record and match on
		// shape.
		{
			name: "writer ref, reader inline — same shape",
			readerText: `{"type":"record","name":"Outer","fields":[
				{"name":"child","type":{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}}
			]}`,
			writerText: `{"type":"record","name":"Outer","fields":[
				{"name":"child","type":{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}},
				{"name":"self","type":"Inner"}
			]}`,
			wantErrSubstr: "",
		},
		{
			name: "reader ref, writer inline — same shape",
			readerText: `{"type":"record","name":"Outer","fields":[
				{"name":"child","type":{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}},
				{"name":"self","type":"Inner"}
			]}`,
			writerText: `{"type":"record","name":"Outer","fields":[
				{"name":"child","type":{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}},
				{"name":"self","type":{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}}
			]}`,
			wantErrSubstr: "",
		},
		// A ref that resolves to a record whose field is
		// incompatible must surface the inner violation, not a
		// top-level unresolved-ref error.
		{
			name: "ref resolves to incompatible record",
			readerText: `{"type":"record","name":"Outer","fields":[
				{"name":"child","type":{"type":"record","name":"Inner","fields":[{"name":"x","type":"string"}]}},
				{"name":"self","type":"Inner"}
			]}`,
			writerText: `{"type":"record","name":"Outer","fields":[
				{"name":"child","type":{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}},
				{"name":"self","type":"Inner"}
			]}`,
			wantErrSubstr: "incompatible primitive types",
		},
		// Self-referential record: resolver must not loop. Tree
		// node with a child of its own type — a common shape in
		// recursive schemas.
		{
			name: "self-referential record",
			readerText: `{"type":"record","name":"Node","fields":[
				{"name":"val","type":"int"},
				{"name":"next","type":["null","Node"],"default":null}
			]}`,
			writerText: `{"type":"record","name":"Node","fields":[
				{"name":"val","type":"int"},
				{"name":"next","type":["null","Node"],"default":null}
			]}`,
			wantErrSubstr: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := mustParse(t, tc.readerText)
			writer := mustParse(t, tc.writerText)
			err := avro.CheckCompatible(reader, writer)
			switch {
			case tc.wantErrSubstr == "" && err != nil:
				t.Errorf("expected compatible, got error: %v", err)
			case tc.wantErrSubstr != "" && err == nil:
				t.Errorf("expected error containing %q, got nil", tc.wantErrSubstr)
			case tc.wantErrSubstr != "" && err != nil && !strings.Contains(err.Error(), tc.wantErrSubstr):
				t.Errorf("error text: got %q, want containing %q", err.Error(), tc.wantErrSubstr)
			}
		})
	}
}

package protobuf_test

import (
	"strings"
	"testing"

	"github.com/jedi-knights/holocron/registry/protobuf"
)

// mustParse is a test helper so each compat-table row can embed the
// schema as plain .proto text without ceremony.
func mustParseCompat(t *testing.T, text string) *protobuf.Proto {
	t.Helper()
	p, err := protobuf.Parse(text)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return p
}

// TestCheckCompatible drives the compat checker through the shapes
// we claim to cover. Each row names direction (reader then writer)
// because mixing them up is the #1 bug in a compat table.
func TestCheckCompatible(t *testing.T) {
	cases := []struct {
		name          string
		readerText    string
		writerText    string
		wantErrSubstr string // "" = must be compatible
	}{
		// Field tag added on either side is fine — unknown-tag
		// preservation on writer side, default-fill on reader side.
		{
			"reader adds field at new tag",
			`syntax = "proto3"; message M { string a = 1; string b = 2; }`,
			`syntax = "proto3"; message M { string a = 1; }`,
			"",
		},
		{
			"writer has extra field reader doesn't know",
			`syntax = "proto3"; message M { string a = 1; }`,
			`syntax = "proto3"; message M { string a = 1; string b = 2; }`,
			"",
		},

		// Scalar wire-group interchangeability — same group = OK.
		{
			"int32 → int64 (both varint)",
			`syntax = "proto3"; message M { int64 x = 1; }`,
			`syntax = "proto3"; message M { int32 x = 1; }`,
			"",
		},
		{
			"uint64 → bool (both varint)",
			`syntax = "proto3"; message M { bool x = 1; }`,
			`syntax = "proto3"; message M { uint64 x = 1; }`,
			"",
		},
		{
			"string ↔ bytes (both length-delim)",
			`syntax = "proto3"; message M { bytes x = 1; }`,
			`syntax = "proto3"; message M { string x = 1; }`,
			"",
		},
		{
			"fixed32 → sfixed32 (both 32-bit)",
			`syntax = "proto3"; message M { sfixed32 x = 1; }`,
			`syntax = "proto3"; message M { fixed32 x = 1; }`,
			"",
		},
		{
			"double → sfixed64 (both 64-bit)",
			`syntax = "proto3"; message M { sfixed64 x = 1; }`,
			`syntax = "proto3"; message M { double x = 1; }`,
			"",
		},

		// Wire-group changes are incompatible.
		{
			"int32 ↛ sint32 (varint vs zigzag)",
			`syntax = "proto3"; message M { sint32 x = 1; }`,
			`syntax = "proto3"; message M { int32 x = 1; }`,
			"field type mismatch",
		},
		{
			"int32 ↛ string (varint vs length-delim)",
			`syntax = "proto3"; message M { string x = 1; }`,
			`syntax = "proto3"; message M { int32 x = 1; }`,
			"field type mismatch",
		},
		{
			"float ↛ double (32-bit vs 64-bit)",
			`syntax = "proto3"; message M { double x = 1; }`,
			`syntax = "proto3"; message M { float x = 1; }`,
			"field type mismatch",
		},

		// Labels: singular ↔ optional allowed; repeated distinct.
		{
			"singular ↔ optional allowed",
			`syntax = "proto3"; message M { optional string x = 1; }`,
			`syntax = "proto3"; message M { string x = 1; }`,
			"",
		},
		{
			"singular → repeated rejected",
			`syntax = "proto3"; message M { repeated string x = 1; }`,
			`syntax = "proto3"; message M { string x = 1; }`,
			"label mismatch",
		},

		// Message-typed field references compared by name.
		{
			"message-typed field, same ref",
			`syntax = "proto3"; message M { Other o = 1; } message Other {}`,
			`syntax = "proto3"; message M { Other o = 1; } message Other {}`,
			"",
		},
		{
			"message-typed field, different ref name",
			`syntax = "proto3"; message M { Other o = 1; } message Other {}`,
			`syntax = "proto3"; message M { Thing o = 1; } message Thing {}`,
			"field type mismatch",
		},

		// Map fields — key and value both checked.
		{
			"map<string,string> matches",
			`syntax = "proto3"; message M { map<string, string> m = 1; }`,
			`syntax = "proto3"; message M { map<string, string> m = 1; }`,
			"",
		},
		{
			"map value promoted int32 → int64",
			`syntax = "proto3"; message M { map<string, int64> m = 1; }`,
			`syntax = "proto3"; message M { map<string, int32> m = 1; }`,
			"",
		},
		{
			"map value type group change",
			`syntax = "proto3"; message M { map<string, string> m = 1; }`,
			`syntax = "proto3"; message M { map<string, int32> m = 1; }`,
			"map value type mismatch",
		},
		{
			"map vs non-map at same tag",
			`syntax = "proto3"; message M { map<string, string> m = 1; }`,
			`syntax = "proto3"; message M { string m = 1; }`,
			"map/non-map mismatch",
		},

		// Nested message compat — error is caught at the nested level.
		{
			"nested message incompatible field",
			`syntax = "proto3"; message Outer { message Inner { string x = 1; } Inner i = 1; }`,
			`syntax = "proto3"; message Outer { message Inner { int32 x = 1; } Inner i = 1; }`,
			"Outer.Inner.x: field type mismatch",
		},

		// Top-level enum — values shared by name must share tag.
		{
			"enum adds value (name is new)",
			`syntax = "proto3"; enum E { A = 0; B = 1; C = 2; }`,
			`syntax = "proto3"; enum E { A = 0; B = 1; }`,
			"",
		},
		{
			"enum value tag changed under same name",
			`syntax = "proto3"; enum E { A = 0; B = 2; }`,
			`syntax = "proto3"; enum E { A = 0; B = 1; }`,
			`enum value "B" tag mismatch`,
		},

		// Reader-only types are tolerated.
		{
			"reader has extra top-level message writer doesn't",
			`syntax = "proto3"; message M { string a = 1; } message Extra { string x = 1; }`,
			`syntax = "proto3"; message M { string a = 1; }`,
			"",
		},

		// Reserved enforcement across schemas — a reader must not
		// reuse a tag or name the writer reserved.
		{
			"reader reuses writer-reserved tag",
			`syntax = "proto3"; message M { int32 count = 5; }`,
			`syntax = "proto3"; message M { reserved 5; }`,
			"reuses tag 5 reserved by writer",
		},
		{
			"reader reuses writer-reserved tag inside range",
			`syntax = "proto3"; message M { int32 count = 7; }`,
			`syntax = "proto3"; message M { reserved 5 to 10; }`,
			"reuses tag 7 reserved by writer",
		},
		{
			"reader reuses writer-reserved tag in open-ended range",
			`syntax = "proto3"; message M { int32 count = 9999; }`,
			`syntax = "proto3"; message M { reserved 100 to max; }`,
			"reuses tag 9999 reserved by writer",
		},
		{
			"reader reuses writer-reserved name",
			`syntax = "proto3"; message M { string old_name = 1; }`,
			`syntax = "proto3"; message M { reserved "old_name"; }`,
			`field "old_name" reuses name reserved by writer`,
		},
		{
			"reader avoids writer-reserved tag range — no reuse",
			`syntax = "proto3"; message M { int32 count = 11; }`,
			`syntax = "proto3"; message M { reserved 5 to 10; }`,
			"",
		},
		{
			"reader has its own reserved, writer doesn't — unrelated",
			`syntax = "proto3"; message M { reserved 5; int32 a = 1; }`,
			`syntax = "proto3"; message M { int32 a = 1; }`,
			"",
		},
		{
			"enum: reader reuses writer-reserved value tag",
			`syntax = "proto3"; enum E { A = 0; B = 1; C = 5; }`,
			`syntax = "proto3"; enum E { A = 0; B = 1; reserved 5; }`,
			`enum value "C" reuses tag 5 reserved by writer`,
		},
		{
			"enum: reader reuses writer-reserved value name",
			`syntax = "proto3"; enum E { A = 0; OLD_VAL = 1; }`,
			`syntax = "proto3"; enum E { A = 0; reserved "OLD_VAL"; }`,
			`enum value "OLD_VAL" reuses name reserved by writer`,
		},
		{
			"nested message reserved enforcement recurses",
			`syntax = "proto3"; message Outer { message Inner { int32 x = 5; } Inner i = 1; }`,
			`syntax = "proto3"; message Outer { message Inner { reserved 5; } Inner i = 1; }`,
			`Outer.Inner: field "x" reuses tag 5`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := mustParseCompat(t, tc.readerText)
			writer := mustParseCompat(t, tc.writerText)
			err := protobuf.CheckCompatible(reader, writer)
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

func TestCheckCompatible_NilInputs(t *testing.T) {
	ok := mustParseCompat(t, `syntax = "proto3"; message M {}`)
	if err := protobuf.CheckCompatible(nil, ok); err == nil {
		t.Error("nil reader: expected error")
	}
	if err := protobuf.CheckCompatible(ok, nil); err == nil {
		t.Error("nil writer: expected error")
	}
}

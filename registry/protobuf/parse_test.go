package protobuf_test

import (
	"strings"
	"testing"

	"github.com/jedi-knights/holocron/registry/protobuf"
)

// TestParse exercises the surface we claim to cover. Each row names
// the construct under test so a failure points at the shape of the
// gap, not at a line number in a wall of text.
func TestParse(t *testing.T) {
	cases := []struct {
		name string
		text string
	}{
		{
			name: "minimal proto3",
			text: `syntax = "proto3"; message M {}`,
		},
		{
			name: "proto2 default when syntax omitted",
			text: `message M {}`,
		},
		{
			name: "package + imports + options",
			text: `syntax = "proto3";
package com.example.widgets;
import "google/protobuf/timestamp.proto";
import public "foo.proto";
import weak "bar.proto";
option go_package = "github.com/foo/bar";
option (my.ext).sub = 42;
message M {}`,
		},
		{
			name: "scalar fields in proto3",
			text: `syntax = "proto3";
message M {
  double a = 1;
  float b = 2;
  int32 c = 3;
  int64 d = 4;
  uint32 e = 5;
  uint64 f = 6;
  sint32 g = 7;
  sint64 h = 8;
  fixed32 i = 9;
  fixed64 j = 10;
  sfixed32 k = 11;
  sfixed64 l = 12;
  bool m = 13;
  string n = 14;
  bytes o = 15;
}`,
		},
		{
			name: "repeated + optional + required",
			text: `message M {
  repeated int32 ids = 1;
  optional string note = 2;
  required bool flag = 3;
}`,
		},
		{
			name: "message-typed and fully-qualified refs",
			text: `message M {
  Other a = 1;
  .pkg.Other b = 2;
  pkg.Inner c = 3;
}`,
		},
		{
			name: "nested message and enum",
			text: `message Outer {
  message Inner {
    string x = 1;
  }
  enum Kind { K_A = 0; K_B = 1; }
  Inner inner = 1;
  Kind kind = 2;
}`,
		},
		{
			name: "map field",
			text: `message M {
  map<string, string> attrs = 1;
  map<int32, .pkg.Thing> things = 2;
}`,
		},
		{
			name: "oneof",
			text: `message M {
  oneof contact {
    string email = 1;
    string phone = 2;
    Other obj = 3;
  }
}`,
		},
		{
			name: "reserved numbers and names",
			text: `message M {
  reserved 2, 15, 9 to 11;
  reserved 20 to max;
  reserved "foo", "bar";
}`,
		},
		{
			name: "top-level enum with options and reserved",
			text: `enum E {
  option allow_alias = true;
  reserved 2, 15;
  reserved "OLD_NAME";
  UNSET = 0;
  FIRST = 1;
  SECOND = 2 [deprecated = true];
  NEGATIVE = -1;
}`,
		},
		{
			name: "field with options",
			text: `message M {
  string name = 1 [deprecated = true, (custom).opt = "x"];
}`,
		},
		{
			name: "service + rpc + stream",
			text: `service S {
  rpc Unary(Req) returns (Resp);
  rpc ClientStream(stream Req) returns (Resp);
  rpc ServerStream(Req) returns (stream Resp);
  rpc Bidi(stream Req) returns (stream Resp);
  rpc WithBody(Req) returns (Resp) {
    option (google.api.http) = "/v1/foo";
  }
}`,
		},
		{
			name: "comments (line and block)",
			text: `// top-level
syntax = "proto3"; /* block */
// another
message M { // trailing
  /* leading */
  int32 a = 1; // trailing again
}`,
		},
		{
			name: "hex and octal field options",
			text: `message M {
  int32 a = 1 [default = 0xFF];
  int32 b = 2 [default = 0755];
}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := protobuf.Parse(tc.text); err != nil {
				t.Fatalf("unexpected parse error: %v", err)
			}
		})
	}
}

// TestParseErrors drives the explicit-reject surface. Each row
// names the error substring that makes the failure diagnostic — if
// the message drifts, the test fails loudly.
func TestParseErrors(t *testing.T) {
	cases := []struct {
		name          string
		text          string
		wantErrSubstr string
	}{
		{"empty", "", "empty schema"},
		{"garbage", "@@@", "unexpected character"},
		{"missing semicolon", `syntax = "proto3" message M {}`, "expected `;`"},
		{"bad syntax value", `syntax = "proto4";`, "proto2"},
		{"unterminated block comment", `/* no close`, "unterminated block comment"},
		{"unterminated string", `syntax = "proto3`, "unterminated string literal"},
		{"duplicate syntax", `syntax = "proto3"; syntax = "proto3";`, "duplicate syntax"},
		{"extend unsupported", `extend Foo { optional string a = 1; }`, "not supported"},
		{"group unsupported", `message M { group G = 1 { optional int32 a = 1; } }`, "not supported"},
		{"oneof with repeated", `message M { oneof x { repeated int32 a = 1; } }`, "not valid inside oneof"},
		{"map missing value type", `message M { map<string,> a = 1; }`, "identifier"},
		{"negative field number", `message M { int32 a = -1; }`, "field number must be positive"},
		{"reserved range reversed", `message M { reserved 10 to 5; }`, "less than start"},
		{"message literal option value", `option foo = {};`, "message-literal option values"},
		{"nested beyond depth guard", nestedProto(40), "nesting depth exceeds"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := protobuf.Parse(tc.text)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErrSubstr)
			}
			if !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Fatalf("error text: got %q, want containing %q", err.Error(), tc.wantErrSubstr)
			}
		})
	}
}

// TestLooks covers the detector used by the registry's Register
// path. Only unambiguous .proto signals should trigger it.
func TestLooks(t *testing.T) {
	cases := []struct {
		name string
		text string
		want bool
	}{
		{"empty", "", false},
		{"whitespace only", "   \n\t  ", false},
		{"proto3 syntax", `syntax = "proto3";`, true},
		{"proto2 syntax", `syntax = "proto2";`, true},
		{"top-level message", "message Foo {}", true},
		{"top-level enum", "enum E { A = 0; }", true},
		{"top-level service", "service S {}", true},
		{"top-level package", "package foo.bar;", true},
		{"top-level import", `import "x.proto";`, true},
		{"top-level option", `option go_package = "x";`, true},
		{"avro record (JSON)", `{"type":"record","name":"R","fields":[]}`, false},
		{"json array", `["null","int"]`, false},
		{"bare string", `"string"`, false},
		{"json-schema object", `{"type":"object"}`, false},
		{"stray text", `hello world`, false},
		{"leading line comment then message", "// hdr\nmessage M {}", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := protobuf.Looks(tc.text); got != tc.want {
				t.Errorf("Looks(%q) = %v, want %v", tc.text, got, tc.want)
			}
		})
	}
}

// TestParseAST spot-checks a handful of invariants the AST must
// preserve: field order, nested-type attachment, oneof membership,
// map decomposition. Full AST equality would pin shape; these are
// behavior assertions through the public API.
func TestParseAST(t *testing.T) {
	text := `syntax = "proto3";
package demo;
message Person {
  string name = 1;
  int32 age = 2;
  repeated string emails = 3;
  message Address { string city = 1; }
  enum Status { UNKNOWN = 0; ACTIVE = 1; }
  Address home = 4;
  Status status = 5;
  map<string, string> tags = 6;
  oneof contact {
    string email = 7;
    string phone = 8;
  }
  reserved 10 to 20;
  reserved "old_field";
}`
	p, err := protobuf.Parse(text)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if p.Syntax != "proto3" {
		t.Errorf("syntax = %q, want proto3", p.Syntax)
	}
	if p.Package != "demo" {
		t.Errorf("package = %q, want demo", p.Package)
	}
	if len(p.Messages) != 1 || p.Messages[0].Name != "Person" {
		t.Fatalf("messages: %+v", p.Messages)
	}
	m := p.Messages[0]
	if got := len(m.Fields); got != 6 {
		t.Errorf("fields: got %d, want 6", got)
	}
	if m.Fields[2].Label != protobuf.LabelRepeated || m.Fields[2].Name != "emails" {
		t.Errorf("emails field: %+v", m.Fields[2])
	}
	if !m.Fields[5].IsMap() || m.Fields[5].MapKey != "string" || m.Fields[5].MapValue != "string" {
		t.Errorf("map field: %+v", m.Fields[5])
	}
	if len(m.Nested) != 1 || m.Nested[0].Name != "Address" {
		t.Errorf("nested: %+v", m.Nested)
	}
	if len(m.Enums) != 1 || m.Enums[0].Name != "Status" {
		t.Errorf("enums: %+v", m.Enums)
	}
	if len(m.Oneofs) != 1 || m.Oneofs[0].Name != "contact" || len(m.Oneofs[0].Fields) != 2 {
		t.Errorf("oneof: %+v", m.Oneofs)
	}
	if len(m.Reserved) != 2 {
		t.Fatalf("reserved: got %d, want 2", len(m.Reserved))
	}
	// First reserved is a numeric range; second is a name.
	if len(m.Reserved[0].Numbers) != 1 || m.Reserved[0].Numbers[0].Start != 10 || m.Reserved[0].Numbers[0].End != 20 {
		t.Errorf("reserved numbers: %+v", m.Reserved[0])
	}
	if len(m.Reserved[1].Names) != 1 || m.Reserved[1].Names[0] != "old_field" {
		t.Errorf("reserved names: %+v", m.Reserved[1])
	}
}

// nestedProto builds a `message A { message A { ... } }` nested N
// deep; used to exercise the nesting-depth guard.
func nestedProto(depth int) string {
	var b strings.Builder
	for i := 0; i < depth; i++ {
		b.WriteString("message M { ")
	}
	for i := 0; i < depth; i++ {
		b.WriteString("}")
	}
	return b.String()
}

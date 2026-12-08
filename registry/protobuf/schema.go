package protobuf

// Proto is the parsed form of one .proto file.
type Proto struct {
	// Syntax is "proto2" or "proto3". Defaults to "proto2" when the
	// file omits the syntax statement, matching protoc's behavior.
	Syntax string

	// Package is the dotted package name, or empty if unset.
	Package string

	// File-level declarations in declaration order within each
	// category. The parser does not preserve ordering across
	// categories; it does preserve intra-category order so an
	// alphabetized file stays alphabetized.
	Imports  []Import
	Options  []Option
	Messages []*Message
	Enums    []*Enum
	Services []*Service
}

// Import names one `import "..."` statement with its modifier.
type Import struct {
	Path   string
	Public bool
	Weak   bool
}

// Option is one `option name = value;` statement. The parser stores
// the raw value text so callers can inspect it without re-parsing;
// no semantic interpretation is attempted.
type Option struct {
	Name  string
	Value string
}

// FieldLabel distinguishes singular (implicit in proto3), repeated,
// optional (proto3 explicit presence or proto2 optional), and
// required (proto2 only).
type FieldLabel uint8

const (
	LabelSingular FieldLabel = iota
	LabelRepeated
	LabelOptional
	LabelRequired
)

// String renders a FieldLabel as the proto keyword, or empty for
// singular.
func (l FieldLabel) String() string {
	switch l {
	case LabelRepeated:
		return "repeated"
	case LabelOptional:
		return "optional"
	case LabelRequired:
		return "required"
	}
	return ""
}

// Message is a protobuf message definition. Messages can nest other
// messages and enums; the parser surfaces both as peer lists on the
// outer message rather than inlining them in the field list.
type Message struct {
	Name     string
	Fields   []Field
	Nested   []*Message
	Enums    []*Enum
	Oneofs   []*Oneof
	Reserved []Reserved
	Options  []Option
}

// Field is one message field. For map<K,V> fields, MapKey and
// MapValue are set and Type is the generated nested entry type's
// synthetic name (left empty by this parser — the registry doesn't
// need it). The Label of a map field is LabelSingular.
type Field struct {
	Label   FieldLabel
	Type    string
	Name    string
	Number  int
	Options []Option

	MapKey   string
	MapValue string
}

// IsMap reports whether this is a map<K,V> field.
func (f Field) IsMap() bool {
	return f.MapKey != "" && f.MapValue != ""
}

// Oneof is a oneof block. Its fields always have LabelSingular.
type Oneof struct {
	Name    string
	Fields  []Field
	Options []Option
}

// Reserved is one reserved clause — either numeric reservations or
// name reservations, never both in the same clause. The parser
// preserves each `reserved ...;` as its own entry.
type Reserved struct {
	Numbers []ReservedRange
	Names   []string
}

// ReservedRange is one numeric range. A single tag reserves exactly
// `Start` and End equals Start. `reserved 10 to max;` sets Max=true
// with End unused.
type ReservedRange struct {
	Start int
	End   int
	Max   bool
}

// Enum is a protobuf enum definition.
type Enum struct {
	Name     string
	Values   []EnumValue
	Reserved []Reserved
	Options  []Option
}

// EnumValue is one enum member.
type EnumValue struct {
	Name    string
	Number  int
	Options []Option
}

// Service is a service declaration with its rpc methods.
type Service struct {
	Name    string
	RPCs    []RPC
	Options []Option
}

// RPC is one rpc method inside a service.
type RPC struct {
	Name         string
	InputType    string
	OutputType   string
	StreamInput  bool
	StreamOutput bool
	Options      []Option
}

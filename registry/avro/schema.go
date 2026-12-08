package avro

import "encoding/json"

// Kind enumerates every schema variant the Avro spec defines. The
// numeric values are deliberately close-packed so a Schema can be
// walked by kind without pointer indirection.
type Kind uint8

const (
	// KindInvalid is the zero value; a parsed Schema is never
	// KindInvalid. Guards against zero-value use.
	KindInvalid Kind = iota

	// Primitives. Encoded in JSON either as the string type name
	// ("null", "boolean", ...) or as {"type": "null"} etc.
	KindNull
	KindBoolean
	KindInt
	KindLong
	KindFloat
	KindDouble
	KindBytes
	KindString

	// Complex types.
	KindRecord
	KindEnum
	KindArray
	KindMap
	KindUnion
	KindFixed

	// KindRef is an unresolved named reference — a type position
	// that names a previously-defined record / enum / fixed. The
	// parser does not resolve these to pointers; callers that need
	// resolution can walk the tree with a symbol table. For
	// validation-only use (register-time rejection of malformed
	// schemas) the ref is enough: we know the name exists in the
	// document at parse time.
	KindRef
)

// String renders a Kind as its Avro type name for error messages.
func (k Kind) String() string {
	switch k {
	case KindNull:
		return "null"
	case KindBoolean:
		return "boolean"
	case KindInt:
		return "int"
	case KindLong:
		return "long"
	case KindFloat:
		return "float"
	case KindDouble:
		return "double"
	case KindBytes:
		return "bytes"
	case KindString:
		return "string"
	case KindRecord:
		return "record"
	case KindEnum:
		return "enum"
	case KindArray:
		return "array"
	case KindMap:
		return "map"
	case KindUnion:
		return "union"
	case KindFixed:
		return "fixed"
	case KindRef:
		return "ref"
	default:
		return "invalid"
	}
}

// Schema is the parsed form of one Avro schema. All variants share
// this struct; unused fields are zero-valued. Callers inspect Kind
// and read only the fields relevant to that kind.
type Schema struct {
	Kind Kind

	// Named-type metadata — set when Kind is Record, Enum, or Fixed.
	// Name is required; Namespace, Aliases, and Doc are optional.
	Name      string
	Namespace string
	Aliases   []string
	Doc       string

	// Record fields — set when Kind is Record.
	Fields []Field

	// Enum metadata — Symbols required, Default optional, Doc shared
	// with the named-type block above.
	Symbols []string
	Default string

	// Array / Map element type — set when Kind is Array / Map.
	Items *Schema

	// Union branches in declaration order — set when Kind is Union.
	// Avro's spec forbids unions of unions and more than one non-named
	// branch of the same primitive kind; Parse enforces both.
	Branches []*Schema

	// Fixed byte-count — set when Kind is Fixed.
	Size int

	// Unresolved named reference — set when Kind is Ref. Name holds
	// the referenced type name verbatim as it appeared in the JSON.
	// Callers that need resolution read Names from the root schema
	// (populated by Parse).

	// Names is the schema's symbol table — every named type
	// defined inside the schema, keyed by its bare name and its
	// fully-qualified `namespace.name` form (when a namespace was
	// declared). Populated only on the root Schema returned by
	// Parse; nested Schemas carry a nil Names and defer to the
	// root. Callers walking the tree pass the root's Names down to
	// resolve KindRef nodes.
	Names map[string]*Schema
}

// Field is one record field.
type Field struct {
	Name    string
	Type    *Schema
	Doc     string
	Order   string
	Aliases []string

	// Default carries the raw JSON of the field's default value, or
	// is empty if the field has no default. The parser does NOT
	// validate that Default matches Type — that check belongs to
	// writers that encode records with this schema, not to the
	// registry's validity check.
	Default json.RawMessage

	// HasDefault distinguishes a declared null default (Default =
	// `null`) from a missing default field. The two have different
	// Avro semantics: a field with `null` default is still optional
	// and defaults to null; a field with no default is required.
	HasDefault bool
}

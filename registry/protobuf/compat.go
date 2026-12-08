package protobuf

import (
	"errors"
	"fmt"
)

// CheckCompatible reports whether `writer`-produced data is readable
// by the `reader` schema under Protobuf's wire-compatibility rules.
// nil means compatible; a non-nil error names the first violation
// with a dot-separated path so operators can point at the offending
// node in a large schema.
//
// Mapping to the Confluent compatibility modes:
//
//   - BACKWARD: new schema reads old data → CheckCompatible(reader=new, writer=old)
//   - FORWARD:  old schema reads new data → CheckCompatible(reader=old, writer=new)
//   - FULL:     both — run both directions and require both to pass.
//
// Covered rules:
//
//   - Top-level messages matched by name. For each pair:
//     fields keyed by tag number — shared tags must have compatible
//     types and labels; tags present on only one side are fine
//     (protobuf's unknown-field semantics preserve writer-only tags,
//     and reader-only tags default-fill).
//   - Scalar types grouped by wire format (varint, zigzag varint,
//     length-delimited, 32-bit, 64-bit); types in the same group are
//     interchangeable.
//   - Message- and enum-typed field refs compared by type name;
//     recursive compatibility is enforced via the top-level and
//     nested-type passes that visit each referenced type.
//   - Nested messages and enums checked pairwise by name within
//     their parent.
//   - Top-level enums matched by name. For each pair: values shared
//     by name must share the same tag number — tag drift breaks
//     readers that have already decoded the old tag.
//   - Map fields require both sides to be maps with compatible key
//     and value types.
//
// Deliberately NOT covered yet:
//
//   - Field name changes. Protobuf's wire format is tag-based, so
//     rename is wire-compatible; this checker follows that.
//   - `reserved` enforcement across schemas.
//   - Default-value changes (proto2 defaults; proto3 implicit).
//   - Services / RPC compatibility.
func CheckCompatible(reader, writer *Proto) error {
	if reader == nil || writer == nil {
		return errors.New("protobuf: CheckCompatible: nil schema")
	}
	writerMsgs := indexMessages(writer.Messages)
	for _, rm := range reader.Messages {
		wm, ok := writerMsgs[rm.Name]
		if !ok {
			// Reader declares a message writer doesn't produce —
			// writer just never emits it; reader never receives it.
			continue
		}
		if err := checkMessageCompat(rm, wm, rm.Name); err != nil {
			return err
		}
	}
	writerEnums := indexEnums(writer.Enums)
	for _, re := range reader.Enums {
		if we, ok := writerEnums[re.Name]; ok {
			if err := checkEnumCompat(re, we, re.Name); err != nil {
				return err
			}
		}
	}
	return nil
}

func indexMessages(ms []*Message) map[string]*Message {
	out := make(map[string]*Message, len(ms))
	for _, m := range ms {
		out[m.Name] = m
	}
	return out
}

func indexEnums(es []*Enum) map[string]*Enum {
	out := make(map[string]*Enum, len(es))
	for _, e := range es {
		out[e.Name] = e
	}
	return out
}

func checkMessageCompat(reader, writer *Message, path string) error {
	// Fields are keyed by tag number on the wire. Shared tags must
	// have compatible types and labels; tags present on only one
	// side are fine under protobuf's unknown-field semantics.
	writerByTag := make(map[int]Field, len(writer.Fields))
	for _, f := range writer.Fields {
		writerByTag[f.Number] = f
	}
	for _, rf := range reader.Fields {
		wf, ok := writerByTag[rf.Number]
		if !ok {
			continue
		}
		if err := checkFieldCompat(rf, wf, fmt.Sprintf("%s.%s", path, rf.Name)); err != nil {
			return err
		}
	}
	// Recurse into nested messages and enums that exist on both sides.
	writerNested := indexMessages(writer.Nested)
	for _, rn := range reader.Nested {
		if wn, ok := writerNested[rn.Name]; ok {
			if err := checkMessageCompat(rn, wn, fmt.Sprintf("%s.%s", path, rn.Name)); err != nil {
				return err
			}
		}
	}
	writerNestedEnums := indexEnums(writer.Enums)
	for _, re := range reader.Enums {
		if we, ok := writerNestedEnums[re.Name]; ok {
			if err := checkEnumCompat(re, we, fmt.Sprintf("%s.%s", path, re.Name)); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkFieldCompat(reader, writer Field, path string) error {
	if reader.Label != writer.Label && !labelsEquivalent(reader.Label, writer.Label) {
		return fmt.Errorf("protobuf: %s: label mismatch — reader=%s writer=%s",
			path, labelName(reader.Label), labelName(writer.Label))
	}
	if reader.IsMap() != writer.IsMap() {
		return fmt.Errorf("protobuf: %s: map/non-map mismatch — reader=%v writer=%v",
			path, reader.IsMap(), writer.IsMap())
	}
	if reader.IsMap() {
		if !typesCompatible(reader.MapKey, writer.MapKey) {
			return fmt.Errorf("protobuf: %s: map key type mismatch — reader=%s writer=%s",
				path, reader.MapKey, writer.MapKey)
		}
		if !typesCompatible(reader.MapValue, writer.MapValue) {
			return fmt.Errorf("protobuf: %s: map value type mismatch — reader=%s writer=%s",
				path, reader.MapValue, writer.MapValue)
		}
		return nil
	}
	if !typesCompatible(reader.Type, writer.Type) {
		return fmt.Errorf("protobuf: %s: field type mismatch — reader=%s writer=%s",
			path, reader.Type, writer.Type)
	}
	return nil
}

// labelsEquivalent treats LabelSingular and LabelOptional as the
// same wire shape. In proto3, `optional` only toggles explicit
// presence tracking; the serialized bytes are identical.
// LabelRepeated and LabelRequired are each distinct — switching to
// or from either changes wire semantics.
func labelsEquivalent(a, b FieldLabel) bool {
	norm := func(l FieldLabel) FieldLabel {
		if l == LabelOptional {
			return LabelSingular
		}
		return l
	}
	return norm(a) == norm(b)
}

func labelName(l FieldLabel) string {
	if s := l.String(); s != "" {
		return s
	}
	return "singular"
}

// typesCompatible reports whether two protobuf type names describe
// wire-compatible shapes. Scalars in the same wire group are
// interchangeable (int32 ↔ int64 ↔ uint32 ↔ uint64 ↔ bool ↔ enum
// on varint; string ↔ bytes on length-delim; etc.). Message- and
// enum-typed refs are compared by name — recursive compatibility is
// enforced through the top-level and nested-type passes.
func typesCompatible(a, b string) bool {
	if a == b {
		return true
	}
	ga, oka := scalarWireGroup(a)
	gb, okb := scalarWireGroup(b)
	if oka && okb {
		return ga == gb
	}
	return false
}

// wireGroup identifies the on-the-wire shape of a protobuf scalar.
// Types in the same group encode/decode identically — the receiver
// sees the same bytes regardless of which name the writer used.
type wireGroup uint8

const (
	wgUnknown  wireGroup = iota
	wgVarint             // int32, int64, uint32, uint64, bool
	wgZigzag             // sint32, sint64
	wgLenDelim           // string, bytes
	wg32                 // fixed32, sfixed32, float
	wg64                 // fixed64, sfixed64, double
)

func scalarWireGroup(typ string) (wireGroup, bool) {
	switch typ {
	case "int32", "int64", "uint32", "uint64", "bool":
		return wgVarint, true
	case "sint32", "sint64":
		return wgZigzag, true
	case "string", "bytes":
		return wgLenDelim, true
	case "fixed32", "sfixed32", "float":
		return wg32, true
	case "fixed64", "sfixed64", "double":
		return wg64, true
	}
	return wgUnknown, false
}

func checkEnumCompat(reader, writer *Enum, path string) error {
	// For each name present in both: tag numbers must match. Readers
	// that have already decoded the old tag would misinterpret the
	// new one, so this is a hard break regardless of direction.
	writerByName := make(map[string]int, len(writer.Values))
	for _, v := range writer.Values {
		writerByName[v.Name] = v.Number
	}
	for _, rv := range reader.Values {
		wn, ok := writerByName[rv.Name]
		if !ok {
			continue
		}
		if rv.Number != wn {
			return fmt.Errorf("protobuf: %s: enum value %q tag mismatch — reader=%d writer=%d",
				path, rv.Name, rv.Number, wn)
		}
	}
	return nil
}

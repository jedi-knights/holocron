package avro

import (
	"errors"
	"fmt"
)

// CheckCompatible reports whether `writer` data can be read with the
// `reader` schema under Avro's schema-resolution rules. nil means
// compatible; a non-nil error names the first violation, with a
// dot-separated path to the offending node so a large schema is
// debuggable.
//
// Mapping to the Confluent compatibility modes:
//
//   - BACKWARD: new schema reads old data → CheckCompatible(reader=new, writer=old)
//   - FORWARD:  old schema reads new data → CheckCompatible(reader=old, writer=new)
//   - FULL:     both — run both directions and require both to pass.
//
// Covered rules (from the Avro 1.11 spec):
//
//   - Primitive types match exactly, OR writer promotes to reader
//     (int → long/float/double; long → float/double; float → double;
//     string ↔ bytes).
//
//   - Record field matching by name: writer fields not in reader are
//     ignored; reader fields not in writer must declare a default.
//
//   - Enum: every writer symbol must appear in reader, UNLESS reader
//     declares a default symbol (then unknown writer symbols resolve
//     to the default).
//
//   - Array / map: element type recurses.
//
//   - Union writer: every writer branch must match some reader
//     position (reader union: any branch; reader non-union: the
//     reader schema itself).
//
//   - Union reader + non-union writer: the writer type must match
//     one reader branch.
//
//   - Fixed: same name, same size.
//
//   - Type-level aliases on record / enum / fixed: a reader named
//     "UserV2" with aliases ["User"] accepts a writer named "User".
//     The reader declares what old names it will answer to.
//
//   - Field-level aliases: a reader field named "email" with
//     aliases ["email_addr"] matches a writer field named
//     "email_addr". Alias lookup is strict literal — namespace-
//     qualified vs. unqualified names must match exactly.
//
//   - Named-reference resolution. KindRef nodes resolve against the
//     root schema's Names symbol table before comparison, so a
//     writer field whose type is the string "User" and a reader
//     field whose type is the inline {"type":"record","name":"User",
//     ...} compare equal when both resolve to the same record
//     shape. Cycle guard: pairs of (reader, writer) already in-flight
//     short-circuit as compatible so self-referential records don't
//     loop.
//
// Deliberately NOT covered yet (follow-on slices):
//
//   - Default-value validation against the field type. Avro allows
//     any JSON for Default; this checker trusts the parser caller.
func CheckCompatible(reader, writer *Schema) error {
	if reader == nil || writer == nil {
		return errors.New("avro: CheckCompatible: nil schema")
	}
	st := &compatState{
		readerNames: reader.Names,
		writerNames: writer.Names,
		visited:     make(map[visitedPair]struct{}),
	}
	return st.compat(reader, writer, "")
}

// compatState carries the symbol tables of the two schemas under
// comparison plus a cycle-guard set. Threading it through the
// recursion lets ref resolution land without reshuffling the call
// graph at every site.
type compatState struct {
	readerNames map[string]*Schema
	writerNames map[string]*Schema
	visited     map[visitedPair]struct{}
}

type visitedPair struct{ reader, writer *Schema }

// resolve returns the definition s names, or s itself when s is not
// a KindRef (or the ref doesn't resolve — callers see the original
// KindRef and the downstream kind-mismatch branch handles it).
func (st *compatState) resolve(s *Schema, reader bool) *Schema {
	if s.Kind != KindRef {
		return s
	}
	names := st.writerNames
	if reader {
		names = st.readerNames
	}
	if names == nil {
		return s
	}
	if resolved, ok := names[s.Name]; ok && resolved != nil {
		return resolved
	}
	return s
}

func (st *compatState) compat(reader, writer *Schema, path string) error {
	// Writer-is-union: every writer branch must be readable.
	if writer.Kind == KindUnion {
		for i, wb := range writer.Branches {
			if err := st.compat(reader, wb, fmt.Sprintf("%s(writer union[%d])", path, i)); err != nil {
				return err
			}
		}
		return nil
	}
	// Reader-is-union, writer is non-union: writer must match one branch.
	if reader.Kind == KindUnion {
		for _, rb := range reader.Branches {
			if st.compat(rb, writer, path) == nil {
				return nil
			}
		}
		return fmt.Errorf("avro: %s: writer type %s does not match any reader-union branch", pathOrRoot(path), writer.Kind)
	}
	// Both non-union from here.

	// Named-reference resolution: a KindRef on either (or both) sides
	// resolves against the appropriate schema's Names table. The
	// cycle guard below short-circuits pairs we're already comparing
	// so self-referential records (a tree node with a field of its
	// own type) don't loop.
	if reader.Kind == KindRef || writer.Kind == KindRef {
		// Same-name ref/ref: short-circuit as compatible, matching
		// the pre-resolution behaviour. Avoids resolving a type
		// that would just resolve to itself on both sides.
		if reader.Kind == KindRef && writer.Kind == KindRef && reader.Name == writer.Name {
			return nil
		}
		resolvedReader := st.resolve(reader, true)
		resolvedWriter := st.resolve(writer, false)
		// If neither side resolved (both are still KindRef with
		// different names, and neither Names map had them), the
		// conservative reject still fires — nothing was gained by
		// resolution.
		if resolvedReader == reader && resolvedWriter == writer {
			return fmt.Errorf("avro: %s: unresolved refs — reader=%q writer=%q",
				pathOrRoot(path), reader.Name, writer.Name)
		}
		pair := visitedPair{reader: resolvedReader, writer: resolvedWriter}
		if _, seen := st.visited[pair]; seen {
			return nil
		}
		st.visited[pair] = struct{}{}
		defer delete(st.visited, pair)
		return st.compat(resolvedReader, resolvedWriter, path)
	}

	// Primitive match or promotion.
	if isPrimitive(reader.Kind) && isPrimitive(writer.Kind) {
		if reader.Kind == writer.Kind || promotable(writer.Kind, reader.Kind) {
			return nil
		}
		return fmt.Errorf("avro: %s: incompatible primitive types — writer=%s reader=%s", pathOrRoot(path), writer.Kind, reader.Kind)
	}

	// Complex kinds must match exactly on this axis.
	if reader.Kind != writer.Kind {
		return fmt.Errorf("avro: %s: kind mismatch — writer=%s reader=%s", pathOrRoot(path), writer.Kind, reader.Kind)
	}

	switch reader.Kind {
	case KindRecord:
		return st.compatRecord(reader, writer, path)
	case KindEnum:
		return compatEnum(reader, writer, path)
	case KindArray:
		return st.compat(reader.Items, writer.Items, path+".items")
	case KindMap:
		return st.compat(reader.Items, writer.Items, path+".values")
	case KindFixed:
		if !nameOrAlias(reader.Name, reader.Aliases, writer.Name) {
			return fmt.Errorf("avro: %s: fixed name mismatch — writer=%q reader=%q (aliases=%v)", pathOrRoot(path), writer.Name, reader.Name, reader.Aliases)
		}
		if reader.Size != writer.Size {
			return fmt.Errorf("avro: %s: fixed %q size mismatch — writer=%d reader=%d", pathOrRoot(path), reader.Name, writer.Size, reader.Size)
		}
		return nil
	}
	return fmt.Errorf("avro: %s: unhandled kind %s", pathOrRoot(path), reader.Kind)
}

// nameOrAlias reports whether candidate matches canonical or any of
// aliases. Avro's reader-declares-what-it-accepts shape — the alias
// list lives on the reader side and admits writer names that the
// schema would otherwise reject.
func nameOrAlias(canonical string, aliases []string, candidate string) bool {
	if candidate == canonical {
		return true
	}
	for _, a := range aliases {
		if candidate == a {
			return true
		}
	}
	return false
}

func (st *compatState) compatRecord(reader, writer *Schema, path string) error {
	// Enforce the reader's accepted-name set on the record itself
	// first, same as enum / fixed. The parser leaves records without
	// a top-level name when they're inline, so the check only fires
	// when both sides carry names.
	if reader.Name != "" && writer.Name != "" && !nameOrAlias(reader.Name, reader.Aliases, writer.Name) {
		return fmt.Errorf("avro: %s: record name mismatch — writer=%q reader=%q (aliases=%v)", pathOrRoot(path), writer.Name, reader.Name, reader.Aliases)
	}
	// Index writer fields by name for lookup.
	writerFields := make(map[string]*Field, len(writer.Fields))
	for i := range writer.Fields {
		writerFields[writer.Fields[i].Name] = &writer.Fields[i]
	}
	// For each reader field: match a writer field either by the
	// reader's canonical name OR by any reader-declared alias. If no
	// match, the reader's default fills the gap — but only if the
	// field actually has one.
	for i := range reader.Fields {
		rf := &reader.Fields[i]
		wf, ok := writerFields[rf.Name]
		if !ok {
			for _, alias := range rf.Aliases {
				if w, aliased := writerFields[alias]; aliased {
					wf, ok = w, true
					break
				}
			}
		}
		if !ok {
			if !rf.HasDefault {
				return fmt.Errorf("avro: %s.fields[%s]: reader requires field absent from writer (no default; aliases=%v)", pathOrRoot(path), rf.Name, rf.Aliases)
			}
			continue
		}
		if err := st.compat(rf.Type, wf.Type, fmt.Sprintf("%s.fields[%s]", path, rf.Name)); err != nil {
			return err
		}
	}
	// Writer fields not in reader are silently dropped — that's
	// Avro's resolution rule, no action needed.
	return nil
}

func compatEnum(reader, writer *Schema, path string) error {
	if !nameOrAlias(reader.Name, reader.Aliases, writer.Name) {
		return fmt.Errorf("avro: %s: enum name mismatch — writer=%q reader=%q (aliases=%v)", pathOrRoot(path), writer.Name, reader.Name, reader.Aliases)
	}
	readerSet := make(map[string]struct{}, len(reader.Symbols))
	for _, s := range reader.Symbols {
		readerSet[s] = struct{}{}
	}
	for _, ws := range writer.Symbols {
		if _, ok := readerSet[ws]; ok {
			continue
		}
		if reader.Default != "" {
			// Unknown writer symbol resolves to reader's default —
			// compatible.
			continue
		}
		return fmt.Errorf("avro: %s: enum %q: writer symbol %q absent from reader (no default)", pathOrRoot(path), reader.Name, ws)
	}
	return nil
}

func promotable(from, to Kind) bool {
	switch from {
	case KindInt:
		switch to {
		case KindLong, KindFloat, KindDouble:
			return true
		}
	case KindLong:
		switch to {
		case KindFloat, KindDouble:
			return true
		}
	case KindFloat:
		if to == KindDouble {
			return true
		}
	case KindString:
		if to == KindBytes {
			return true
		}
	case KindBytes:
		if to == KindString {
			return true
		}
	}
	return false
}

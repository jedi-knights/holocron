package avro

import (
	"encoding/json"
	"errors"
	"fmt"
)

// Parse parses an Avro schema (JSON form) into a Schema tree. The
// text must be valid JSON that satisfies the Avro schema grammar:
//
//   - A JSON string names a primitive type or a previously-defined
//     named type.
//   - A JSON array names a union; every element is itself a schema.
//   - A JSON object carries a "type" field whose value names the
//     kind (primitive name, "record", "enum", "array", "map",
//     "fixed") and whose siblings carry kind-specific attributes.
//
// Named-type references are left as KindRef nodes; the parser does
// not resolve them to their defining node. Callers that need
// resolution can walk the tree in a second pass.
//
// Returned errors include a path breadcrumb (field path or branch
// index) so operators can point at the offending node in a large
// schema.
func Parse(text string) (*Schema, error) {
	if text == "" {
		return nil, errors.New("avro: empty schema")
	}
	var raw any
	if err := json.Unmarshal([]byte(text), &raw); err != nil {
		return nil, fmt.Errorf("avro: not valid JSON: %w", err)
	}
	p := &parser{names: make(map[string]*Schema)}
	s, err := p.parse(raw, "")
	if err != nil {
		return nil, err
	}
	// Expose the symbol table on the root so compat / consumers
	// can resolve KindRef nodes without re-walking. Only the root
	// carries Names; nested Schemas defer to it.
	s.Names = p.names
	return s, nil
}

// parser carries the symbol table of named types seen so far so a
// field or branch can legally reference a record/enum/fixed defined
// earlier in the schema. The map stores the defining *Schema so
// callers that resolve refs can recover the full type, not just
// the fact that it was declared.
type parser struct {
	names map[string]*Schema
}

func (p *parser) parse(raw any, path string) (*Schema, error) {
	switch v := raw.(type) {
	case string:
		return p.parseString(v, path)
	case []any:
		return p.parseUnion(v, path)
	case map[string]any:
		return p.parseObject(v, path)
	default:
		return nil, fmt.Errorf("avro: %s: expected string / array / object, got %T", pathOrRoot(path), raw)
	}
}

// parseString handles a bare string schema — either a primitive
// type name ("null", "int", ...) or a reference to a named type
// defined earlier in the document.
func (p *parser) parseString(name, path string) (*Schema, error) {
	if k, ok := primitiveKind(name); ok {
		return &Schema{Kind: k}, nil
	}
	// Named reference. Must have been declared earlier — Avro's
	// name-resolution rule is strict left-to-right during parse.
	if _, known := p.names[name]; !known {
		return nil, fmt.Errorf("avro: %s: unknown type name %q (primitive or earlier-defined named type expected)", pathOrRoot(path), name)
	}
	return &Schema{Kind: KindRef, Name: name}, nil
}

// parseUnion handles a JSON-array schema — the Avro union type.
// Avro forbids immediate union-of-union and forbids more than one
// non-named branch of the same primitive kind.
func (p *parser) parseUnion(arr []any, path string) (*Schema, error) {
	if len(arr) == 0 {
		return nil, fmt.Errorf("avro: %s: empty union", pathOrRoot(path))
	}
	branches := make([]*Schema, 0, len(arr))
	seen := make(map[Kind]struct{}) // dup-primitive guard
	for i, item := range arr {
		branch, err := p.parse(item, fmt.Sprintf("%s[%d]", path, i))
		if err != nil {
			return nil, err
		}
		if branch.Kind == KindUnion {
			return nil, fmt.Errorf("avro: %s[%d]: unions must not contain other unions", pathOrRoot(path), i)
		}
		if isPrimitive(branch.Kind) {
			if _, dup := seen[branch.Kind]; dup {
				return nil, fmt.Errorf("avro: %s[%d]: duplicate %s branch in union", pathOrRoot(path), i, branch.Kind)
			}
			seen[branch.Kind] = struct{}{}
		}
		branches = append(branches, branch)
	}
	return &Schema{Kind: KindUnion, Branches: branches}, nil
}

// parseObject handles the object form of a schema — carries a
// "type" field and kind-specific siblings.
func (p *parser) parseObject(obj map[string]any, path string) (*Schema, error) {
	typeVal, ok := obj["type"]
	if !ok {
		return nil, fmt.Errorf("avro: %s: object schema missing \"type\" field", pathOrRoot(path))
	}
	typeName, ok := typeVal.(string)
	if !ok {
		// Avro allows nested union/record in the "type" position
		// via arrays / objects; redirect through the top-level
		// dispatcher.
		return p.parse(typeVal, path)
	}
	if k, ok := primitiveKind(typeName); ok {
		// {"type": "string"} is just the primitive; attributes on
		// the object (e.g., logicalType) are preserved only in the
		// JSON output, not surfaced on Schema. Keep the parser
		// strict about the shape being valid — ignore unknown
		// siblings rather than erroring, which matches Avro's
		// forward-compat posture.
		return &Schema{Kind: k}, nil
	}
	switch typeName {
	case "record":
		return p.parseRecord(obj, path)
	case "enum":
		return p.parseEnum(obj, path)
	case "array":
		return p.parseArray(obj, path)
	case "map":
		return p.parseMap(obj, path)
	case "fixed":
		return p.parseFixed(obj, path)
	default:
		// Not a primitive, not a named-complex kind — treat as a
		// ref if the name is a known earlier-defined type.
		if _, known := p.names[typeName]; known {
			return &Schema{Kind: KindRef, Name: typeName}, nil
		}
		return nil, fmt.Errorf("avro: %s: unknown \"type\" value %q", pathOrRoot(path), typeName)
	}
}

func (p *parser) parseRecord(obj map[string]any, path string) (*Schema, error) {
	name, err := requiredString(obj, "name", path)
	if err != nil {
		return nil, err
	}
	s := &Schema{Kind: KindRecord, Name: name}
	s.Namespace, _ = obj["namespace"].(string)
	s.Doc, _ = obj["doc"].(string)
	s.Aliases = optionalStringSlice(obj, "aliases")

	// Register the name BEFORE parsing fields so a record can
	// reference itself (e.g., a tree node with a child of its own
	// type).
	p.names[name] = s
	if s.Namespace != "" {
		p.names[s.Namespace+"."+name] = s
	}

	fieldsRaw, ok := obj["fields"].([]any)
	if !ok {
		return nil, fmt.Errorf("avro: %s: record %q missing \"fields\" array", pathOrRoot(path), name)
	}
	s.Fields = make([]Field, 0, len(fieldsRaw))
	fieldNames := make(map[string]struct{}, len(fieldsRaw))
	for i, fraw := range fieldsRaw {
		fobj, ok := fraw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("avro: %s.fields[%d]: expected object, got %T", pathOrRoot(path), i, fraw)
		}
		fname, err := requiredString(fobj, "name", fmt.Sprintf("%s.fields[%d]", path, i))
		if err != nil {
			return nil, err
		}
		if _, dup := fieldNames[fname]; dup {
			return nil, fmt.Errorf("avro: %s.fields[%d]: duplicate field name %q", pathOrRoot(path), i, fname)
		}
		fieldNames[fname] = struct{}{}

		typeRaw, ok := fobj["type"]
		if !ok {
			return nil, fmt.Errorf("avro: %s.fields[%d]: missing \"type\"", pathOrRoot(path), i)
		}
		ftype, err := p.parse(typeRaw, fmt.Sprintf("%s.fields[%d]", path, i))
		if err != nil {
			return nil, err
		}

		f := Field{
			Name:    fname,
			Type:    ftype,
			Aliases: optionalStringSlice(fobj, "aliases"),
		}
		f.Doc, _ = fobj["doc"].(string)
		f.Order, _ = fobj["order"].(string)
		if defRaw, present := fobj["default"]; present {
			f.HasDefault = true
			encoded, mErr := json.Marshal(defRaw)
			if mErr != nil {
				return nil, fmt.Errorf("avro: %s.fields[%d].default: %w", pathOrRoot(path), i, mErr)
			}
			f.Default = encoded
		}
		s.Fields = append(s.Fields, f)
	}
	return s, nil
}

func (p *parser) parseEnum(obj map[string]any, path string) (*Schema, error) {
	name, err := requiredString(obj, "name", path)
	if err != nil {
		return nil, err
	}
	s := &Schema{Kind: KindEnum, Name: name}
	s.Namespace, _ = obj["namespace"].(string)
	s.Doc, _ = obj["doc"].(string)
	s.Aliases = optionalStringSlice(obj, "aliases")
	s.Symbols = optionalStringSlice(obj, "symbols")
	if len(s.Symbols) == 0 {
		return nil, fmt.Errorf("avro: %s: enum %q missing \"symbols\"", pathOrRoot(path), name)
	}
	seen := make(map[string]struct{}, len(s.Symbols))
	for _, sym := range s.Symbols {
		if _, dup := seen[sym]; dup {
			return nil, fmt.Errorf("avro: %s: enum %q has duplicate symbol %q", pathOrRoot(path), name, sym)
		}
		seen[sym] = struct{}{}
	}
	if def, ok := obj["default"].(string); ok {
		if _, known := seen[def]; !known {
			return nil, fmt.Errorf("avro: %s: enum %q default %q not in symbols", pathOrRoot(path), name, def)
		}
		s.Default = def
	}
	p.names[name] = s
	if s.Namespace != "" {
		p.names[s.Namespace+"."+name] = s
	}
	return s, nil
}

func (p *parser) parseArray(obj map[string]any, path string) (*Schema, error) {
	itemsRaw, ok := obj["items"]
	if !ok {
		return nil, fmt.Errorf("avro: %s: array missing \"items\"", pathOrRoot(path))
	}
	items, err := p.parse(itemsRaw, path+".items")
	if err != nil {
		return nil, err
	}
	return &Schema{Kind: KindArray, Items: items}, nil
}

func (p *parser) parseMap(obj map[string]any, path string) (*Schema, error) {
	valuesRaw, ok := obj["values"]
	if !ok {
		return nil, fmt.Errorf("avro: %s: map missing \"values\"", pathOrRoot(path))
	}
	values, err := p.parse(valuesRaw, path+".values")
	if err != nil {
		return nil, err
	}
	return &Schema{Kind: KindMap, Items: values}, nil
}

func (p *parser) parseFixed(obj map[string]any, path string) (*Schema, error) {
	name, err := requiredString(obj, "name", path)
	if err != nil {
		return nil, err
	}
	s := &Schema{Kind: KindFixed, Name: name}
	s.Namespace, _ = obj["namespace"].(string)
	s.Aliases = optionalStringSlice(obj, "aliases")

	sizeRaw, ok := obj["size"]
	if !ok {
		return nil, fmt.Errorf("avro: %s: fixed %q missing \"size\"", pathOrRoot(path), name)
	}
	sizeF, ok := sizeRaw.(float64)
	if !ok {
		return nil, fmt.Errorf("avro: %s: fixed %q size must be a number", pathOrRoot(path), name)
	}
	size := int(sizeF)
	if size < 0 || float64(size) != sizeF {
		return nil, fmt.Errorf("avro: %s: fixed %q size must be a non-negative integer", pathOrRoot(path), name)
	}
	s.Size = size
	p.names[name] = s
	if s.Namespace != "" {
		p.names[s.Namespace+"."+name] = s
	}
	return s, nil
}

func primitiveKind(name string) (Kind, bool) {
	switch name {
	case "null":
		return KindNull, true
	case "boolean":
		return KindBoolean, true
	case "int":
		return KindInt, true
	case "long":
		return KindLong, true
	case "float":
		return KindFloat, true
	case "double":
		return KindDouble, true
	case "bytes":
		return KindBytes, true
	case "string":
		return KindString, true
	}
	return KindInvalid, false
}

func isPrimitive(k Kind) bool {
	switch k {
	case KindNull, KindBoolean, KindInt, KindLong, KindFloat, KindDouble, KindBytes, KindString:
		return true
	}
	return false
}

func requiredString(obj map[string]any, key, path string) (string, error) {
	v, ok := obj[key]
	if !ok {
		return "", fmt.Errorf("avro: %s: missing required %q", pathOrRoot(path), key)
	}
	s, ok := v.(string)
	if !ok || s == "" {
		return "", fmt.Errorf("avro: %s: %q must be a non-empty string", pathOrRoot(path), key)
	}
	return s, nil
}

func optionalStringSlice(obj map[string]any, key string) []string {
	raw, ok := obj[key].([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, v := range raw {
		if s, ok := v.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func pathOrRoot(p string) string {
	if p == "" {
		return "<root>"
	}
	return p
}

package avro

import "encoding/json"

// Looks reports whether schemaText structurally looks like Avro —
// i.e., parsing it as JSON yields a top-level object whose "type"
// field names a complex Avro kind that JSON Schema does not reuse:
// "record", "enum", "fixed", or "map".
//
// The detection is deliberately narrow. Bare primitives and unions
// are valid Avro but the JSON encoding overlaps with other schema
// languages (and with raw JSON values), so they're ambiguous. Only
// these four kinds give the registry a confident Avro signal without
// risking false-rejection of a valid non-Avro schema.
//
// Looks returning false does NOT mean the text is non-Avro; it means
// the text is not UNAMBIGUOUSLY Avro. Callers that want to assert
// Avro should use an explicit schema-type parameter instead of
// detection.
func Looks(schemaText string) bool {
	if schemaText == "" {
		return false
	}
	var raw map[string]any
	if err := json.Unmarshal([]byte(schemaText), &raw); err != nil {
		return false
	}
	t, _ := raw["type"].(string)
	switch t {
	case "record", "enum", "fixed", "map":
		return true
	}
	return false
}

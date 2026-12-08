package protobuf

import "strings"

// Looks reports whether schemaText structurally looks like a .proto
// file. Detection is narrow: we require either a syntax statement
// or a top-level keyword (message / enum / service / package /
// import / option) outside any JSON-shaped wrapper, so Avro and
// JSON-Schema payloads do not trigger it.
//
// Looks returning false does NOT mean the text is non-Protobuf; it
// means the text is not UNAMBIGUOUSLY Protobuf. Callers that want to
// assert Protobuf should use an explicit schema-type parameter
// instead of detection.
func Looks(schemaText string) bool {
	if schemaText == "" {
		return false
	}
	trimmed := strings.TrimSpace(schemaText)
	if trimmed == "" {
		return false
	}
	// JSON-shaped payloads are definitely not Protobuf — we want
	// Avro and JSON-Schema to pass through this detector without
	// triggering.
	if trimmed[0] == '{' || trimmed[0] == '[' || trimmed[0] == '"' {
		return false
	}
	for _, line := range strings.Split(trimmed, "\n") {
		line = strings.TrimSpace(stripLineComment(line))
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "syntax") && strings.Contains(line, "=") {
			return true
		}
		for _, kw := range []string{"message ", "enum ", "service ", "package ", "import ", "option "} {
			if strings.HasPrefix(line, kw) {
				return true
			}
		}
		// First non-empty, non-comment line didn't match — bail. We
		// don't want a .proto with a stray leading block comment to
		// be the common case, but we also don't want to deep-parse
		// here.
		return false
	}
	return false
}

func stripLineComment(line string) string {
	if idx := strings.Index(line, "//"); idx >= 0 {
		return line[:idx]
	}
	return line
}

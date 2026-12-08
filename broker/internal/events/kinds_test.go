package events

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"testing"
)

// TestAllKindsCoversEveryConstant keeps AllKinds honest by reading the
// declarations rather than trusting them. A Kind constant that is not
// in AllKinds cannot be used in an /events ?kind= filter, and the
// symptom — a stream that is silently empty forever — points nowhere
// near the missing slice entry. Parsing the source is the only check
// that actually fails when the two drift, since Go offers no way to
// enumerate a type's constants at runtime.
func TestAllKindsCoversEveryConstant(t *testing.T) {
	// Arrange
	declared := kindConstantsInSource(t, "events.go")
	listed := make(map[Kind]int, len(AllKinds))
	for _, k := range AllKinds {
		listed[k]++
	}

	// Act / Assert — every declared constant is listed exactly once.
	for _, k := range declared {
		switch listed[k] {
		case 1:
			// Covered.
		case 0:
			t.Errorf("Kind %q is declared but missing from AllKinds; "+
				"it cannot be used in an /events ?kind= filter", k)
		default:
			t.Errorf("Kind %q appears %d times in AllKinds", k, listed[k])
		}
	}

	// And AllKinds invents nothing that is not declared.
	declaredSet := make(map[Kind]struct{}, len(declared))
	for _, k := range declared {
		declaredSet[k] = struct{}{}
	}
	for _, k := range AllKinds {
		if _, ok := declaredSet[k]; !ok {
			t.Errorf("AllKinds contains %q, which no Kind constant declares", k)
		}
	}

	if len(declared) == 0 {
		t.Fatal("parsed no Kind constants; the parser or the file layout changed")
	}
}

// kindConstantsInSource returns the value of every `X Kind = "..."`
// constant declared in the named file of this package.
func kindConstantsInSource(t *testing.T, filename string) []Kind {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), filename, nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", filename, err)
	}

	var kinds []Kind
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			// Only `name Kind = "literal"` forms. A const block that
			// omits the type on later lines inherits it, but the Kind
			// block spells the type out on every line, so requiring it
			// keeps this parser simple and loud if that ever changes.
			if id, ok := vs.Type.(*ast.Ident); !ok || id.Name != "Kind" {
				continue
			}
			for _, v := range vs.Values {
				lit, ok := v.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				val, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatalf("unquote %s: %v", lit.Value, err)
				}
				kinds = append(kinds, Kind(val))
			}
		}
	}
	return kinds
}

package protobuf

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

type tokenKind uint8

const (
	tkEOF tokenKind = iota
	tkIdent
	tkInt    // decimal, hex, or octal integer literal
	tkFloat  // decimal with `.` or exponent
	tkString // quoted string; text holds the unquoted body

	tkSemicolon // ;
	tkLBrace    // {
	tkRBrace    // }
	tkLParen    // (
	tkRParen    // )
	tkLBracket  // [
	tkRBracket  // ]
	tkLAngle    // <
	tkRAngle    // >
	tkEquals    // =
	tkComma     // ,
	tkDot       // .
	tkMinus     // -
	tkPlus      // +
)

// token is one lexical unit. line and col are 1-based for the token's
// first byte and feed into parser error messages.
type token struct {
	kind tokenKind
	text string
	line int
	col  int
}

// String renders a token for error messages — `"message"` for an
// ident, `42` for a number, etc.
func (t token) String() string {
	switch t.kind {
	case tkEOF:
		return "EOF"
	case tkString:
		return fmt.Sprintf("%q", t.text)
	}
	return t.text
}

// tokenizer walks a .proto source byte-by-byte. Comments and
// whitespace are consumed inline and never emitted.
type tokenizer struct {
	src  string
	pos  int
	line int
	col  int
}

func newTokenizer(src string) *tokenizer {
	return &tokenizer{src: src, pos: 0, line: 1, col: 1}
}

// tokenize runs the tokenizer to EOF and returns the full token
// stream. Returning everything up-front keeps the parser trivially
// lookahead-capable without a ring buffer; proto files are small.
func tokenize(src string) ([]token, error) {
	tk := newTokenizer(src)
	var tokens []token
	for {
		t, err := tk.next()
		if err != nil {
			return nil, err
		}
		tokens = append(tokens, t)
		if t.kind == tkEOF {
			return tokens, nil
		}
	}
}

func (tk *tokenizer) next() (token, error) {
	if err := tk.skipWhitespaceAndComments(); err != nil {
		return token{}, err
	}
	if tk.pos >= len(tk.src) {
		return token{kind: tkEOF, line: tk.line, col: tk.col}, nil
	}
	startLine, startCol := tk.line, tk.col
	r, size := utf8.DecodeRuneInString(tk.src[tk.pos:])
	switch {
	case isIdentStart(r):
		return tk.readIdent(startLine, startCol), nil
	case isDigit(r):
		return tk.readNumber(startLine, startCol, false)
	case r == '"' || r == '\'':
		return tk.readString(startLine, startCol, r)
	}
	// Punctuation — single-rune tokens.
	tk.advance(size)
	switch r {
	case ';':
		return token{kind: tkSemicolon, text: ";", line: startLine, col: startCol}, nil
	case '{':
		return token{kind: tkLBrace, text: "{", line: startLine, col: startCol}, nil
	case '}':
		return token{kind: tkRBrace, text: "}", line: startLine, col: startCol}, nil
	case '(':
		return token{kind: tkLParen, text: "(", line: startLine, col: startCol}, nil
	case ')':
		return token{kind: tkRParen, text: ")", line: startLine, col: startCol}, nil
	case '[':
		return token{kind: tkLBracket, text: "[", line: startLine, col: startCol}, nil
	case ']':
		return token{kind: tkRBracket, text: "]", line: startLine, col: startCol}, nil
	case '<':
		return token{kind: tkLAngle, text: "<", line: startLine, col: startCol}, nil
	case '>':
		return token{kind: tkRAngle, text: ">", line: startLine, col: startCol}, nil
	case '=':
		return token{kind: tkEquals, text: "=", line: startLine, col: startCol}, nil
	case ',':
		return token{kind: tkComma, text: ",", line: startLine, col: startCol}, nil
	case '.':
		// `.` may introduce a fully-qualified ident (`.pkg.Type`) or
		// be its own token; we emit it as its own token and let the
		// parser decide.
		return token{kind: tkDot, text: ".", line: startLine, col: startCol}, nil
	case '-':
		return token{kind: tkMinus, text: "-", line: startLine, col: startCol}, nil
	case '+':
		return token{kind: tkPlus, text: "+", line: startLine, col: startCol}, nil
	}
	return token{}, fmt.Errorf("protobuf: unexpected character %q at line %d col %d", r, startLine, startCol)
}

// skipWhitespaceAndComments advances past spaces, newlines, and
// `//` / `/* */` comments. Block comments do not nest.
func (tk *tokenizer) skipWhitespaceAndComments() error {
	for tk.pos < len(tk.src) {
		r, size := utf8.DecodeRuneInString(tk.src[tk.pos:])
		if unicode.IsSpace(r) {
			tk.advance(size)
			continue
		}
		if r == '/' && tk.pos+1 < len(tk.src) {
			next := tk.src[tk.pos+1]
			if next == '/' {
				tk.advance(2)
				for tk.pos < len(tk.src) && tk.src[tk.pos] != '\n' {
					r2, s2 := utf8.DecodeRuneInString(tk.src[tk.pos:])
					_ = r2
					tk.advance(s2)
				}
				continue
			}
			if next == '*' {
				startLine, startCol := tk.line, tk.col
				tk.advance(2)
				for {
					if tk.pos >= len(tk.src) {
						return fmt.Errorf("protobuf: unterminated block comment opened at line %d col %d", startLine, startCol)
					}
					if tk.src[tk.pos] == '*' && tk.pos+1 < len(tk.src) && tk.src[tk.pos+1] == '/' {
						tk.advance(2)
						break
					}
					_, s2 := utf8.DecodeRuneInString(tk.src[tk.pos:])
					tk.advance(s2)
				}
				continue
			}
		}
		return nil
	}
	return nil
}

// advance consumes n bytes and updates line/col. n must point at a
// complete rune boundary (callers always pass the size reported by
// utf8.DecodeRuneInString).
func (tk *tokenizer) advance(n int) {
	for i := 0; i < n; i++ {
		if tk.pos >= len(tk.src) {
			return
		}
		if tk.src[tk.pos] == '\n' {
			tk.line++
			tk.col = 1
		} else {
			tk.col++
		}
		tk.pos++
	}
}

func (tk *tokenizer) readIdent(line, col int) token {
	start := tk.pos
	for tk.pos < len(tk.src) {
		r, size := utf8.DecodeRuneInString(tk.src[tk.pos:])
		if !isIdentContinue(r) {
			break
		}
		tk.advance(size)
	}
	return token{kind: tkIdent, text: tk.src[start:tk.pos], line: line, col: col}
}

// readNumber reads a decimal, hex (0x..), or octal (leading 0)
// integer, or a decimal float with optional `.` and exponent. The
// sign is handled by the parser at the call site.
func (tk *tokenizer) readNumber(line, col int, _ bool) (token, error) {
	start := tk.pos
	isFloat := false

	// Hex / octal check.
	if tk.src[tk.pos] == '0' && tk.pos+1 < len(tk.src) {
		second := tk.src[tk.pos+1]
		if second == 'x' || second == 'X' {
			tk.advance(2)
			hexStart := tk.pos
			for tk.pos < len(tk.src) && isHexDigit(tk.src[tk.pos]) {
				tk.advance(1)
			}
			if tk.pos == hexStart {
				return token{}, fmt.Errorf("protobuf: malformed hex literal at line %d col %d", line, col)
			}
			return token{kind: tkInt, text: tk.src[start:tk.pos], line: line, col: col}, nil
		}
	}

	for tk.pos < len(tk.src) && isDigit(rune(tk.src[tk.pos])) {
		tk.advance(1)
	}
	if tk.pos < len(tk.src) && tk.src[tk.pos] == '.' {
		isFloat = true
		tk.advance(1)
		for tk.pos < len(tk.src) && isDigit(rune(tk.src[tk.pos])) {
			tk.advance(1)
		}
	}
	if tk.pos < len(tk.src) && (tk.src[tk.pos] == 'e' || tk.src[tk.pos] == 'E') {
		isFloat = true
		tk.advance(1)
		if tk.pos < len(tk.src) && (tk.src[tk.pos] == '+' || tk.src[tk.pos] == '-') {
			tk.advance(1)
		}
		expStart := tk.pos
		for tk.pos < len(tk.src) && isDigit(rune(tk.src[tk.pos])) {
			tk.advance(1)
		}
		if tk.pos == expStart {
			return token{}, fmt.Errorf("protobuf: malformed exponent at line %d col %d", line, col)
		}
	}

	kind := tkInt
	if isFloat {
		kind = tkFloat
	}
	return token{kind: kind, text: tk.src[start:tk.pos], line: line, col: col}, nil
}

// readString reads a quoted literal and returns the unquoted body.
// Escape sequences are processed enough to get common cases right
// (\n, \t, \\, \", \', \0, \xHH); the registry does not need full
// bytes-level fidelity, only structural correctness.
func (tk *tokenizer) readString(line, col int, quote rune) (token, error) {
	tk.advance(utf8.RuneLen(quote))
	var b strings.Builder
	for tk.pos < len(tk.src) {
		r, size := utf8.DecodeRuneInString(tk.src[tk.pos:])
		if r == quote {
			tk.advance(size)
			return token{kind: tkString, text: b.String(), line: line, col: col}, nil
		}
		if r == '\n' {
			return token{}, fmt.Errorf("protobuf: unterminated string literal at line %d col %d", line, col)
		}
		if r == '\\' {
			tk.advance(size)
			if tk.pos >= len(tk.src) {
				return token{}, fmt.Errorf("protobuf: dangling escape at end of input")
			}
			esc, escSize := utf8.DecodeRuneInString(tk.src[tk.pos:])
			switch esc {
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			case 'r':
				b.WriteByte('\r')
			case '\\':
				b.WriteByte('\\')
			case '"':
				b.WriteByte('"')
			case '\'':
				b.WriteByte('\'')
			case '0':
				b.WriteByte(0)
			case 'x', 'X':
				tk.advance(escSize)
				if tk.pos+1 >= len(tk.src) || !isHexDigit(tk.src[tk.pos]) || !isHexDigit(tk.src[tk.pos+1]) {
					return token{}, fmt.Errorf("protobuf: malformed \\x escape at line %d col %d", tk.line, tk.col)
				}
				b.WriteByte(hexValue(tk.src[tk.pos])<<4 | hexValue(tk.src[tk.pos+1]))
				tk.advance(2)
				continue
			default:
				b.WriteRune(esc)
			}
			tk.advance(escSize)
			continue
		}
		b.WriteRune(r)
		tk.advance(size)
	}
	return token{}, fmt.Errorf("protobuf: unterminated string literal at line %d col %d", line, col)
}

func isIdentStart(r rune) bool {
	return r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')
}

func isIdentContinue(r rune) bool {
	return isIdentStart(r) || (r >= '0' && r <= '9')
}

func isDigit(r rune) bool {
	return r >= '0' && r <= '9'
}

func isHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func hexValue(b byte) byte {
	switch {
	case b >= '0' && b <= '9':
		return b - '0'
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10
	}
	return 0
}

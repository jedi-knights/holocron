package protobuf

import (
	"errors"
	"fmt"
	"strconv"
)

// maxNestingDepth caps nested message / oneof recursion. Defense in
// depth against pathological inputs — real-world protos nest 3–4
// deep at most.
const maxNestingDepth = 32

// Parse reads a .proto source and returns its AST, or a descriptive
// error naming the first syntactic violation (with line + column).
//
// The parser accepts proto2 and proto3; it does not enforce the
// semantic differences (e.g., proto3 forbidding `required`). The
// registry is only using this for structural validation, so being
// lenient about proto-version-specific rules keeps the parser
// usable across heterogeneous schema stores.
func Parse(text string) (*Proto, error) {
	if text == "" {
		return nil, errors.New("protobuf: empty schema")
	}
	tokens, err := tokenize(text)
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: tokens}
	return p.parseFile()
}

type parser struct {
	tokens []token
	pos    int
	depth  int
}

func (p *parser) peek() token {
	return p.tokens[p.pos]
}

func (p *parser) consume() token {
	t := p.tokens[p.pos]
	if t.kind != tkEOF {
		p.pos++
	}
	return t
}

func (p *parser) expect(kind tokenKind, label string) (token, error) {
	t := p.peek()
	if t.kind != kind {
		return token{}, p.errorf(t, "expected %s, got %s", label, t)
	}
	return p.consume(), nil
}

// expectIdent consumes an ident with any text and returns the token.
func (p *parser) expectIdent(label string) (token, error) {
	return p.expect(tkIdent, label)
}

// expectKeyword consumes an ident whose text matches keyword.
func (p *parser) expectKeyword(keyword string) error {
	t := p.peek()
	if t.kind != tkIdent || t.text != keyword {
		return p.errorf(t, "expected %q, got %s", keyword, t)
	}
	p.consume()
	return nil
}

func (p *parser) errorf(t token, format string, args ...any) error {
	return fmt.Errorf("protobuf: line %d col %d: %s", t.line, t.col, fmt.Sprintf(format, args...))
}

func (p *parser) enter(t token) error {
	p.depth++
	if p.depth > maxNestingDepth {
		return p.errorf(t, "nesting depth exceeds %d", maxNestingDepth)
	}
	return nil
}

func (p *parser) leave() {
	p.depth--
}

// parseFile is the entry point: parses the full .proto body until
// EOF.
func (p *parser) parseFile() (*Proto, error) {
	proto := &Proto{Syntax: "proto2"} // default when `syntax` is absent
	syntaxSeen := false
	for {
		t := p.peek()
		if t.kind == tkEOF {
			return proto, nil
		}
		if t.kind == tkSemicolon {
			// Empty statement — proto2 allows them.
			p.consume()
			continue
		}
		if t.kind != tkIdent {
			return nil, p.errorf(t, "unexpected %s at top level", t)
		}
		switch t.text {
		case "syntax":
			if syntaxSeen {
				return nil, p.errorf(t, "duplicate syntax statement")
			}
			if err := p.parseSyntax(proto); err != nil {
				return nil, err
			}
			syntaxSeen = true
		case "package":
			if err := p.parsePackage(proto); err != nil {
				return nil, err
			}
		case "import":
			if err := p.parseImport(proto); err != nil {
				return nil, err
			}
		case "option":
			opt, err := p.parseOption()
			if err != nil {
				return nil, err
			}
			proto.Options = append(proto.Options, opt)
		case "message":
			p.consume()
			msg, err := p.parseMessage()
			if err != nil {
				return nil, err
			}
			proto.Messages = append(proto.Messages, msg)
		case "enum":
			p.consume()
			enum, err := p.parseEnum()
			if err != nil {
				return nil, err
			}
			proto.Enums = append(proto.Enums, enum)
		case "service":
			p.consume()
			svc, err := p.parseService()
			if err != nil {
				return nil, err
			}
			proto.Services = append(proto.Services, svc)
		case "extend", "extensions", "group":
			return nil, p.errorf(t, "%q is not supported by this parser", t.text)
		default:
			return nil, p.errorf(t, "unexpected keyword %q at top level", t.text)
		}
	}
}

func (p *parser) parseSyntax(proto *Proto) error {
	p.consume() // "syntax"
	if _, err := p.expect(tkEquals, "`=`"); err != nil {
		return err
	}
	val, err := p.expect(tkString, "syntax string")
	if err != nil {
		return err
	}
	if val.text != "proto2" && val.text != "proto3" {
		return p.errorf(val, "syntax must be \"proto2\" or \"proto3\", got %q", val.text)
	}
	proto.Syntax = val.text
	if _, err := p.expect(tkSemicolon, "`;`"); err != nil {
		return err
	}
	return nil
}

func (p *parser) parsePackage(proto *Proto) error {
	p.consume() // "package"
	name, err := p.parseDottedIdent()
	if err != nil {
		return err
	}
	if proto.Package != "" {
		return p.errorf(p.tokens[p.pos-1], "duplicate package statement")
	}
	proto.Package = name
	if _, err := p.expect(tkSemicolon, "`;`"); err != nil {
		return err
	}
	return nil
}

func (p *parser) parseImport(proto *Proto) error {
	p.consume() // "import"
	imp := Import{}
	// Optional modifier.
	if t := p.peek(); t.kind == tkIdent {
		switch t.text {
		case "public":
			imp.Public = true
			p.consume()
		case "weak":
			imp.Weak = true
			p.consume()
		}
	}
	path, err := p.expect(tkString, "import path")
	if err != nil {
		return err
	}
	imp.Path = path.text
	if _, err := p.expect(tkSemicolon, "`;`"); err != nil {
		return err
	}
	proto.Imports = append(proto.Imports, imp)
	return nil
}

// parseOption reads `option <name> = <value>;`. <name> is either a
// bare ident, a dotted path, or a parenthesized custom option like
// `(my.extension)` possibly followed by `.sub_field`. <value> is a
// literal (string / number / ident / signed number).
func (p *parser) parseOption() (Option, error) {
	p.consume() // "option"
	name, err := p.parseOptionName()
	if err != nil {
		return Option{}, err
	}
	if _, err := p.expect(tkEquals, "`=`"); err != nil {
		return Option{}, err
	}
	value, err := p.parseOptionValue()
	if err != nil {
		return Option{}, err
	}
	if _, err := p.expect(tkSemicolon, "`;`"); err != nil {
		return Option{}, err
	}
	return Option{Name: name, Value: value}, nil
}

func (p *parser) parseOptionName() (string, error) {
	var buf string
	first := p.peek()
	switch first.kind {
	case tkLParen:
		p.consume()
		inner, err := p.parseDottedIdent()
		if err != nil {
			return "", err
		}
		if _, err := p.expect(tkRParen, "`)`"); err != nil {
			return "", err
		}
		buf = "(" + inner + ")"
	case tkIdent:
		got, err := p.parseDottedIdent()
		if err != nil {
			return "", err
		}
		buf = got
	default:
		return "", p.errorf(first, "expected option name, got %s", first)
	}
	// Optional `.sub` suffix(es) after a parenthesized head.
	for p.peek().kind == tkDot {
		p.consume()
		next, err := p.expectIdent("option name continuation")
		if err != nil {
			return "", err
		}
		buf += "." + next.text
	}
	return buf, nil
}

// parseOptionValue reads one literal and returns its source form.
// Scalars only (no sub-message blocks).
func (p *parser) parseOptionValue() (string, error) {
	t := p.peek()
	switch t.kind {
	case tkString:
		p.consume()
		return strconv.Quote(t.text), nil
	case tkInt, tkFloat:
		p.consume()
		return t.text, nil
	case tkMinus, tkPlus:
		sign := p.consume().text
		num := p.peek()
		if num.kind != tkInt && num.kind != tkFloat {
			return "", p.errorf(num, "expected number after %q", sign)
		}
		p.consume()
		return sign + num.text, nil
	case tkIdent:
		p.consume()
		return t.text, nil
	case tkLBrace:
		return "", p.errorf(t, "message-literal option values are not supported by this parser")
	}
	return "", p.errorf(t, "expected option value, got %s", t)
}

// parseDottedIdent consumes IDENT ( "." IDENT )* and returns the
// joined text. Used for package names, type refs, and option names.
func (p *parser) parseDottedIdent() (string, error) {
	first, err := p.expectIdent("identifier")
	if err != nil {
		return "", err
	}
	name := first.text
	for p.peek().kind == tkDot {
		p.consume()
		next, err := p.expectIdent("identifier continuation")
		if err != nil {
			return "", err
		}
		name += "." + next.text
	}
	return name, nil
}

// parseTypeRef is like parseDottedIdent but accepts a leading `.`
// (fully-qualified ref: `.pkg.Type`).
func (p *parser) parseTypeRef() (string, error) {
	prefix := ""
	if p.peek().kind == tkDot {
		p.consume()
		prefix = "."
	}
	name, err := p.parseDottedIdent()
	if err != nil {
		return "", err
	}
	return prefix + name, nil
}

func (p *parser) parseMessage() (*Message, error) {
	nameTok, err := p.expectIdent("message name")
	if err != nil {
		return nil, err
	}
	if err := p.enter(nameTok); err != nil {
		return nil, err
	}
	defer p.leave()

	msg := &Message{Name: nameTok.text}
	if _, err := p.expect(tkLBrace, "`{`"); err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		if t.kind == tkRBrace {
			p.consume()
			return msg, nil
		}
		if t.kind == tkEOF {
			return nil, p.errorf(t, "unexpected EOF inside message %q", msg.Name)
		}
		if t.kind == tkSemicolon {
			p.consume()
			continue
		}
		if t.kind == tkDot {
			f, err := p.parseField(LabelSingular)
			if err != nil {
				return nil, err
			}
			msg.Fields = append(msg.Fields, f)
			continue
		}
		if t.kind != tkIdent {
			return nil, p.errorf(t, "unexpected %s inside message body", t)
		}
		switch t.text {
		case "message":
			p.consume()
			nested, err := p.parseMessage()
			if err != nil {
				return nil, err
			}
			msg.Nested = append(msg.Nested, nested)
		case "enum":
			p.consume()
			enum, err := p.parseEnum()
			if err != nil {
				return nil, err
			}
			msg.Enums = append(msg.Enums, enum)
		case "option":
			opt, err := p.parseOption()
			if err != nil {
				return nil, err
			}
			msg.Options = append(msg.Options, opt)
		case "oneof":
			p.consume()
			oneof, err := p.parseOneof()
			if err != nil {
				return nil, err
			}
			msg.Oneofs = append(msg.Oneofs, oneof)
		case "reserved":
			p.consume()
			res, err := p.parseReserved()
			if err != nil {
				return nil, err
			}
			msg.Reserved = append(msg.Reserved, res)
		case "repeated":
			p.consume()
			f, err := p.parseField(LabelRepeated)
			if err != nil {
				return nil, err
			}
			msg.Fields = append(msg.Fields, f)
		case "optional":
			p.consume()
			f, err := p.parseField(LabelOptional)
			if err != nil {
				return nil, err
			}
			msg.Fields = append(msg.Fields, f)
		case "required":
			p.consume()
			f, err := p.parseField(LabelRequired)
			if err != nil {
				return nil, err
			}
			msg.Fields = append(msg.Fields, f)
		case "map":
			p.consume()
			f, err := p.parseMapField()
			if err != nil {
				return nil, err
			}
			msg.Fields = append(msg.Fields, f)
		case "extensions", "extend", "group":
			return nil, p.errorf(t, "%q is not supported by this parser", t.text)
		default:
			// Field with no label (proto3 singular).
			f, err := p.parseField(LabelSingular)
			if err != nil {
				return nil, err
			}
			msg.Fields = append(msg.Fields, f)
		}
	}
}

// parseField reads one field after the optional label has been
// consumed: TYPE_REF IDENT "=" NUMBER [field-options] ";".
func (p *parser) parseField(label FieldLabel) (Field, error) {
	typ, err := p.parseTypeRef()
	if err != nil {
		return Field{}, err
	}
	name, err := p.expectIdent("field name")
	if err != nil {
		return Field{}, err
	}
	if _, err := p.expect(tkEquals, "`=`"); err != nil {
		return Field{}, err
	}
	num, err := p.parseFieldNumber()
	if err != nil {
		return Field{}, err
	}
	f := Field{Label: label, Type: typ, Name: name.text, Number: num}
	if p.peek().kind == tkLBracket {
		opts, err := p.parseFieldOptions()
		if err != nil {
			return Field{}, err
		}
		f.Options = opts
	}
	if _, err := p.expect(tkSemicolon, "`;`"); err != nil {
		return Field{}, err
	}
	return f, nil
}

// parseMapField reads `map < K , V > NAME = NUMBER [opts] ;`
// after the `map` keyword has been consumed.
func (p *parser) parseMapField() (Field, error) {
	if _, err := p.expect(tkLAngle, "`<`"); err != nil {
		return Field{}, err
	}
	key, err := p.parseTypeRef()
	if err != nil {
		return Field{}, err
	}
	if _, err := p.expect(tkComma, "`,`"); err != nil {
		return Field{}, err
	}
	val, err := p.parseTypeRef()
	if err != nil {
		return Field{}, err
	}
	if _, err := p.expect(tkRAngle, "`>`"); err != nil {
		return Field{}, err
	}
	name, err := p.expectIdent("map field name")
	if err != nil {
		return Field{}, err
	}
	if _, err := p.expect(tkEquals, "`=`"); err != nil {
		return Field{}, err
	}
	num, err := p.parseFieldNumber()
	if err != nil {
		return Field{}, err
	}
	f := Field{Label: LabelSingular, Name: name.text, Number: num, MapKey: key, MapValue: val}
	if p.peek().kind == tkLBracket {
		opts, err := p.parseFieldOptions()
		if err != nil {
			return Field{}, err
		}
		f.Options = opts
	}
	if _, err := p.expect(tkSemicolon, "`;`"); err != nil {
		return Field{}, err
	}
	return f, nil
}

// parseFieldOptions reads `[name=value (, name=value)*]` after the
// opening `[` has NOT been consumed.
func (p *parser) parseFieldOptions() ([]Option, error) {
	if _, err := p.expect(tkLBracket, "`[`"); err != nil {
		return nil, err
	}
	var opts []Option
	for {
		name, err := p.parseOptionName()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(tkEquals, "`=`"); err != nil {
			return nil, err
		}
		val, err := p.parseOptionValue()
		if err != nil {
			return nil, err
		}
		opts = append(opts, Option{Name: name, Value: val})
		if p.peek().kind == tkComma {
			p.consume()
			continue
		}
		break
	}
	if _, err := p.expect(tkRBracket, "`]`"); err != nil {
		return nil, err
	}
	return opts, nil
}

func (p *parser) parseFieldNumber() (int, error) {
	t := p.peek()
	sign := 1
	if t.kind == tkMinus {
		return 0, p.errorf(t, "field number must be positive")
	}
	if t.kind == tkPlus {
		p.consume()
		t = p.peek()
	}
	if t.kind != tkInt {
		return 0, p.errorf(t, "expected field number, got %s", t)
	}
	p.consume()
	n, err := parseIntLiteral(t.text)
	if err != nil {
		return 0, p.errorf(t, "invalid field number %q: %v", t.text, err)
	}
	return sign * n, nil
}

// parseOneof reads the body of `oneof NAME { field-list }`.
func (p *parser) parseOneof() (*Oneof, error) {
	nameTok, err := p.expectIdent("oneof name")
	if err != nil {
		return nil, err
	}
	if err := p.enter(nameTok); err != nil {
		return nil, err
	}
	defer p.leave()

	o := &Oneof{Name: nameTok.text}
	if _, err := p.expect(tkLBrace, "`{`"); err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		if t.kind == tkRBrace {
			p.consume()
			return o, nil
		}
		if t.kind == tkEOF {
			return nil, p.errorf(t, "unexpected EOF inside oneof %q", o.Name)
		}
		if t.kind == tkSemicolon {
			p.consume()
			continue
		}
		if t.kind == tkIdent && t.text == "option" {
			opt, err := p.parseOption()
			if err != nil {
				return nil, err
			}
			o.Options = append(o.Options, opt)
			continue
		}
		// Labels are not permitted inside oneof.
		if t.kind == tkIdent {
			switch t.text {
			case "repeated", "optional", "required", "map":
				return nil, p.errorf(t, "%q is not valid inside oneof", t.text)
			}
		}
		f, err := p.parseField(LabelSingular)
		if err != nil {
			return nil, err
		}
		o.Fields = append(o.Fields, f)
	}
}

// parseReserved reads the body of `reserved ... ;` after the keyword
// has been consumed.
func (p *parser) parseReserved() (Reserved, error) {
	res := Reserved{}
	t := p.peek()
	switch t.kind {
	case tkString:
		for {
			name, err := p.expect(tkString, "reserved name")
			if err != nil {
				return Reserved{}, err
			}
			res.Names = append(res.Names, name.text)
			if p.peek().kind == tkComma {
				p.consume()
				continue
			}
			break
		}
	case tkInt:
		for {
			r, err := p.parseReservedRange()
			if err != nil {
				return Reserved{}, err
			}
			res.Numbers = append(res.Numbers, r)
			if p.peek().kind == tkComma {
				p.consume()
				continue
			}
			break
		}
	default:
		return Reserved{}, p.errorf(t, "expected reserved name or number, got %s", t)
	}
	if _, err := p.expect(tkSemicolon, "`;`"); err != nil {
		return Reserved{}, err
	}
	return res, nil
}

func (p *parser) parseReservedRange() (ReservedRange, error) {
	start, err := p.expect(tkInt, "reserved number")
	if err != nil {
		return ReservedRange{}, err
	}
	s, err := parseIntLiteral(start.text)
	if err != nil {
		return ReservedRange{}, p.errorf(start, "invalid number %q: %v", start.text, err)
	}
	r := ReservedRange{Start: s, End: s}
	if next := p.peek(); next.kind == tkIdent && next.text == "to" {
		p.consume()
		upper := p.peek()
		if upper.kind == tkIdent && upper.text == "max" {
			p.consume()
			r.Max = true
			r.End = s // End unused when Max
			return r, nil
		}
		endTok, err := p.expect(tkInt, "range end")
		if err != nil {
			return ReservedRange{}, err
		}
		e, err := parseIntLiteral(endTok.text)
		if err != nil {
			return ReservedRange{}, p.errorf(endTok, "invalid number %q: %v", endTok.text, err)
		}
		if e < s {
			return ReservedRange{}, p.errorf(endTok, "range end %d is less than start %d", e, s)
		}
		r.End = e
	}
	return r, nil
}

func (p *parser) parseEnum() (*Enum, error) {
	nameTok, err := p.expectIdent("enum name")
	if err != nil {
		return nil, err
	}
	if err := p.enter(nameTok); err != nil {
		return nil, err
	}
	defer p.leave()

	e := &Enum{Name: nameTok.text}
	if _, err := p.expect(tkLBrace, "`{`"); err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		if t.kind == tkRBrace {
			p.consume()
			return e, nil
		}
		if t.kind == tkEOF {
			return nil, p.errorf(t, "unexpected EOF inside enum %q", e.Name)
		}
		if t.kind == tkSemicolon {
			p.consume()
			continue
		}
		if t.kind != tkIdent {
			return nil, p.errorf(t, "unexpected %s inside enum body", t)
		}
		switch t.text {
		case "option":
			opt, err := p.parseOption()
			if err != nil {
				return nil, err
			}
			e.Options = append(e.Options, opt)
		case "reserved":
			p.consume()
			res, err := p.parseReserved()
			if err != nil {
				return nil, err
			}
			e.Reserved = append(e.Reserved, res)
		default:
			ev, err := p.parseEnumValue()
			if err != nil {
				return nil, err
			}
			e.Values = append(e.Values, ev)
		}
	}
}

// parseEnumValue reads `NAME = NUMBER [opts] ;` where NUMBER may be
// negative (enum tags are signed int32).
func (p *parser) parseEnumValue() (EnumValue, error) {
	name, err := p.expectIdent("enum value name")
	if err != nil {
		return EnumValue{}, err
	}
	if _, err := p.expect(tkEquals, "`=`"); err != nil {
		return EnumValue{}, err
	}
	num, err := p.parseSignedInt()
	if err != nil {
		return EnumValue{}, err
	}
	ev := EnumValue{Name: name.text, Number: num}
	if p.peek().kind == tkLBracket {
		opts, err := p.parseFieldOptions()
		if err != nil {
			return EnumValue{}, err
		}
		ev.Options = opts
	}
	if _, err := p.expect(tkSemicolon, "`;`"); err != nil {
		return EnumValue{}, err
	}
	return ev, nil
}

func (p *parser) parseSignedInt() (int, error) {
	sign := 1
	t := p.peek()
	switch t.kind {
	case tkMinus:
		sign = -1
		p.consume()
	case tkPlus:
		p.consume()
	}
	t = p.peek()
	if t.kind != tkInt {
		return 0, p.errorf(t, "expected integer, got %s", t)
	}
	p.consume()
	n, err := parseIntLiteral(t.text)
	if err != nil {
		return 0, p.errorf(t, "invalid integer %q: %v", t.text, err)
	}
	return sign * n, nil
}

// parseService reads `service NAME { rpc ... | option ... ; }`.
func (p *parser) parseService() (*Service, error) {
	nameTok, err := p.expectIdent("service name")
	if err != nil {
		return nil, err
	}
	s := &Service{Name: nameTok.text}
	if _, err := p.expect(tkLBrace, "`{`"); err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		if t.kind == tkRBrace {
			p.consume()
			return s, nil
		}
		if t.kind == tkEOF {
			return nil, p.errorf(t, "unexpected EOF inside service %q", s.Name)
		}
		if t.kind == tkSemicolon {
			p.consume()
			continue
		}
		if t.kind != tkIdent {
			return nil, p.errorf(t, "unexpected %s inside service body", t)
		}
		switch t.text {
		case "rpc":
			p.consume()
			rpc, err := p.parseRPC()
			if err != nil {
				return nil, err
			}
			s.RPCs = append(s.RPCs, rpc)
		case "option":
			opt, err := p.parseOption()
			if err != nil {
				return nil, err
			}
			s.Options = append(s.Options, opt)
		default:
			return nil, p.errorf(t, "unexpected keyword %q inside service", t.text)
		}
	}
}

// parseRPC reads `NAME ( [stream] TYPE ) returns ( [stream] TYPE )
// ( ; | { opts } )`.
func (p *parser) parseRPC() (RPC, error) {
	name, err := p.expectIdent("rpc name")
	if err != nil {
		return RPC{}, err
	}
	rpc := RPC{Name: name.text}

	input, streamIn, err := p.parseRPCArgList()
	if err != nil {
		return RPC{}, err
	}
	rpc.InputType = input
	rpc.StreamInput = streamIn

	if err := p.expectKeyword("returns"); err != nil {
		return RPC{}, err
	}
	output, streamOut, err := p.parseRPCArgList()
	if err != nil {
		return RPC{}, err
	}
	rpc.OutputType = output
	rpc.StreamOutput = streamOut

	t := p.peek()
	switch t.kind {
	case tkSemicolon:
		p.consume()
		return rpc, nil
	case tkLBrace:
		p.consume()
		for {
			inner := p.peek()
			if inner.kind == tkRBrace {
				p.consume()
				return rpc, nil
			}
			if inner.kind == tkEOF {
				return RPC{}, p.errorf(inner, "unexpected EOF inside rpc body")
			}
			if inner.kind == tkSemicolon {
				p.consume()
				continue
			}
			if inner.kind == tkIdent && inner.text == "option" {
				opt, err := p.parseOption()
				if err != nil {
					return RPC{}, err
				}
				rpc.Options = append(rpc.Options, opt)
				continue
			}
			return RPC{}, p.errorf(inner, "unexpected %s inside rpc body", inner)
		}
	}
	return RPC{}, p.errorf(t, "expected `;` or `{`, got %s", t)
}

// parseRPCArgList reads `( [stream] TYPE_REF )` and returns the type
// and whether the stream modifier was present.
func (p *parser) parseRPCArgList() (string, bool, error) {
	if _, err := p.expect(tkLParen, "`(`"); err != nil {
		return "", false, err
	}
	stream := false
	if t := p.peek(); t.kind == tkIdent && t.text == "stream" {
		stream = true
		p.consume()
	}
	typ, err := p.parseTypeRef()
	if err != nil {
		return "", false, err
	}
	if _, err := p.expect(tkRParen, "`)`"); err != nil {
		return "", false, err
	}
	return typ, stream, nil
}

// parseIntLiteral parses decimal, hex (0x...), or octal (leading 0)
// into an int. Protobuf field numbers fit in int32 so int suffices.
func parseIntLiteral(text string) (int, error) {
	if len(text) > 2 && text[0] == '0' && (text[1] == 'x' || text[1] == 'X') {
		n, err := strconv.ParseInt(text[2:], 16, 64)
		if err != nil {
			return 0, err
		}
		return int(n), nil
	}
	if len(text) > 1 && text[0] == '0' {
		// Try octal first, fall back to decimal if it fails (handles
		// leading-zero decimals like `0` or `07` which are valid
		// octal anyway).
		if n, err := strconv.ParseInt(text, 8, 64); err == nil {
			return int(n), nil
		}
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, err
	}
	return int(n), nil
}

package jsonio

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/AlexAslan/streamio/record"
)

// Errors a JSON document can fail to decode with. They are deliberately specific about what this
// decoder accepts, because the honest answer is "an object, arbitrarily nested" rather than "maybe
// malformed".
var (
	// ErrNotObject reports a line whose top-level value isn't a JSON object.
	ErrNotObject = errors.New("jsonio: document is not a JSON object")

	// ErrUnexpectedToken reports a token that cannot appear where it did, which means the document
	// isn't well-formed for this decoder's object contract.
	ErrUnexpectedToken = errors.New("jsonio: unexpected token")
)

// ObjectDecoder decodes one flat JSON object document at a time into canonical records, reusable
// across many lines without per-line allocation.
type ObjectDecoder struct {
	dec *jsontext.Decoder

	// names interns field names, so a name seen before costs a map lookup instead of a string
	// allocation. It is capped at maxInternedNames so a stream of distinct keys can't grow it
	// without bound.
	names map[string]string

	// arena, when set, backs decoded string values instead of one allocation each. Its owner
	// resets it once the batch those values belong to is finished.
	arena *record.Arena

	// nest, when set, backs nested objects and arrays the way arena backs strings, instead of
	// allocating each one. It shares arena's owner and lifetime.
	nest *nestScratch

	// path is the chain of field names from the document root down to the value being decoded. It
	// is only joined into a string when an error needs to name the value.
	path []string

	// scratch holds an unescaped string before it is copied into arena.
	scratch []byte

	src bytes.Reader
}

// maxInternedNames bounds ObjectDecoder's name table.
const maxInternedNames = 4096

// NewObjectDecoder returns a reusable flat-object JSON decoder.
func NewObjectDecoder() *ObjectDecoder {
	d := &ObjectDecoder{names: make(map[string]string)}
	d.dec = jsontext.NewDecoder(&d.src)
	return d
}

// Decode refills rec from one JSON object document, preserving the document's field order. A
// nested object or array decodes recursively into record.KindMap/record.KindList rather than being
// rejected, to whatever depth the document actually has.
func (d *ObjectDecoder) Decode(rec record.Record, doc []byte) (record.Record, error) {
	rec = rec.Reset()
	d.path = d.path[:0]
	if d.nest != nil {
		d.nest.fieldStack = d.nest.fieldStack[:0]
		d.nest.valueStack = d.nest.valueStack[:0]
	}
	d.src.Reset(doc)
	d.dec.Reset(&d.src)

	open, err := d.dec.ReadToken()
	if err != nil {
		return rec, fmt.Errorf("%w: %w", ErrNotObject, err)
	}
	if open.Kind() != jsontext.KindBeginObject {
		return rec, fmt.Errorf("%w: starts with %v", ErrNotObject, open.Kind())
	}

	rec, err = d.decodeObjectBody(rec)
	if err != nil {
		return rec, err
	}

	if _, trailingErr := d.dec.ReadToken(); !errors.Is(trailingErr, io.EOF) {
		return rec, fmt.Errorf("%w: trailing data after closing brace", ErrUnexpectedToken)
	}
	return rec, nil
}

// decodeObjectBody reads name/value pairs until the object's closing brace, appending each as a
// field of rec.
func (d *ObjectDecoder) decodeObjectBody(rec record.Record) (record.Record, error) {
	for {
		if d.dec.PeekKind() != '"' {
			name, nameErr := d.dec.ReadToken()
			if nameErr != nil {
				return rec, nameErr
			}
			if name.Kind() == jsontext.KindEndObject {
				return rec, nil
			}
			return rec, fmt.Errorf("%w: object name is %v", ErrUnexpectedToken, name.Kind())
		}

		field, nameErr := d.readName()
		if nameErr != nil {
			return rec, nameErr
		}
		d.path = append(d.path, field)
		v, err := d.decodeValue()
		if err != nil {
			return rec, err
		}
		d.path = d.path[:len(d.path)-1]
		rec = rec.Append(field, v)
	}
}

// decodeScratchObject is decodeObjectBody for a nested object when d.nest is set: it collects the
// fields on a work stack, then copies them into the batch's slab, so a steady stream of batches
// allocates nothing for them.
func (d *ObjectDecoder) decodeScratchObject() (record.Value, error) {
	n := d.nest
	start := len(n.fieldStack)
	for {
		field, done, err := d.nextFieldName()
		if err != nil {
			return record.Value{}, err
		}
		if done {
			break
		}

		v, err := d.decodeFieldValue(field)
		if err != nil {
			return record.Value{}, err
		}
		n.fieldStack = append(n.fieldStack, record.Field{Name: field, Value: v})
	}

	if len(n.fieldStack) == start {
		return record.Map(nil), nil
	}
	fields := n.fields.copyOf(n.fieldStack[start:])
	n.fieldStack = n.fieldStack[:start]
	return record.Map(fields), nil
}

// nextFieldName reads the next object name, reporting done at the closing brace.
func (d *ObjectDecoder) nextFieldName() (string, bool, error) {
	if d.dec.PeekKind() == '"' {
		name, err := d.readName()
		return name, false, err
	}

	tok, err := d.dec.ReadToken()
	if err != nil {
		return "", false, err
	}
	if tok.Kind() == jsontext.KindEndObject {
		return "", true, nil
	}
	return "", false, fmt.Errorf("%w: object name is %v", ErrUnexpectedToken, tok.Kind())
}

// decodeFieldValue reads the value of the field called name, keeping d.path pointing at it while
// it does.
func (d *ObjectDecoder) decodeFieldValue(name string) (record.Value, error) {
	d.path = append(d.path, name)
	v, err := d.decodeValue()
	if err != nil {
		return v, err
	}
	d.path = d.path[:len(d.path)-1]
	return v, nil
}

// decodeListBody reads elements until the array's closing bracket, returning them in order.
func (d *ObjectDecoder) decodeListBody() ([]record.Value, error) {
	var elements []record.Value
	for {
		if d.dec.PeekKind() == ']' {
			_, closeErr := d.dec.ReadToken()
			return elements, closeErr
		}

		v, err := d.decodeValue()
		if err != nil {
			return nil, err
		}
		elements = append(elements, v)
	}
}

// decodeScratchList is decodeListBody for a nested array when d.nest is set; see
// decodeScratchObject.
func (d *ObjectDecoder) decodeScratchList() (record.Value, error) {
	n := d.nest
	start := len(n.valueStack)
	for {
		if d.dec.PeekKind() == ']' {
			if _, err := d.dec.ReadToken(); err != nil {
				return record.Value{}, err
			}
			break
		}

		v, err := d.decodeValue()
		if err != nil {
			return record.Value{}, err
		}
		n.valueStack = append(n.valueStack, v)
	}

	if len(n.valueStack) == start {
		return record.List(nil), nil
	}
	elements := n.values.copyOf(n.valueStack[start:])
	n.valueStack = n.valueStack[:start]
	return record.List(elements), nil
}

// decodeValue reads one complete JSON value — scalar, nested object, or nested array — at the
// decoder's current position; d.path names its location for error messages.
func (d *ObjectDecoder) decodeValue() (record.Value, error) {
	if d.dec.PeekKind() == '"' {
		str, err := d.readString()
		if err != nil {
			return record.Value{}, fmt.Errorf("field %q: %w", d.fieldPath(), err)
		}
		return record.Bytes(str), nil
	}

	tok, err := d.dec.ReadToken()
	if err != nil {
		return record.Value{}, fmt.Errorf("field %q: %w", d.fieldPath(), err)
	}

	switch tok.Kind() {
	case jsontext.KindNull:
		return record.Null(), nil
	case jsontext.KindTrue, jsontext.KindFalse:
		return record.Bool(tok.Bool()), nil
	case jsontext.KindNumber:
		return d.numberFromToken(tok)
	case jsontext.KindBeginObject:
		if d.nest != nil {
			return d.decodeScratchObject()
		}
		nested, nestedErr := d.decodeObjectBody(nil)
		if nestedErr != nil {
			return record.Value{}, nestedErr
		}
		return record.Map(nested), nil
	case jsontext.KindBeginArray:
		if d.nest != nil {
			return d.decodeScratchList()
		}
		elements, listErr := d.decodeListBody()
		if listErr != nil {
			return record.Value{}, listErr
		}
		return record.List(elements), nil
	case jsontext.KindString, jsontext.KindInvalid, jsontext.KindEndObject, jsontext.KindEndArray:
		// A string was already handled above by peeking, so reaching it here is unexpected too.
		return record.Value{}, fmt.Errorf("field %q: %w: %v", d.fieldPath(), ErrUnexpectedToken, tok.Kind())
	default:
		return record.Value{}, fmt.Errorf("field %q: %w: %v", d.fieldPath(), ErrUnexpectedToken, tok.Kind())
	}
}

// readName reads the next object name as a string, interning it. The next token must be a string.
func (d *ObjectDecoder) readName() (string, error) {
	raw, err := d.dec.ReadValue()
	if err != nil {
		return "", err
	}

	body := raw[1 : len(raw)-1]
	if bytes.IndexByte(body, '\\') >= 0 {
		// An escaped name is rare; unquote it into a scratch value and intern the result.
		unquoted, unquoteErr := jsontext.AppendUnquote(nil, raw)
		if unquoteErr != nil {
			return "", unquoteErr
		}
		body = unquoted
	}

	if name, ok := d.names[string(body)]; ok {
		return name, nil
	}

	name := string(body)
	if len(d.names) < maxInternedNames {
		d.names[name] = name
	}
	return name, nil
}

// readString reads the next JSON string into a freshly allocated byte slice (or d.arena's memory
// when set), unescaping it only when it contains an escape. The next token must be a string.
func (d *ObjectDecoder) readString() ([]byte, error) {
	raw, err := d.dec.ReadValue()
	if err != nil {
		return nil, err
	}

	body := raw[1 : len(raw)-1]
	if bytes.IndexByte(body, '\\') >= 0 {
		if d.arena == nil {
			return jsontext.AppendUnquote(make([]byte, 0, len(body)), raw)
		}

		var unquoteErr error
		d.scratch, unquoteErr = jsontext.AppendUnquote(d.scratch[:0], raw)
		if unquoteErr != nil {
			return nil, unquoteErr
		}
		return d.arena.Copy(d.scratch), nil
	}
	if len(body) == 0 {
		return []byte{}, nil
	}
	if d.arena != nil {
		return d.arena.Copy(body), nil
	}
	return append([]byte(nil), body...), nil
}

// numberFromToken classifies a JSON number token. It's read as an int64 when it is one, since that
// is what the vast majority of NDJSON fields are and it avoids a lossy float round trip, and as a
// float64 otherwise — a fraction, an exponent, or a magnitude past int64.
func (d *ObjectDecoder) numberFromToken(tok jsontext.Token) (record.Value, error) {
	// A fraction or exponent is a float for certain; asking Int first would allocate an error for it.
	if !strings.ContainsAny(tok.String(), ".eE") {
		if i, err := tok.Int(); err == nil {
			return record.Int64(i, record.SemanticNone), nil
		}
	}
	f, err := tok.Float()
	if err != nil {
		return record.Value{}, fmt.Errorf("field %q: %w: %w", d.fieldPath(), ErrUnexpectedToken, err)
	}
	return record.Float64(f), nil
}

// fieldPath returns the dot-joined path to the value being decoded, for an error message. The
// document's own top level is the empty string.
func (d *ObjectDecoder) fieldPath() string {
	return strings.Join(d.path, ".")
}

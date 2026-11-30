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
	src bytes.Reader

	// names interns field names, so a name seen before costs a map lookup instead of a string
	// allocation. It is capped at maxInternedNames so a stream of distinct keys can't grow it
	// without bound.
	names map[string]string

	// arena, when set, backs decoded string values instead of one allocation each. Its owner
	// resets it once the batch those values belong to is finished.
	arena *record.Arena

	// scratch holds an unescaped string before it is copied into arena.
	scratch []byte

	// path is the chain of field names from the document root down to the value being decoded. It
	// is only joined into a string when an error needs to name the value.
	path []string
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
		nested, nestedErr := d.decodeObjectBody(nil)
		if nestedErr != nil {
			return record.Value{}, nestedErr
		}
		return record.Map(nested), nil
	case jsontext.KindBeginArray:
		elements, listErr := d.decodeListBody()
		if listErr != nil {
			return record.Value{}, listErr
		}
		return record.List(elements), nil
	case jsontext.KindInvalid, jsontext.KindEndObject, jsontext.KindEndArray:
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
	if i, err := tok.Int(); err == nil {
		return record.Int64(i, record.SemanticNone), nil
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

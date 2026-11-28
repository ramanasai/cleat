// Package canon builds the JSON form used for uniqueness and sealed arguments.
// Object keys are sorted at every level. Arrays keep their element order.
// Scalars keep the encoding of the input.
package canon

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// JSON returns the canonical encoding of raw JSON. Empty input is {}.
// Input must be valid UTF-8, and an object must not repeat a key: either
// would let two different inputs share one canonical form.
func JSON(raw []byte) ([]byte, error) {
	raw = trimJSONSpace(raw)
	if len(raw) == 0 {
		return []byte("{}"), nil
	}
	if !json.Valid(raw) {
		return nil, fmt.Errorf("cleat: arguments are not valid JSON")
	}
	if !utf8.Valid(raw) {
		return nil, fmt.Errorf("cleat: arguments are not valid UTF-8")
	}
	return canonValue(raw)
}

// trimJSONSpace removes only the four whitespace bytes JSON allows. Other
// Unicode spaces are not JSON whitespace and must fail validation.
func trimJSONSpace(raw []byte) []byte {
	return bytes.Trim(raw, " \t\n\r")
}

func canonValue(raw []byte) ([]byte, error) {
	raw = trimJSONSpace(raw)
	if len(raw) == 0 {
		return nil, fmt.Errorf("cleat: arguments are not valid JSON")
	}
	switch raw[0] {
	case '{':
		return canonObject(raw)
	case '[':
		return canonArray(raw)
	default:
		return raw, nil
	}
}

func canonObject(raw []byte) ([]byte, error) {
	obj, err := decodeObject(raw)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(obj))
	for key := range obj {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	var b strings.Builder
	b.WriteByte('{')
	for i, key := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		encoded, err := json.Marshal(key)
		if err != nil {
			return nil, err
		}
		value, err := canonValue(obj[key])
		if err != nil {
			return nil, err
		}
		b.Write(encoded)
		b.WriteByte(':')
		b.Write(value)
	}
	b.WriteByte('}')
	return []byte(b.String()), nil
}

func canonArray(raw []byte) ([]byte, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("cleat: arguments: %w", err)
	}
	var b strings.Builder
	b.WriteByte('[')
	for i, item := range items {
		if i > 0 {
			b.WriteByte(',')
		}
		value, err := canonValue(item)
		if err != nil {
			return nil, err
		}
		b.Write(value)
	}
	b.WriteByte(']')
	return []byte(b.String()), nil
}

// decodeObject reads one object's members and rejects a repeated key.
// Keys are compared after JSON unescaping, so "a" and "\u0061" are the same key.
func decodeObject(raw []byte) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if _, err := dec.Token(); err != nil {
		return nil, fmt.Errorf("cleat: arguments: %w", err)
	}
	obj := map[string]json.RawMessage{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("cleat: arguments: %w", err)
		}
		key, ok := tok.(string)
		if !ok {
			return nil, fmt.Errorf("cleat: arguments: object key is not a string")
		}
		if _, dup := obj[key]; dup {
			return nil, fmt.Errorf("cleat: arguments repeat the key %q", key)
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return nil, fmt.Errorf("cleat: arguments: %w", err)
		}
		obj[key] = value
	}
	return obj, nil
}

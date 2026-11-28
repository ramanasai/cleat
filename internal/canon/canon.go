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
)

// JSON returns the canonical encoding of raw JSON.
func JSON(raw []byte) ([]byte, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return []byte("{}"), nil
	}
	if !json.Valid(raw) {
		return nil, fmt.Errorf("cleat: arguments are not valid JSON")
	}
	return canonValue(raw)
}

func canonValue(raw []byte) ([]byte, error) {
	raw = bytes.TrimSpace(raw)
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
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("cleat: arguments: %w", err)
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

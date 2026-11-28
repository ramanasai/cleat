package core

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

// SequenceOpts runs at most one job at a time for a key. Waiting jobs stay
// stored and run in insertion order. A different key runs alongside them.
type SequenceOpts struct {
	ByKind bool
	ByArgs []string
}

func sequenceMaterial(kind string, canonical, key []byte, opts *SequenceOpts) ([]byte, error) {
	if opts == nil {
		return nil, nil
	}
	if len(key) < 16 {
		return nil, errors.New("cleat: sequence requires a uniqueness key of at least 16 bytes")
	}
	if !opts.ByKind && len(opts.ByArgs) == 0 {
		return nil, errors.New("cleat: sequence needs a kind or argument keys")
	}
	mac := hmac.New(sha256.New, key)
	if opts.ByKind {
		mac.Write([]byte("kind\x00"))
		mac.Write([]byte(kind))
		mac.Write([]byte{0})
	}
	for _, path := range opts.ByArgs {
		mac.Write([]byte("arg\x00"))
		mac.Write([]byte(path))
		mac.Write([]byte{0})
		mac.Write([]byte(lookupJSON(canonical, path)))
		mac.Write([]byte{0})
	}
	return mac.Sum(nil), nil
}

func lookupJSON(raw []byte, path string) string {
	var cur any
	if err := json.Unmarshal(raw, &cur); err != nil {
		return ""
	}
	for _, part := range strings.Split(path, ".") {
		obj, ok := cur.(map[string]any)
		if !ok {
			return ""
		}
		next, ok := obj[part]
		if !ok || next == nil {
			return ""
		}
		cur = next
	}
	switch v := cur.(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(v)
	default:
		encoded, err := json.Marshal(v)
		if err != nil {
			return ""
		}
		return string(encoded)
	}
}

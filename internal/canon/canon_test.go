package canon

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
)

func TestJSONSortsEveryObject(t *testing.T) {
	got, err := JSON([]byte(`{"b":1,"a":{"z":1,"m":[2,{"q":1,"p":2}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"a":{"m":[2,{"p":2,"q":1}],"z":1},"b":1}`
	if string(got) != want {
		t.Fatalf("canon = %s", got)
	}
	again, err := JSON([]byte(want))
	if err != nil {
		t.Fatal(err)
	}
	if string(again) != want {
		t.Fatalf("stable = %s", again)
	}
}

func TestJSONKeepsScalars(t *testing.T) {
	got, err := JSON([]byte(` "a&b" `))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != `"a&b"` {
		t.Fatalf("scalar = %s", got)
	}
	empty, err := JSON(nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(empty) != "{}" {
		t.Fatalf("empty = %s", empty)
	}
}

// FuzzJSON checks that canonical output is valid JSON, means the same as the
// input, and is a fixed point.
func FuzzJSON(f *testing.F) {
	for _, seed := range []string{
		`{}`, `[]`, `null`, `1`, `"x"`, `{"b":1,"a":2}`, `{"a":{"d":[1,{"c":2,"b":3}]}}`,
		`{"a":1e400}`, `{"é":1,"é":2}`, `[1,2,[3,[4]]]`, `{"a":"😀"}`, ` {"x" : 1 } `,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		out, err := JSON(raw)
		if err != nil {
			return
		}
		if !json.Valid(out) {
			t.Fatalf("invalid output %q from %q", out, raw)
		}
		again, err := JSON(out)
		if err != nil || !bytes.Equal(again, out) {
			t.Fatalf("not a fixed point: %q -> %q (%v)", out, again, err)
		}
		if len(bytes.TrimSpace(raw)) == 0 {
			return
		}
		var a, b any
		da := json.NewDecoder(bytes.NewReader(raw))
		da.UseNumber()
		db := json.NewDecoder(bytes.NewReader(out))
		db.UseNumber()
		if da.Decode(&a) != nil || db.Decode(&b) != nil {
			t.Fatalf("decode failed for %q / %q", raw, out)
		}
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("meaning changed: %q -> %q", raw, out)
		}
	})
}

func TestJSONRejectsAmbiguousInput(t *testing.T) {
	for _, raw := range []string{
		"\v0", "\f{}", " {}", "{}\u0085",
		`{"a":1,"a":2}`, `{"a":1,"a":2}`, `{"x":{"k":1,"k":1}}`, `[{"k":1,"k":2}]`,
		"{\"a\":\"\xff\"}", "{\"\xfe\":1}",
	} {
		if out, err := JSON([]byte(raw)); err == nil {
			t.Errorf("accepted %q as %q", raw, out)
		}
	}
	for _, raw := range []string{" \t\n\r{} \r\n", `{"a":1,"b":{"a":2}}`, `{"a":"😀"}`} {
		if _, err := JSON([]byte(raw)); err != nil {
			t.Errorf("rejected %q: %v", raw, err)
		}
	}
}

package canon

import "testing"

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

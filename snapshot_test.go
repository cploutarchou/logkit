package logkit

import (
	"net/http"
	"reflect"
	"strconv"
	"testing"
)

func TestSnapshot(t *testing.T) {
	type user struct{ Name string }
	ptr := &user{"a"}
	for name, field := range map[string]any{
		"nil":            nil,
		"string":         "a",
		"struct":         user{"a"},
		"pointer":        ptr,
		"nil map":        map[string]int(nil),
		"header":         http.Header{"A": {"1", "2"}},
		"bytes":          []byte("abc"),
		"nested":         map[string]any{"list": []any{1, nil, map[string]int{"n": 1}}, "nil": nil},
		"slice of slice": [][]int{{1}, nil, {2, 3}},
	} {
		if got := snapshot(field); !reflect.DeepEqual(got, field) || reflect.TypeOf(got) != reflect.TypeOf(field) {
			t.Errorf("%s: snapshot = %#v, want an equal copy of %#v", name, got, field)
		}
	}
	if snapshot(ptr) != any(ptr) {
		t.Error("pointers should stay the same")
	}
}

func TestSnapshot_IsIndependent(t *testing.T) {
	inner := []string{"before"}
	field := map[string]any{"header": http.Header{"A": inner}}
	got := snapshot(field).(map[string]any)
	inner[0] = "after"
	field["new"] = 1
	if want := (map[string]any{"header": http.Header{"A": {"before"}}}); !reflect.DeepEqual(got, want) {
		t.Fatalf("the copy changed with the original: %v", got)
	}
}

func TestSnapshot_ContainsItself(t *testing.T) {
	loop := map[string]any{}
	loop["self"] = loop
	snapshot(loop) // must end
}

func TestSnapshot_LoopWithBranches(t *testing.T) {
	root := map[string]any{}
	for i := 0; i < 8; i++ {
		child := map[string]any{"parent": root}
		root[strconv.Itoa(i)] = child
	}
	done := make(chan map[string]any, 1)
	go func() { done <- snapshot(root).(map[string]any) }()
	got := receive(t, done)
	child := got["0"].(map[string]any)
	child["new"] = 1
	if again := child["parent"].(map[string]any)["0"].(map[string]any); again["new"] != 1 {
		t.Error("the copy should have the same loop as the original")
	}
	if _, changed := root["0"].(map[string]any)["new"]; changed {
		t.Error("the copy still belongs to the original")
	}
}

// fieldErrors is an error that is also a map, like the ones of some validation libraries.
type fieldErrors map[string]string

func (fieldErrors) Error() string { return "invalid" }

func TestSnapshot_ErrorThatIsAMap(t *testing.T) {
	errs := fieldErrors{"name": "missing"}
	got := snapshot(errs)
	errs["age"] = "negative"
	if want := (fieldErrors{"name": "missing"}); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

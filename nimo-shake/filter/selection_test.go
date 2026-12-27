package filter

import (
	"reflect"
	"testing"
)

func TestPinTables(t *testing.T) {
	defer Init("", "")
	all := []string{"orders", "customers", "ignored"}
	for _, tc := range []struct{ white, black string }{
		{"orders; customers", ""}, {"", " ignored "},
	} {
		Init(tc.white, tc.black)
		want := []string{"orders", "customers"}
		got, err := Pin(all)
		if err != nil || !reflect.DeepEqual(want, got) {
			t.Fatalf("pin %q: %v, %v", tc, got, err)
		}
		next, err := SelectTables(append(all, "later"))
		if err != nil || !reflect.DeepEqual(next, want) {
			t.Fatalf("scope drifted to %v: %v", next, err)
		}
		if _, err := SelectTables([]string{"orders"}); err == nil {
			t.Fatal("lost a pinned table")
		}
	}
	Init("", "")
	if _, err := Pin(all); err != nil || !IsFilter("later") {
		t.Fatal("all-tables scope must be fixed before copying")
	}
}

func TestInvalidSelection(t *testing.T) {
	defer Init("", "")
	for _, tc := range []struct{ white, black string }{
		{"unknown", ""}, {"orders;missing", ""}, {"orders; orders", ""},
		{"orders;", ""}, {"  ", ""}, {"", "unknown"}, {"", "orders"}, {"orders", "other"},
	} {
		Init(tc.white, tc.black)
		if _, err := Pin([]string{"orders"}); err == nil {
			t.Errorf("accepted scope %q", tc)
		}
	}
	Init("", "")
	for _, list := range [][]string{nil, {"orders", "orders"}} {
		if _, err := SelectTables(list); err == nil {
			t.Errorf("accepted inventory %q", list)
		}
	}
}

package filter

import "testing"

func TestIsFilterFailClosedOnInitError(t *testing.T) {
	saved := f
	defer func() { f = saved }()

	Init("white", "black")
	if !IsFilter("anything") {
		t.Fatal("expected filter to fail closed on invalid configuration")
	}
	if got := FilterList([]string{"anything", "else"}); len(got) != 0 {
		t.Fatalf("expected no tables when filter failed, got %v", got)
	}
}

package qps

import (
	"testing"
	"time"
)

func TestQoSSkipsRefillWhenBucketFull(t *testing.T) {
	q := StartQoS(1)
	defer q.Close()

	deadline := time.Now().Add(2 * time.Second)
	for len(q.Bucket) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(q.Bucket) != 1 {
		t.Fatalf("expected bucket to be filled, got %d", len(q.Bucket))
	}
	// Leave the bucket full across another timer tick to exercise the default
	// branch that stops refilling a full bucket.
	time.Sleep(1100 * time.Millisecond)
	if len(q.Bucket) != 1 {
		t.Fatalf("expected bucket to stay full, got %d", len(q.Bucket))
	}
}

package qps

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestQoS(t *testing.T) {
	q := StartQoS(3)
	assert.Equal(t, 3, cap(q.Bucket))

	// wait for one tick to fill the bucket
	deadline := time.Now().Add(2 * time.Second)
	for len(q.Bucket) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	assert.Greater(t, len(q.Bucket), 0)
	for i := 0; i < 3; i++ {
		<-q.Bucket
	}
	assert.Equal(t, 0, len(q.Bucket))
	q.Close()
}

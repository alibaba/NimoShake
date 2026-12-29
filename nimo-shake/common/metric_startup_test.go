package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestResetEverySecond(t *testing.T) {
	// Exercise the reset logic directly without starting the startup goroutine,
	// whose plain-bool isClosed read races with Close (a pre-existing product
	// issue, tracked separately).
	m := &ReplicationMetric{}
	d := &MetricDelta{Value: 7}
	m.resetEverySecond([]*MetricDelta{d})
	assert.Equal(t, uint64(7), d.Delta)
	d.Value = 10
	m.resetEverySecond([]*MetricDelta{d})
	assert.Equal(t, uint64(3), d.Delta)
}

func TestGetMetricWithSizeMoreTypes(t *testing.T) {
	assert.Equal(t, "1.00KB", GetMetricWithSize(uint16(KB+1)))
	assert.Equal(t, "1.00MB", GetMetricWithSize(uint(MB+1)))
	assert.Equal(t, "1.00GB", GetMetricWithSize(int64(GB+1)))
	assert.Equal(t, "1.00TB", GetMetricWithSize(uint64(TB+1)))
	assert.Equal(t, "1.00PB", GetMetricWithSize(int64(PB+1)))
}
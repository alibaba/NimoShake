package utils

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCollectionMetric(t *testing.T) {
	cm := NewCollectionMetric()
	assert.Equal(t, StatusWaitStart, cm.CollectionStatus)
	assert.Equal(t, "-", cm.String())

	cm.CollectionStatus = StatusProcessing
	assert.Equal(t, "100% (0/0)", cm.String())
	cm.TotalCount = 10
	cm.FinishCount = 5
	assert.Equal(t, "50.00% (5/10)", cm.String())
	cm.FinishCount = 10
	assert.Equal(t, "100% (10/10)", cm.String())
	cm.FinishCount = 11
	assert.Equal(t, "100% (11/10)", cm.String())
}

func TestMetricDeltaAndStatus(t *testing.T) {
	d := &MetricDelta{Value: 10}
	d.Update()
	assert.Equal(t, uint64(10), d.Delta)
	d.Value = 25
	d.Update()
	assert.Equal(t, uint64(15), d.Delta)

	var s ReplicationStatus
	s.Update(7)
	assert.Equal(t, uint64(7), uint64(s))

	assert.True(t, forwardCasValue(0, 5) == 5)
	assert.True(t, forwardCasValue(10, 5) == 10)
}

func forwardCasValue(cur, newVal int64) int64 {
	v := cur
	forwardCas(&v, newVal)
	return v
}

func TestReplicationMetric(t *testing.T) {
	m := NewMetric(TypeIncr, METRIC_CKPT_TIMES|METRIC_TUNNEL_TRAFFIC|METRIC_TPS|METRIC_SUCCESS|METRIC_FULLSYNC_WRITE|METRIC_FILTER)
	defer m.Close()
	assert.Equal(t, "stage[incr]", m.String())

	m.AddGet(3)
	m.AddSuccess(4)
	m.AddApply(5)
	m.AddFailed(2)
	m.AddConsume(6)
	m.AddFilter(7)
	m.AddCheckpoint(8)
	m.AddRetransmission(9)
	m.AddTunnelTraffic(11 * MB)
	m.AddWriteFailed(12)
	m.SetOplogMax(100)
	m.SetOplogMax(50)
	m.SetOplogAvg(10)
	m.SetOplogAvg(30)
	m.SetLSN(10)
	m.SetLSN(5)
	m.SetLSNACK(20)
	m.SetLSNCheckpoint(30)
	m.AddTableOps("t1", 2)
	m.AddTableOps("t1", 3)
	m.AddTableOps("t2", 1)

	assert.Equal(t, uint64(3), m.Get())
	assert.Equal(t, uint64(4), m.Success())
	assert.Equal(t, uint64(5), m.Apply())
	assert.Equal(t, uint64(0), m.Tps())
	assert.Equal(t, uint64(4), atomic.LoadUint64(&m.OplogSuccess.Value))
	assert.Equal(t, int64(100), m.OplogMaxSize)
	assert.Equal(t, int64(17), m.OplogAvgSize)
	assert.Equal(t, int64(10), m.LSN)
	assert.Equal(t, int64(20), m.LSNAck)
	assert.Equal(t, int64(30), m.LSNCheckpoint)
	assert.Equal(t, map[string]uint64{"t1": 5, "t2": 1}, m.TableOps())
	assert.Equal(t, "11.00MB", m.getTunnelTraffic())
}

func TestGetMetricWithSize(t *testing.T) {
	cases := []struct {
		in   interface{}
		want string
	}{
		{uint64(100), "100.00B"},
		{uint32(KB + 1), "1.00KB"},
		{uint32(MB + 1), "1.00MB"},
		{uint(GB + 1), "1.00GB"},
		{int64(TB + 1), "1.00TB"},
		{int(PB + 1), "1.00PB"},
		{int16(10), "10.00B"},
		{int32(10), "10.00B"},
		{int(10), "10.00B"},
		{"bad", "unknown type"},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, GetMetricWithSize(tc.in))
	}
}

func TestTableOps(t *testing.T) {
	ops := NewTableOps()
	ops.Incr("a", 2)
	ops.Incr("a", 3)
	cp := ops.MakeCopy()
	assert.Equal(t, map[string]uint64{"a": 5}, cp)
	cp["a"] = 100
	assert.Equal(t, map[string]uint64{"a": 5}, ops.MakeCopy())
}

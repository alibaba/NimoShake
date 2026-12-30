package incr_sync

import (
	"errors"
	"testing"
	"time"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/aws"
	streams "github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
)

func TestMakeDispatcherPaths(t *testing.T) {
	assert.NoError(t, utils.InitSession("ak", "sk", "", "us-east-1", "http://127.0.0.1:1", 1, 1000))
	// This test constructs real MongoDB writers, so it requires the fixture.
	conn, err := utils.NewMongoCommunityConn(incrTestMongoURL(), utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	conn.Close()
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.TargetType = utils.TargetTypeMongo
	conf.Options.TargetAddress = incrTestMongoURL()
	conf.Options.ConvertType = utils.ConvertMTypeChange
	conf.Options.Id = "test_make_dispatcher"

	shard := testStreamShard(t).shard
	metric := new(utils.ReplicationMetric)

	d := makeDispatcher(1, shard, new(checkpointStub), metric, nil)
	assert.NotNil(t, d)
	assert.NotNil(t, d.targetWriter)
	assert.NotNil(t, d.converter)
	assert.Equal(t, 1, d.id)
	d.targetWriter.Close()

	// shared writer is reused instead of opening a new one
	shared := writer.NewMongoCommunityWriter(utils.TargetTypeMongo, incrTestMongoURL(),
		utils.NS{Database: conf.Options.Id, Collection: shard.Table})
	assert.NotNil(t, shared)
	d2 := NewDispatcher(2, shard, new(checkpointStub), metric)
	assert.NotNil(t, d2)
	d2.targetWriter.Close()
	d3 := makeDispatcher(3, shard, new(checkpointStub), metric, shared)
	assert.NotNil(t, d3)
	assert.Equal(t, writer.Writer(shared), d3.targetWriter)
	shared.Close()
}

func TestDispatcherRunEmptyStream(t *testing.T) {
	assert.NoError(t, utils.InitSession("ak", "sk", "", "us-east-1", "http://127.0.0.1:1", 1, 1000))
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.TargetType = utils.TargetTypeMongo
	conf.Options.TargetAddress = incrTestMongoURL()
	conf.Options.ConvertType = utils.ConvertMTypeChange
	conf.Options.Id = "test_run_empty"
	conf.Options.IncrSyncParallel = false
	conf.Options.Spool = false
	conf.Options.QpsIncr = 1000
	conf.Options.QpsIncrBatchNum = 10

	shard := testStreamShard(t).shard
	w := checkpoint.NewFileWriter(t.TempDir())
	assert.NoError(t, w.Insert(&checkpoint.Checkpoint{
		ShardId:        *shard.Shard.ShardId,
		StreamArn:      shard.ShardArn,
		IteratorType:   checkpoint.IteratorTypeAfterSequence,
		SequenceNumber: "9",
		Status:         checkpoint.StatusInProcessing,
	}, shard.Table))

	// An empty stream only needs to reach checkpoint completion; a stub writer
	// avoids requiring a live MongoDB target.
	d := makeDispatcher(1, shard, w, new(utils.ReplicationMetric), emptyStreamTarget{done: make(chan struct{})})
	assert.NotNil(t, d)
	d.dynamoStreamSession = &scriptedReader{read: func() *streams.GetRecordsOutput {
		return &streams.GetRecordsOutput{NextShardIterator: nil}
	}}
	d.Run()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cp, err := w.Query(*shard.Shard.ShardId, shard.Table)
		if err == nil && cp.Status == checkpoint.StatusDone {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("shard did not reach done status")
}

type queryStub struct {
	checkpoint.Writer
	cp  *checkpoint.Checkpoint
	err error
}

func (s queryStub) Query(string, string) (*checkpoint.Checkpoint, error) { return s.cp, s.err }

func TestWaitFatherShardFinished(t *testing.T) {
	d := testStreamShard(t)
	// no parent -> immediate success
	assert.NoError(t, d.waitFatherShardFinished())

	d.shard.Shard.ParentShardId = aws.String("parent")
	d.shard.ShardArn = "stream"

	// query error
	d.ckptWriter = queryStub{err: errors.New("query failed")}
	assert.Error(t, d.waitFatherShardFinished())

	// invalid checkpoint (wrong shard id)
	d.ckptWriter = queryStub{cp: &checkpoint.Checkpoint{ShardId: "other", Status: checkpoint.StatusDone}}
	assert.Error(t, d.waitFatherShardFinished())

	// unknown status
	d.ckptWriter = queryStub{cp: &checkpoint.Checkpoint{ShardId: "parent", Status: "bogus"}}
	assert.Error(t, d.waitFatherShardFinished())

	// parent finished
	d.ckptWriter = queryStub{cp: &checkpoint.Checkpoint{ShardId: "parent", Status: checkpoint.StatusDone}}
	assert.NoError(t, d.waitFatherShardFinished())
}

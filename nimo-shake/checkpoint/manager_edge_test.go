package checkpoint

import (
	"errors"
	"testing"
	"time"

	"nimo-shake/filter"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
)

type extractFailWriter struct{ Writer }

func (extractFailWriter) ExtractCheckpoint() (map[string]map[string]*Checkpoint, error) {
	return nil, errors.New("extract failed")
}

type insertFailWriter struct{ Writer }

func (insertFailWriter) Insert(*Checkpoint, string) error { return errors.New("insert failed") }

const openShard = "shardId-000000000000000000000001"

func streamFor(arn, table, status string) map[string]interface{} {
	return map[string]interface{}{
		"StreamArn":      arn,
		"TableName":      table,
		"StreamStatus":   status,
		"StreamViewType": "NEW_AND_OLD_IMAGES",
	}
}

func describeFor(arn, table, status string, shards ...map[string]interface{}) map[string]interface{} {
	if shards == nil {
		shards = []map[string]interface{}{}
	}
	return map[string]interface{}{
		"StreamArn":      arn,
		"TableName":      table,
		"StreamStatus":   status,
		"StreamViewType": "NEW_AND_OLD_IMAGES",
		"Shards":         shards,
	}
}

func TestCheckCkptExtractError(t *testing.T) {
	w := newFileCkpt(t)
	assert.NoError(t, w.UpdateStatus(CheckpointStatusValueIncrSync))
	resume, streams, err := CheckCkpt(extractFailWriter{w}, nil, nil, nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "extract failed")
	assert.False(t, resume)
	assert.Nil(t, streams)
}

func TestCheckCkptCheckpointTableMissingFromStreams(t *testing.T) {
	w := newFileCkpt(t)
	assert.NoError(t, w.UpdateStatus(CheckpointStatusValueIncrSync))
	insertCkpt(t, w, "orders", "s1", "10", StatusDone)
	resume, streams, err := CheckCkpt(w, nil, nil, nil)
	assert.NoError(t, err)
	assert.False(t, resume)
	assert.Nil(t, streams)
}

func TestCheckSingleStreamIndexShardsError(t *testing.T) {
	arn := streamARN("orders")
	f := &fakeDynamo{describe: map[string]map[string]interface{}{
		arn: newDescribe("orders", "ENABLED", newShard("", "500", nil)),
	}}
	_, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()
	obj := &dynamodbstreams.Stream{TableName: aws.String("orders"), StreamArn: aws.String(arn)}
	ok, err := CheckSingleStream(obj, streams, map[string]map[string]*Checkpoint{
		"orders": {"s1": {ShardId: "s1", Status: StatusInProcessing}},
	})
	assert.False(t, ok)
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "incomplete stream inventory")
	}
}

func TestPrepareFullSyncCkptPagedFilteredStreams(t *testing.T) {
	filter.Init("t1;t2", "")
	defer filter.Init("", "")

	end := "99"
	arn1, arn2 := streamARN("t1"), streamARN("t2")
	cursor := streamARN("cursor")
	f := &fakeDynamo{
		tables: []string{"t1", "t2", "skipme"},
		streamPages: map[string]map[string]interface{}{
			"": {
				"Streams":                []map[string]interface{}{newStream("t1", "ENABLED"), newStream("skipme", "ENABLED")},
				"LastEvaluatedStreamArn": cursor,
			},
			cursor: {
				"Streams": []map[string]interface{}{newStream("t2", "ENABLED")},
			},
		},
		describe: map[string]map[string]interface{}{
			arn1: newDescribe("t1", "ENABLED", newShard("s1", "10", &end)),
			arn2: newDescribe("t2", "ENABLED", newShard("s2", "10", &end)),
		},
	}
	db, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()
	w := newFileCkpt(t)
	streamMap, err := PrepareFullSyncCkpt(w, db, streams)
	assert.NoError(t, err)
	assert.Contains(t, streamMap, "t1")
	assert.Contains(t, streamMap, "t2")
	assert.NotContains(t, streamMap, "skipme")

	saved, err := w.ExtractCheckpoint()
	assert.NoError(t, err)
	if assert.Contains(t, saved, "t1") && assert.Contains(t, saved, "t2") {
		assert.Equal(t, StatusNoNeedProcess, saved["t1"]["s1"].Status)
		assert.Equal(t, StatusNoNeedProcess, saved["t2"]["s2"].Status)
	}
	assert.Empty(t, f.updateTables)
}

func TestPrepareFullSyncCkptStreamErrors(t *testing.T) {
	arn := streamARN("t1")
	end := "99"
	closedShard := newShard("s1", "10", &end)
	base := func() *fakeDynamo {
		return &fakeDynamo{
			tables:  []string{"t1"},
			streams: []map[string]interface{}{newStream("t1", "ENABLED")},
			describe: map[string]map[string]interface{}{
				arn: newDescribe("t1", "ENABLED", closedShard),
			},
		}
	}
	for _, tc := range []struct {
		name   string
		mutate func(*fakeDynamo)
		want   string
	}{
		{"select tables error", func(f *fakeDynamo) { f.tables = []string{"t1", "t1"} }, "invalid table inventory"},
		{"describe first loop error", func(f *fakeDynamo) { f.describeFailAt = 1 }, "describe stream"},
		{"list streams second loop error", func(f *fakeDynamo) { f.listStreamsFailAt = 2 }, "fetch dynamodb stream list failed"},
		{"describe second loop pre error", func(f *fakeDynamo) { f.describeFailAt = 2 }, "describe stream"},
		{"describe second loop shard error", func(f *fakeDynamo) { f.describeFailAt = 3 }, "describe stream"},
		{"disabled stream update fails", func(f *fakeDynamo) {
			f.describe[arn] = newDescribe("t1", "DISABLED")
			f.failUpdateTable = true
		}, "enable stream for table"},
		{"missing enabled streams", func(f *fakeDynamo) {
			f.describe[arn] = newDescribe("t1", "DISABLING", closedShard)
		}, "missing enabled streams"},
		{"no shards", func(f *fakeDynamo) {
			f.describe[arn] = newDescribe("t1", "ENABLED")
		}, "no shards for table t1"},
		{"invalid shard inventory", func(f *fakeDynamo) {
			f.describe[arn] = newDescribe("t1", "ENABLED", newShard("", "10", nil))
		}, "incomplete stream inventory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := base()
			tc.mutate(f)
			db, streams, closeFn := newFakeDynamoClients(t, f)
			defer closeFn()
			_, err := PrepareFullSyncCkpt(newFileCkpt(t), db, streams)
			if assert.Error(t, err) {
				assert.Contains(t, err.Error(), tc.want)
			}
		})
	}
}

func TestPrepareFullSyncCkptAmbiguousEnabledStreams(t *testing.T) {
	end := "99"
	arnA, arnB := streamARN("t1")+"-a", streamARN("t1")+"-b"
	f := &fakeDynamo{
		tables: []string{"t1"},
		streams: []map[string]interface{}{
			streamFor(arnA, "t1", "ENABLED"),
			streamFor(arnB, "t1", "ENABLED"),
		},
		describe: map[string]map[string]interface{}{
			arnA: describeFor(arnA, "t1", "ENABLED", newShard("s1", "10", &end)),
			arnB: describeFor(arnB, "t1", "ENABLED", newShard("s2", "10", &end)),
		},
	}
	db, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()
	_, err := PrepareFullSyncCkpt(newFileCkpt(t), db, streams)
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "ambiguous enabled streams for t1")
	}
}

func TestPrepareFullSyncCkptTraversalPanics(t *testing.T) {
	arn := streamARN("t1")
	record := map[string]interface{}{
		"Records": []map[string]interface{}{{
			"eventID":   "1",
			"eventName": "INSERT",
			"dynamodb": map[string]interface{}{
				"SequenceNumber":              "000000000000000000301",
				"ApproximateCreationDateTime": 1700000000,
			},
		}},
	}
	base := func() *fakeDynamo {
		return &fakeDynamo{
			tables:  []string{"t1"},
			streams: []map[string]interface{}{newStream("t1", "ENABLED")},
			describe: map[string]map[string]interface{}{
				arn: newDescribe("t1", "ENABLED", newShard(openShard, "10", nil)),
			},
		}
	}
	iterator := "it-" + openShard + "-LATEST"
	for _, tc := range []struct {
		name   string
		mutate func(*fakeDynamo)
		writer func(*testing.T) Writer
		want   string
	}{
		{
			"get shard iterator error",
			func(f *fakeDynamo) { f.iteratorErrors = map[string]bool{openShard: true} },
			nil,
			"iterator failed",
		},
		{
			"fetch sequence error",
			func(f *fakeDynamo) { f.failGetRecords = true },
			nil,
			"sequence number failed",
		},
		{
			"insert checkpoint error",
			func(f *fakeDynamo) {
				f.getRecords = map[string]map[string]interface{}{iterator: record}
			},
			func(t *testing.T) Writer { return insertFailWriter{newFileCkpt(t)} },
			"insert checkpoint failed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := base()
			tc.mutate(f)
			db, streams, closeFn := newFakeDynamoClients(t, f)
			defer closeFn()
			var w Writer = newFileCkpt(t)
			if tc.writer != nil {
				w = tc.writer(t)
			}
			msg := crashMessage(t, func() { PrepareFullSyncCkpt(w, db, streams) })
			assert.Contains(t, msg, tc.want)
		})
	}
}

func TestPrepareFullSyncCkptStopsAtSons(t *testing.T) {
	parentID := "shardId-000000000000000000000011"
	childID := "shardId-000000000000000000000012"
	end := "30"
	parent := newShard(parentID, "10", nil)
	child := newShard(childID, "20", &end)
	child["ParentShardId"] = parentID
	record := map[string]interface{}{
		"Records": []map[string]interface{}{{
			"eventID":   "1",
			"eventName": "INSERT",
			"dynamodb": map[string]interface{}{
				"SequenceNumber": "11",
			},
		}},
	}
	f := &fakeDynamo{
		tables:  []string{"t1"},
		streams: []map[string]interface{}{newStream("t1", "ENABLED")},
		describe: map[string]map[string]interface{}{
			streamARN("t1"): newDescribe("t1", "ENABLED", parent, child),
		},
		getRecords: map[string]map[string]interface{}{"it-" + parentID + "-LATEST": record},
	}
	db, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()
	w := newFileCkpt(t)
	streamMap, err := PrepareFullSyncCkpt(w, db, streams)
	assert.NoError(t, err)
	assert.Contains(t, streamMap, "t1")

	rows, err := w.ExtractSingleCheckpoint("t1")
	assert.NoError(t, err)
	assert.Contains(t, rows, parentID)
	assert.NotContains(t, rows, childID)
	if assert.Contains(t, rows, parentID) {
		assert.Equal(t, "11", rows[parentID].SequenceNumber)
		assert.Equal(t, StatusPrepareProcess, rows[parentID].Status)
	}
}

func TestPrepareFullSyncCkptEmptySequenceFallback(t *testing.T) {
	iterator := "it-" + openShard + "-LATEST"
	f := &fakeDynamo{
		tables:  []string{"t1"},
		streams: []map[string]interface{}{newStream("t1", "ENABLED")},
		describe: map[string]map[string]interface{}{
			streamARN("t1"): newDescribe("t1", "ENABLED", newShard(openShard, "10", nil)),
		},
		getRecords: map[string]map[string]interface{}{
			// Empty records with a live iterator exercises the retry loop
			// (7 x 1s) and the fallback to the shard starting sequence.
			iterator: {"Records": []interface{}{}, "NextShardIterator": iterator},
		},
	}
	db, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()
	w := newFileCkpt(t)
	start := time.Now()
	streamMap, err := PrepareFullSyncCkpt(w, db, streams)
	assert.NoError(t, err)
	if time.Since(start) < 6*time.Second {
		t.Fatal("expected fetchSeqNumber retry loop to sleep")
	}
	assert.Contains(t, streamMap, "t1")
	rows, err := w.ExtractSingleCheckpoint("t1")
	assert.NoError(t, err)
	if assert.Contains(t, rows, openShard) {
		assert.Equal(t, "10", rows[openShard].SequenceNumber)
		assert.Equal(t, StatusPrepareProcess, rows[openShard].Status)
	}
}

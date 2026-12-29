package checkpoint

import (
	"io/ioutil"
	"testing"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
)

func newFileCkpt(t *testing.T) *FileWriter {
	t.Helper()
	return NewFileWriter(t.TempDir())
}

func insertCkpt(t *testing.T, w Writer, table, shard, seq, status string) {
	t.Helper()
	err := w.Insert(&Checkpoint{
		ShardId:        shard,
		SequenceNumber: seq,
		Status:         status,
		IteratorType:   IteratorTypeAtSequence,
	}, table)
	assert.NoError(t, err)
}

func TestCheckCkptStatusShortCircuits(t *testing.T) {
	f := &fakeDynamo{tables: []string{"orders"}}
	db, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()

	w := newFileCkpt(t)
	skipFull, streamMap, err := CheckCkpt(w, f.tables, db, streams)
	assert.NoError(t, err)
	assert.False(t, skipFull)
	assert.Nil(t, streamMap)
	assert.Equal(t, 0, f.count("DescribeTable"))

	assert.NoError(t, w.UpdateStatus(CheckpointStatusValueFullSync))
	skipFull, _, err = CheckCkpt(w, f.tables, db, streams)
	assert.NoError(t, err)
	assert.False(t, skipFull)
	assert.Equal(t, 0, f.count("DescribeTable"))
}

func TestCheckCkptAndSingleStream(t *testing.T) {
	f := &fakeDynamo{
		tables: []string{"orders"},
		latest: map[string]string{"orders": streamARN("orders")},
		describe: map[string]map[string]interface{}{
			streamARN("orders"): newDescribe("orders", "ENABLED", newShard("shard1", "500", nil)),
		},
	}
	db, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()

	// incr status + stream with no checkpoint entry -> skipFull=false (need full sync)
	w := newFileCkpt(t)
	assert.NoError(t, w.UpdateStatus(CheckpointStatusValueIncrSync))
	skipFull, streamMap, err := CheckCkpt(w, f.tables, db, streams)
	assert.NoError(t, err)
	assert.False(t, skipFull)
	assert.Empty(t, streamMap)

	// No selected tables and no checkpoint entries means there is nothing to check.
	skipFull, streamMap, err = CheckCkpt(w, nil, db, streams)
	assert.NoError(t, err)
	assert.True(t, skipFull)
	assert.Empty(t, streamMap)

	// present ckpt ahead of shard start -> resume incr (skipFull=true)
	w2 := newFileCkpt(t)
	assert.NoError(t, w2.UpdateStatus(CheckpointStatusValueIncrSync))
	insertCkpt(t, w2, "orders", "shard1", "700", StatusInProcessing)
	skipFull, streamMap, err = CheckCkpt(w2, f.tables, db, streams)
	assert.NoError(t, err)
	assert.True(t, skipFull)
	assert.Contains(t, streamMap, "orders")

	// sequence behind shard start -> need full sync (skipFull=false)
	w3 := newFileCkpt(t)
	assert.NoError(t, w3.UpdateStatus(CheckpointStatusValueIncrSync))
	insertCkpt(t, w3, "orders", "shard1", "100", StatusInProcessing)
	skipFull, _, err = CheckCkpt(w3, f.tables, db, streams)
	assert.NoError(t, err)
	assert.False(t, skipFull)

	// done shard missing from stream is acceptable -> skipFull=true
	w4 := newFileCkpt(t)
	assert.NoError(t, w4.UpdateStatus(CheckpointStatusValueIncrSync))
	insertCkpt(t, w4, "orders", "gone", "10", StatusDone)
	skipFull, _, err = CheckCkpt(w4, f.tables, db, streams)
	assert.NoError(t, err)
	assert.True(t, skipFull)

	// processing shard missing from stream -> need full sync (skipFull=false)
	w5 := newFileCkpt(t)
	assert.NoError(t, w5.UpdateStatus(CheckpointStatusValueIncrSync))
	insertCkpt(t, w5, "orders", "gone", "10", StatusInProcessing)
	skipFull, _, err = CheckCkpt(w5, f.tables, db, streams)
	assert.NoError(t, err)
	assert.False(t, skipFull)

	// no checkpoint for the streamed table -> need full sync (skipFull=false)
	w6 := newFileCkpt(t)
	assert.NoError(t, w6.UpdateStatus(CheckpointStatusValueIncrSync))
	skipFull, _, err = CheckCkpt(w6, f.tables, db, streams)
	assert.NoError(t, err)
	assert.False(t, skipFull)

}

func TestCheckCkptLatestStream(t *testing.T) {
	prev := conf.Options
	defer func() { conf.Options = prev }()
	conf.Options = conf.Configuration{TargetType: utils.TargetTypeAliyunDynamoProxy, TargetAddress: "local"}

	const table = "orders"
	tables := []string{table}
	oldARN, activeARN := streamARN(table), streamARN(table)+"-current"
	retired := newStream(table, "DISABLED")
	active := newStream(table, "ENABLED")
	active["StreamArn"] = activeARN
	description := newDescribe(table, "ENABLED", newShard("shard1", "500", nil))
	description["StreamArn"] = activeARN

	for _, tc := range []struct {
		name, savedARN string
		listed         []map[string]interface{}
	}{
		{"disabled first", activeARN, []map[string]interface{}{retired, active}},
		{"active first", activeARN, []map[string]interface{}{active, retired}},
		{"active ARN changed", oldARN, []map[string]interface{}{active, retired}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeDynamo{
				latest:  map[string]string{table: activeARN},
				streams: tc.listed,
				describe: map[string]map[string]interface{}{
					oldARN:    newDescribe(table, "DISABLED"),
					activeARN: description,
				},
			}
			db, streams, closeFn := newFakeDynamoClients(t, f)
			defer closeFn()
			w := newFileCkpt(t)
			saved := map[string]*dynamodbstreams.Stream{
				table: {TableName: aws.String(table), StreamArn: aws.String(tc.savedARN)},
			}
			assert.NoError(t, CheckScope(w, tables, saved, nil, true))
			assert.NoError(t, w.UpdateStatus(CheckpointStatusValueIncrSync))
			// Even after rotation, the shard ID and sequence can look valid.
			insertCkpt(t, w, table, "shard1", "700", StatusInProcessing)

			resume, current, err := CheckCkpt(w, tables, db, streams)
			if err != nil || !resume || current[table] == nil {
				t.Fatalf("active stream not selected: resume=%v streams=%v err=%v", resume, current, err)
			}
			assert.Equal(t, activeARN, aws.StringValue(current[table].StreamArn))
			err = CheckScope(w, tables, current, nil, false)
			if tc.savedARN == activeARN {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err, "changed stream must fail the saved scope check")
			}
			assert.NoError(t, CheckScope(w, tables, saved, nil, false))
			status, err := w.FindStatus()
			assert.NoError(t, err)
			assert.Equal(t, CheckpointStatusValueIncrSync, status)
			ckpt, err := w.Query("shard1", table)
			if assert.NoError(t, err) && assert.NotNil(t, ckpt) {
				assert.Equal(t, "700", ckpt.SequenceNumber)
				assert.Equal(t, StatusInProcessing, ckpt.Status)
			}
			assert.Equal(t, 1, f.count("DescribeTable"))
			assert.Equal(t, 1, f.count("DescribeStream"))
			assert.Equal(t, 0, f.count("ListStreams"))
			assert.Equal(t, 0, f.count("UpdateTable"))
		})
	}
}

func TestCheckSingleStreamErrors(t *testing.T) {
	f := &fakeDynamo{
		describe: map[string]map[string]interface{}{
			streamARN("t1"): newDescribe("t1", "DISABLED"),
		},
	}
	_, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()

	streamObj := mustStream(map[string]interface{}{
		"StreamArn":    streamARN("t1"),
		"TableName":    "t1",
		"StreamStatus": "ENABLED",
	})

	ckptMap := map[string]map[string]*Checkpoint{
		"t1": {"shard1": {ShardId: "shard1", Status: StatusInProcessing}},
	}
	// disabled stream
	exist, err := CheckSingleStream(streamObj, streams, ckptMap)
	assert.NoError(t, err)
	assert.False(t, exist)

	// missing checkpoint entry for table
	exist, err = CheckSingleStream(streamObj, streams, map[string]map[string]*Checkpoint{})
	assert.NoError(t, err)
	assert.False(t, exist)

	// unknown stream ARN triggers DescribeStream error
	missing := mustStream(map[string]interface{}{
		"StreamArn":    streamARN("missing"),
		"TableName":    "t1",
		"StreamStatus": "ENABLED",
	})
	exist, err = CheckSingleStream(missing, streams, ckptMap)
	assert.Error(t, err)
	assert.False(t, exist)
}

func TestPrepareFullSyncCkpt(t *testing.T) {
	ending := "200"
	record := map[string]interface{}{
		"Records": []map[string]interface{}{
			{
				"eventID":   "1",
				"eventName": "INSERT",
				"dynamodb": map[string]interface{}{
					"SequenceNumber":              "000000000000000000301",
					"ApproximateCreationDateTime": 1700000000,
				},
			},
		},
	}
	f := &fakeDynamo{
		tables:  []string{"t1"},
		streams: []map[string]interface{}{newStream("t1", "ENABLED")},
		describe: map[string]map[string]interface{}{
			streamARN("t1"): newDescribe("t1", "ENABLED",
				newShard("shardId-000000000000000000000001", "100", &ending),
				newShard("shardId-000000000000000000000002", "300", nil),
			),
		},
		getRecords: map[string]map[string]interface{}{
			"it-shardId-000000000000000000000002-LATEST": record,
		},
	}
	dynamo, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()

	w := newFileCkpt(t)
	streamMap, err := PrepareFullSyncCkpt(w, dynamo, streams)
	assert.NoError(t, err)
	assert.Contains(t, streamMap, "t1")

	ckpts, err := w.ExtractSingleCheckpoint("t1")
	assert.NoError(t, err)
	if assert.Len(t, ckpts, 2) {
		assert.Equal(t, StatusNoNeedProcess, ckpts["shardId-000000000000000000000001"].Status)
		open := ckpts["shardId-000000000000000000000002"]
		assert.Equal(t, StatusPrepareProcess, open.Status)
		assert.Equal(t, IteratorTypeLatest, open.IteratorType)
		assert.Equal(t, InitShardIt, open.ShardIt)
		assert.Equal(t, "000000000000000000301", open.SequenceNumber)
	}
	assert.Equal(t, 0, len(f.updateTables))
}

func TestPrepareFullSyncCkptErrors(t *testing.T) {
	f := &fakeDynamo{failListTables: true}
	dynamo, streams, closeFn := newFakeDynamoClients(t, f)
	defer closeFn()
	_, err := PrepareFullSyncCkpt(newFileCkpt(t), dynamo, streams)
	assert.Error(t, err)

	f2 := &fakeDynamo{tables: []string{"t1"}, failListStreams: true}
	dynamo2, streams2, closeFn2 := newFakeDynamoClients(t, f2)
	defer closeFn2()
	_, err = PrepareFullSyncCkpt(newFileCkpt(t), dynamo2, streams2)
	assert.Error(t, err)
}

func TestCheckCkptTableErrors(t *testing.T) {
	for _, tc := range []struct {
		name     string
		latest   map[string]string
		disabled bool
		wantErr  string
	}{
		{"read failed", nil, false, "describe table failed"},
		{"missing ARN", map[string]string{"orders": ""}, false, "no current stream"},
		{"disabled with retained ARN", map[string]string{"orders": streamARN("orders")}, true, "stream disabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFileCkpt(t)
			assert.NoError(t, w.UpdateStatus(CheckpointStatusValueIncrSync))
			insertCkpt(t, w, "orders", "shard1", "700", StatusInProcessing)
			f := &fakeDynamo{latest: tc.latest, streamDisabled: tc.disabled}
			db, streams, closeFn := newFakeDynamoClients(t, f)
			defer closeFn()
			resume, _, err := CheckCkpt(w, []string{"orders"}, db, streams)
			if assert.Error(t, err) {
				assert.Contains(t, err.Error(), tc.wantErr)
			}
			assert.False(t, resume)
			assert.Equal(t, 0, f.count("DescribeStream"))
			assert.Error(t, RequireFreshStore(w))
			saved, err := w.Query("shard1", "orders")
			if assert.NoError(t, err) && assert.NotNil(t, saved) {
				assert.Equal(t, "700", saved.SequenceNumber)
				assert.Equal(t, StatusInProcessing, saved.Status)
			}
		})
	}
}

func TestFetchSeqNumberEdge(t *testing.T) {
	// A failed read, a missing sequence and a closed shard cannot be treated
	// as a successful read from an idle stream.
	for _, tc := range []struct {
		name    string
		fail    bool
		records []map[string]interface{}
		wantErr string
	}{
		{"failed read", true, nil, "get records failed"},
		{"closed shard", false, nil, "shard closed while preparing t1"},
		{"missing sequence", false, []map[string]interface{}{{"dynamodb": map[string]interface{}{}}}, "missing starting sequence for t1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeDynamo{
				failGetRecords: tc.fail,
				getRecords: map[string]map[string]interface{}{
					"it-x": {"Records": tc.records},
				},
			}
			_, streams, closeFn := newFakeDynamoClients(t, f)
			defer closeFn()
			seq, approx, err := fetchSeqNumber(strPtr("it-x"), streams, "t1")
			if assert.Error(t, err) {
				assert.Contains(t, err.Error(), tc.wantErr)
			}
			assert.Empty(t, seq)
			assert.Empty(t, approx)
		})
	}
}

func TestCheckpointHelpersAndFileWriter(t *testing.T) {
	c := &Checkpoint{ShardId: "s1", Status: StatusDone}
	assert.Contains(t, c.String(), `"ShardId":"s1"`)
	assert.True(t, IsStatusProcessing(StatusInProcessing))
	assert.True(t, IsStatusNoNeedProcess(StatusDone))
	assert.True(t, FilterCkptCollection(CheckpointStatusTable))
	assert.False(t, FilterCkptCollection("normal_table"))

	GlobalShardIteratorMap.Set("sid", "it-1")
	assert.False(t, GlobalShardIteratorMap.Set("sid", "it-2"))
	it, ok := GlobalShardIteratorMap.Get("sid")
	assert.True(t, ok)
	assert.Equal(t, "it-1", it)
	assert.True(t, GlobalShardIteratorMap.Delete("sid"))
	assert.False(t, GlobalShardIteratorMap.Delete("sid"))

	w := newFileCkpt(t)
	// missing files
	_, err := w.ExtractSingleCheckpoint("absent")
	assert.Error(t, err)
	_, err = w.Query("absent", "tbl")
	assert.Error(t, err)
	assert.Error(t, w.UpdateWithSet("nodata", map[string]interface{}{FieldStatus: StatusDone}, "tbl"))

	insertCkpt(t, w, "tbl", "s1", "10", StatusInProcessing)
	assert.Error(t, w.UpdateWithSet("missing-shard", map[string]interface{}{FieldStatus: StatusDone}, "tbl"))
	assert.NoError(t, w.UpdateWithSet("s1", map[string]interface{}{FieldStatus: StatusDone}, "tbl"))
	got, err := w.Query("s1", "tbl")
	assert.NoError(t, err)
	assert.Equal(t, StatusDone, got.Status)
	assert.NoError(t, w.IncrCacheFileInsert("tbl", "s1", "f1", "seq", "now"))
	// second entry for the same cache file is ignored/updated without error
	assert.NoError(t, w.IncrCacheFileInsert("tbl", "s1", "f2", "seq2", "now2"))
	_, err = w.ExtractSingleCheckpoint("tbl")
	assert.NoError(t, err)

	// corrupt json file
	bad := newFileCkpt(t)
	_ = bad.UpdateStatus("")
	assert.NoError(t, ioutil.WriteFile(bad.dir+"/broken", []byte("{bad\n"), 0644))
	_, err = bad.ExtractCheckpoint()
	assert.Error(t, err)
}

func strPtr(s string) *string { return &s }

func mustStream(m map[string]interface{}) *dynamodbstreams.Stream {
	arn, _ := m["StreamArn"].(string)
	table, _ := m["TableName"].(string)
	return &dynamodbstreams.Stream{
		StreamArn: aws.String(arn),
		TableName: aws.String(table),
	}
}

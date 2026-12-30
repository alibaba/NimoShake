package incr_sync

import (
	"errors"
	"fmt"
	"io/ioutil"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/protocol"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
)

func assertCrashContains(t *testing.T, want string, fn func()) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("expected panic containing %q", want)
		}
		if !strings.Contains(fmt.Sprint(r), want) {
			t.Fatalf("panic %q does not contain %q", fmt.Sprint(r), want)
		}
	}()
	fn()
}

type nilCheckpointWriter struct{ checkpoint.Writer }

func (nilCheckpointWriter) Query(string, string) (*checkpoint.Checkpoint, error) { return nil, nil }

type queryUpdateErrWriter struct {
	checkpoint.Writer
	cp *checkpoint.Checkpoint
}

func (w *queryUpdateErrWriter) Query(string, string) (*checkpoint.Checkpoint, error) {
	return w.cp, nil
}
func (w *queryUpdateErrWriter) UpdateWithSet(string, map[string]interface{}, string) error {
	return errors.New("update failed")
}

type restExtractWriter struct {
	checkpoint.Writer
	data map[string]map[string]*checkpoint.Checkpoint
}

func (w restExtractWriter) ExtractCheckpoint() (map[string]map[string]*checkpoint.Checkpoint, error) {
	return w.data, nil
}

func TestStartBindSpoolError(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = conf.Configuration{Spool: true}
	w := checkpoint.NewFileWriter(t.TempDir())
	assertCrashContains(t, "bind stream journal", func() {
		Start(map[string]*dynamodbstreams.Stream{}, w)
	})
}

func TestMakeDispatcherErrors(t *testing.T) {
	assert.NoError(t, utils.InitSession("ak", "sk", "", "us-east-1", "http://127.0.0.1:1", 1, 1000))
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = conf.Configuration{
		TargetType:    utils.TargetTypeMongo,
		TargetAddress: "://bad",
		Id:            "db",
		ConvertType:   utils.ConvertMTypeChange,
		LogLevel:      "info",
	}
	shard := testStreamShard(t).shard
	metric := new(utils.ReplicationMetric)
	assertCrashContains(t, "create target-writer", func() {
		makeDispatcher(1, shard, new(checkpointStub), metric, nil)
	})
	shared := &writer.MongoCommunityWriter{}
	conf.Options.ConvertType = "bogus"
	assertCrashContains(t, "create converter", func() {
		makeDispatcher(1, shard, new(checkpointStub), metric, shared)
	})
}

func TestDispatcherRunErrors(t *testing.T) {
	f, _, cleanup := setupIncrEnv(t)
	defer cleanup()
	f.shards[streamARN()] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}

	d := newDispatcherForTest(errCheckpointWriter{}, fsTable)
	assertCrashContains(t, "cannot read checkpoint", func() { d.Run() })

	d = newDispatcherForTest(nilCheckpointWriter{}, fsTable)
	assertCrashContains(t, "cannot read checkpoint", func() { d.Run() })

	w := checkpoint.NewFileWriter(t.TempDir())
	assert.NoError(t, w.Insert(&checkpoint.Checkpoint{
		ShardId: fsShardID, IteratorType: "bogus", SequenceNumber: "9", Status: checkpoint.StatusInProcessing,
	}, fsTable))
	d = newDispatcherForTest(w, fsTable)
	assertCrashContains(t, "cannot resume", func() { d.Run() })

	w2 := checkpoint.NewFileWriter(t.TempDir())
	assert.NoError(t, w2.Insert(&checkpoint.Checkpoint{
		ShardId: fsShardID, IteratorType: checkpoint.IteratorTypeAtSequence, SequenceNumber: "9", Status: checkpoint.StatusInProcessing,
	}, fsTable))
	d = newDispatcherForTest(w2, fsTable)
	d.dynamoStreamSession = errStreamReader{err: errors.New("iterator error")}
	assertCrashContains(t, "cannot acquire iterator", func() { d.Run() })

	d = newDispatcherForTest(&queryUpdateErrWriter{cp: &checkpoint.Checkpoint{
		ShardId: fsShardID, IteratorType: checkpoint.IteratorTypeAtSequence, SequenceNumber: "9", Status: checkpoint.StatusInProcessing,
	}}, fsTable)
	d.dynamoStreamSession = &scriptedReader{read: func() *dynamodbstreams.GetRecordsOutput {
		return &dynamodbstreams.GetRecordsOutput{}
	}}
	assertCrashContains(t, "cannot activate checkpoint", func() { d.Run() })
}

func TestDispatcherRunSpool(t *testing.T) {
	f, _, cleanup := setupIncrEnv(t)
	defer cleanup()
	f.shards[streamARN()] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}
	conf.Options.Spool = true
	conf.Options.SpoolMB = 1

	// Opening the journal fails when the configured directory cannot be created.
	notDir := filepath.Join(t.TempDir(), "file")
	assert.NoError(t, ioutil.WriteFile(notDir, []byte("x"), 0600))
	conf.Options.IncreasePersistDir = filepath.Join(notDir, "child")
	w := checkpoint.NewFileWriter(t.TempDir())
	assert.NoError(t, w.Insert(&checkpoint.Checkpoint{
		ShardId: fsShardID, IteratorType: checkpoint.IteratorTypeAtSequence, SequenceNumber: fsSeq, Status: checkpoint.StatusInProcessing,
	}, fsTable))
	d := newDispatcherForTest(w, fsTable)
	assertCrashContains(t, "open stream journal", func() { d.Run() })

	// Successful journal-backed run with an empty stream.
	conf.Options.IncreasePersistDir = filepath.Join(t.TempDir(), "spool")
	w2 := checkpoint.NewFileWriter(t.TempDir())
	assert.NoError(t, w2.Insert(&checkpoint.Checkpoint{
		ShardId: fsShardID, IteratorType: checkpoint.IteratorTypeAtSequence, SequenceNumber: "9", Status: checkpoint.StatusInProcessing,
	}, fsTable))
	d = newDispatcherForTest(w2, fsTable)
	d.targetWriter = newTestWriter(t, fsTable)
	d.dynamoStreamSession = &scriptedReader{read: func() *dynamodbstreams.GetRecordsOutput {
		return &dynamodbstreams.GetRecordsOutput{NextShardIterator: nil}
	}}
	d.Run()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cp, e := w2.Query(fsShardID, fsTable)
		if e == nil && cp != nil && cp.Status == checkpoint.StatusDone {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("executor did not finish")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestDispatcherRunGetRecordsError(t *testing.T) {
	f, _, cleanup := setupIncrEnv(t)
	defer cleanup()
	f.shards[streamARN()] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}
	w := checkpoint.NewFileWriter(t.TempDir())
	assert.NoError(t, w.Insert(&checkpoint.Checkpoint{
		ShardId: fsShardID, IteratorType: checkpoint.IteratorTypeAtSequence, SequenceNumber: fsSeq, Status: checkpoint.StatusInProcessing,
	}, fsTable))
	d := newDispatcherForTest(w, fsTable)
	done := make(chan struct{})
	d.targetWriter = emptyStreamTarget{done: done}
	d.dynamoStreamSession = &scriptedReader{
		errors: []string{dynamodbstreams.ErrCodeTrimmedDataAccessException},
		read:   func() *dynamodbstreams.GetRecordsOutput { return &dynamodbstreams.GetRecordsOutput{} },
	}
	assertCrashContains(t, "stream read stopped", func() { d.Run() })
	close(d.batchChan)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not finish")
	}
}

func bufferedTokens(n int) chan struct{} {
	tokens := make(chan struct{}, n)
	for i := 0; i < n; i++ {
		tokens <- struct{}{}
	}
	return tokens
}

func TestGetRecordsErrors(t *testing.T) {
	// poll error
	d := testStreamShard(t)
	d.dynamoStreamSession = errStreamReader{err: errors.New("poll failed")}
	err := d.getRecords("it", cursor{kind: checkpoint.IteratorTypeAfterSequence, sequence: "1"}, bufferedTokens(1))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "poll failed")

	// initial record skipped by retention
	d = testStreamShard(t)
	d.dynamoStreamSession = &scriptedReader{read: func() *dynamodbstreams.GetRecordsOutput {
		return &dynamodbstreams.GetRecordsOutput{Records: []*dynamodbstreams.Record{streamRow("9")}}
	}}
	err = d.getRecords("it", cursor{kind: checkpoint.IteratorTypeAtSequence, sequence: "10"}, bufferedTokens(1))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "initial record unavailable")

	// invalid page
	incomplete := &dynamodbstreams.Record{
		EventName: aws.String("INSERT"),
		Dynamodb: &dynamodbstreams.StreamRecord{
			SequenceNumber: aws.String("5"),
			NewImage:       map[string]*dynamodb.AttributeValue{"pk": {S: aws.String("1")}},
		},
	}
	d = testStreamShard(t)
	d.dynamoStreamSession = &scriptedReader{read: func() *dynamodbstreams.GetRecordsOutput {
		return &dynamodbstreams.GetRecordsOutput{Records: []*dynamodbstreams.Record{incomplete}}
	}}
	err = d.getRecords("it", cursor{kind: checkpoint.IteratorTypeAfterSequence, sequence: "1"}, bufferedTokens(1))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "incomplete stream record")

	// journal append failure
	s, err := openSpool(filepath.Join(t.TempDir(), "cdc"), "", 1)
	assert.NoError(t, err)
	assert.NoError(t, os.RemoveAll(s.dir))
	d = testStreamShard(t)
	d.log = s
	d.dynamoStreamSession = &scriptedReader{read: func() *dynamodbstreams.GetRecordsOutput {
		return &dynamodbstreams.GetRecordsOutput{Records: []*dynamodbstreams.Record{streamRow("5")}}
	}}
	err = d.getRecords("it", cursor{kind: checkpoint.IteratorTypeAfterSequence, sequence: "1"}, bufferedTokens(1))
	assert.Error(t, err)

	// exact initial marker without any record
	d = testStreamShard(t)
	d.dynamoStreamSession = &scriptedReader{read: func() *dynamodbstreams.GetRecordsOutput {
		return &dynamodbstreams.GetRecordsOutput{NextShardIterator: nil}
	}}
	err = d.getRecords("it", cursor{kind: checkpoint.IteratorTypeAtSequence, sequence: "9", exact: true}, bufferedTokens(1))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "missing initial stream record")

	// empty page sleeps before polling again
	d = testStreamShard(t)
	d.batchChan = make(chan *dynamodbstreams.Record, 1)
	calls := 0
	d.dynamoStreamSession = &scriptedReader{read: func() *dynamodbstreams.GetRecordsOutput {
		calls++
		if calls == 1 {
			return &dynamodbstreams.GetRecordsOutput{NextShardIterator: aws.String("next-it")}
		}
		return &dynamodbstreams.GetRecordsOutput{NextShardIterator: nil}
	}}
	start := time.Now()
	err = d.getRecords("empty", cursor{kind: checkpoint.IteratorTypeAfterSequence, sequence: "1"}, bufferedTokens(2))
	assert.NoError(t, err)
	assert.Equal(t, 2, calls)
	assert.GreaterOrEqual(t, time.Since(start), GetRecordsInterval*time.Second)
	_, open := <-d.batchChan
	assert.False(t, open)
}

func batcherTestDispatcher(conv protocol.Converter, target writer.Writer) *Dispatcher {
	return &Dispatcher{
		batchChan:    make(chan *dynamodbstreams.Record, 4),
		executorChan: make(chan *ExecuteNode, 4),
		converter:    conv,
		targetWriter: target,
		unitTestStr:  "ut",
		metric:       new(utils.ReplicationMetric),
	}
}

func batcherRecord(event, seq string, approx bool) *dynamodbstreams.Record {
	rec := &dynamodbstreams.Record{
		EventName: aws.String(event),
		Dynamodb: &dynamodbstreams.StreamRecord{
			SequenceNumber: aws.String(seq),
			Keys:           map[string]*dynamodb.AttributeValue{"pk": {S: aws.String("1")}},
			NewImage:       map[string]*dynamodb.AttributeValue{"pk": {S: aws.String("1")}},
		},
	}
	if approx {
		rec.Dynamodb.ApproximateCreationDateTime = aws.Time(time.Unix(1700000000, 0))
	}
	return rec
}

func TestBatcherErrorBranches(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = conf.Configuration{FullFilterExpression: "", FullFilterAttributeValues: ""}

	// invalid filter
	conf.Options.FullFilterExpression = "("
	d := batcherTestDispatcher(new(protocol.RawConverter), &writer.MongoCommunityWriter{})
	assertCrashContains(t, "invalid incremental filter", func() { d.batcher() })
	conf.Options.FullFilterExpression = ""

	// invalid record header
	d = batcherTestDispatcher(new(protocol.RawConverter), &writer.MongoCommunityWriter{})
	d.batchChan <- &dynamodbstreams.Record{}
	assertCrashContains(t, "filter stream record failed", func() { d.batcher() })

	// unknown event name
	d = batcherTestDispatcher(new(protocol.RawConverter), &writer.MongoCommunityWriter{})
	d.batchChan <- batcherRecord("BOGUS", "100", false)
	close(d.batchChan)
	assertCrashContains(t, "unknown event name", func() { d.batcher() })

	// key conversion failure
	keyErr := batcherRecord(EventInsert, "100", false)
	keyErr.Dynamodb.Keys = map[string]*dynamodb.AttributeValue{"pk": nil}
	d = batcherTestDispatcher(new(protocol.RawConverter), &writer.MongoCommunityWriter{})
	d.batchChan <- keyErr
	close(d.batchChan)
	assertCrashContains(t, "convert stream key failed", func() { d.batcher() })

	// INSERT image conversion failure
	insertErr := batcherRecord(EventInsert, "100", false)
	insertErr.Dynamodb.NewImage = map[string]*dynamodb.AttributeValue{"pk": nil}
	d = batcherTestDispatcher(new(protocol.RawConverter), &writer.MongoCommunityWriter{})
	d.batchChan <- insertErr
	close(d.batchChan)
	assertCrashContains(t, "convert INSERT image failed", func() { d.batcher() })

	// MODIFY image conversion failure
	modifyErr := batcherRecord(EventMODIFY, "101", false)
	modifyErr.Dynamodb.NewImage = map[string]*dynamodb.AttributeValue{"pk": nil}
	d = batcherTestDispatcher(new(protocol.RawConverter), &writer.MongoCommunityWriter{})
	d.batchChan <- modifyErr
	close(d.batchChan)
	assertCrashContains(t, "convert MODIFY image failed", func() { d.batcher() })

	// unknown target writer for each event type
	for _, event := range []string{EventInsert, EventMODIFY, EventRemove} {
		d = batcherTestDispatcher(new(protocol.RawConverter), &filterWriter{})
		d.batchChan <- batcherRecord(event, "100", false)
		close(d.batchChan)
		assertCrashContains(t, "unknown operator", func() { d.batcher() })
	}
}

func TestBatcherProxyAndApproximateTime(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = conf.Configuration{FullFilterExpression: "", FullFilterAttributeValues: ""}

	run := func(event string, approx bool) *ExecuteNode {
		d := batcherTestDispatcher(new(protocol.RawConverter), &writer.DynamoProxyWriter{})
		d.batchChan <- batcherRecord(event, "100", approx)
		close(d.batchChan)
		d.batcher()
		node := <-d.executorChan
		if assert.NotNil(t, node) {
			_, open := <-d.executorChan
			assert.False(t, open)
		}
		return node
	}
	insert := run(EventInsert, true)
	if assert.NotNil(t, insert) {
		assert.Equal(t, EventInsert, insert.tp)
		assert.NotEmpty(t, insert.approximateCreationDateTime)
		assert.Len(t, insert.operate, 1)
		assert.Len(t, insert.index, 1)
	}
	modify := run(EventMODIFY, false)
	if assert.NotNil(t, modify) {
		assert.Equal(t, EventMODIFY, modify.tp)
		assert.Len(t, modify.operate, 1)
		assert.Len(t, modify.index, 1)
	}
	remove := run(EventRemove, false)
	if assert.NotNil(t, remove) {
		assert.Equal(t, EventRemove, remove.tp)
		assert.Len(t, remove.operate, 0)
		assert.Len(t, remove.index, 1)
	}
}

type executorStatusCheckpoint struct {
	*checkpointStub
	statuses  []string
	findCalls int
}

func (c *executorStatusCheckpoint) FindStatus() (string, error) {
	c.findCalls++
	if c.findCalls <= len(c.statuses) {
		s := c.statuses[c.findCalls-1]
		if s == "" {
			return "", errors.New("status unavailable")
		}
		return s, nil
	}
	return checkpoint.CheckpointStatusValueIncrSync, nil
}

func TestExecutorWaitsForIncrStatus(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = conf.Configuration{
		SyncMode:         utils.SyncModeAll,
		IncrSyncParallel: true,
		TargetType:       utils.TargetTypeMongo,
	}
	d := testStreamShard(t)
	stub := new(checkpointStub)
	cp := &executorStatusCheckpoint{
		checkpointStub: stub,
		statuses:       []string{"", checkpoint.CheckpointStatusValueIncrSync},
	}
	d.ckptWriter = cp
	d.executorChan = make(chan *ExecuteNode)
	close(d.executorChan)
	d.targetWriter = &filterWriter{}

	start := time.Now()
	d.executor()
	assert.Equal(t, 2, cp.findCalls)
	assert.GreaterOrEqual(t, time.Since(start), 5*time.Second)
	assert.Equal(t, checkpoint.StatusDone, stub.status)
}

func TestExecutorJournalRequiresMongo(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = conf.Configuration{}
	d := testStreamShard(t)
	d.log = &spool{}
	d.targetWriter = &filterWriter{}
	assertCrashContains(t, "stream journal requires MongoDB", func() { d.executor() })
}

func TestExecutorFinishShardError(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = conf.Configuration{}
	d := testStreamShard(t)
	d.targetWriter = &filterWriter{}
	d.executorChan = make(chan *ExecuteNode)
	close(d.executorChan)
	d.ckptWriter = errCheckpointWriter{}
	assertCrashContains(t, "cannot finish shard", func() { d.executor() })
}

func TestExecuteBatchesWriteSlotsAndUnknownOp(t *testing.T) {
	d := testStreamShard(t)
	d.executorChan = make(chan *ExecuteNode, 1)
	d.writeSlots = make(chan struct{}, 1)
	d.executorChan <- &ExecuteNode{tp: "bogus", lastSequenceNumber: "1", index: []interface{}{"k"}}
	close(d.executorChan)
	err := d.executeBatches(&filterWriter{})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unknown write operation")
	assert.Len(t, d.writeSlots, 0)
	assert.Equal(t, 0, d.ckptWriter.(*checkpointStub).calls)
}

func TestRestAPIStartingAndStatuses(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()

	oldWriter, oldMetric := ckptWriterG, replMetric
	defer func() {
		metricMu.Lock()
		ckptWriterG, replMetric = oldWriter, oldMetric
		metricMu.Unlock()
	}()
	metricMu.Lock()
	ckptWriterG, replMetric = nil, nil
	metricMu.Unlock()

	utils.IncrSyncInitHttpApi(port)
	RestAPI()
	go utils.IncrSyncHttpApi.Listen()
	url := fmt.Sprintf("http://127.0.0.1:%d/metric", port)
	get := func() string {
		var resp *http.Response
		var e error
		for i := 0; i < 30; i++ {
			resp, e = http.Get(url)
			if e == nil {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if e != nil {
			t.Fatalf("GET metric: %v", e)
		}
		body, _ := ioutil.ReadAll(resp.Body)
		resp.Body.Close()
		return string(body)
	}
	assert.Contains(t, get(), `"starting"`)

	data := map[string]map[string]*checkpoint.Checkpoint{
		"tbl": {
			"processing": {ShardId: "processing", Status: checkpoint.StatusInProcessing, SequenceNumber: "7", UpdateDate: "u", ApproximateTime: "a", FatherId: "f"},
			"done":       {ShardId: "done", Status: checkpoint.StatusDone},
		},
	}
	metric := new(utils.ReplicationMetric)
	defer metric.Close()
	metricMu.Lock()
	ckptWriterG, replMetric = restExtractWriter{data: data}, metric
	metricMu.Unlock()
	body := get()
	assert.Contains(t, body, `"processing"`)
	assert.NotContains(t, body, `"done"`)
	assert.Contains(t, body, `"records_get":0`)
}

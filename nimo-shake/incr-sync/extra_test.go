package incr_sync

import (
	"context"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"nimo-shake/checkpoint"
	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/protocol"
	"nimo-shake/qps"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
	"github.com/stretchr/testify/assert"
	bson2 "go.mongodb.org/mongo-driver/bson"
)

const (
	fsShardID = "shardId-000000000000000000000001"
	fsTable   = "tbl"
	fsStart   = "000000000000000000100"
	fsSeq     = "000000000000000000200"
	fsNextSeq = "000000000000000000210"
)

type isFakeStreams struct {
	mu             sync.Mutex
	shards         map[string][]map[string]interface{}
	records        map[string]map[string]interface{}
	shardIters     []string
	getRecordsArgs []string

	// Optional DescribeStream behaviour used by focused fetcher tests.
	describeStatus string
	describePages  [][]map[string]interface{}
	describeErr    bool
}

func (f *isFakeStreams) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := ioutil.ReadAll(r.Body)
	var req map[string]interface{}
	_ = json.Unmarshal(body, &req)
	target := r.Header.Get("X-Amz-Target")
	if i := strings.LastIndex(target, "."); i >= 0 {
		target = target[i+1:]
	}
	ok := func(v interface{}) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_ = json.NewEncoder(w).Encode(v)
	}
	switch target {
	case "DescribeStream":
		if f.describeErr {
			w.Header().Set("Content-Type", "application/x-amz-json-1.0")
			w.WriteHeader(400)
			_ = json.NewEncoder(w).Encode(map[string]string{"__type": "InternalServerError", "message": "describe failed"})
			return
		}
		arn, _ := req["StreamArn"].(string)
		f.mu.Lock()
		shards := f.shards[arn]
		pages := f.describePages
		status := f.describeStatus
		f.mu.Unlock()
		if status == "" {
			status = dynamodbstreams.StreamStatusEnabled
		}
		var last string
		if len(pages) > 0 {
			if _, has := req["ExclusiveStartShardId"]; has && len(pages) > 1 {
				shards = pages[1]
			} else {
				shards = pages[0]
				if len(pages) > 1 {
					last = "shardId-000000000000000000000999"
				}
			}
		}
		if shards == nil {
			shards = []map[string]interface{}{}
		}
		desc := map[string]interface{}{
			"StreamArn":    arn,
			"TableName":    fsTable,
			"StreamStatus": status,
			"Shards":       shards,
		}
		if last != "" {
			desc["LastEvaluatedShardId"] = last
		}
		ok(map[string]interface{}{"StreamDescription": desc})
	case "GetShardIterator":
		sid, _ := req["ShardId"].(string)
		typ, _ := req["ShardIteratorType"].(string)
		f.mu.Lock()
		f.shardIters = append(f.shardIters, sid+"|"+typ+"|"+fmt.Sprint(req["SequenceNumber"]))
		f.mu.Unlock()
		ok(map[string]interface{}{"ShardIterator": "it-" + sid + "-" + typ})
	case "GetRecords":
		it, _ := req["ShardIterator"].(string)
		f.mu.Lock()
		f.getRecordsArgs = append(f.getRecordsArgs, it)
		out := f.records[it]
		f.mu.Unlock()
		if out == nil {
			ok(map[string]interface{}{"Records": []interface{}{}})
			return
		}
		ok(out)
	default:
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(400)
		_ = json.NewEncoder(w).Encode(map[string]string{"__type": "UnknownOperationException", "message": target})
	}
}

func streamARN() string {
	return "arn:aws:dynamodb:us-east-1:123456789012:table/tbl/stream/1"
}

func shardJSON(id, start string) map[string]interface{} {
	return map[string]interface{}{
		"ShardId": id,
		"SequenceNumberRange": map[string]interface{}{
			"StartingSequenceNumber": start,
		},
	}
}

func incrTestMongoURL() string {
	if v := strings.TrimSpace(testEnvOr("NIMO_TEST_SYNC_TARGET", "")); v != "" {
		return v
	}
	if v := strings.TrimSpace(testEnvOr("NIMO_TEST_URL", "")); v != "" {
		return v
	}
	return "mongodb://127.0.0.1:27119"
}

func setupIncrEnv(t *testing.T) (*isFakeStreams, string, func()) {
	t.Helper()
	f := &isFakeStreams{
		shards:  map[string][]map[string]interface{}{},
		records: map[string]map[string]interface{}{},
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	db := fmt.Sprintf("test_incr_%d", time.Now().UnixNano())

	old := conf.Options
	conf.Options.Id = db
	conf.Options.LogLevel = "info"
	conf.Options.Spool = false
	conf.Options.SyncMode = utils.SyncModeAll
	conf.Options.IncrSyncParallel = false
	conf.Options.TargetType = utils.TargetTypeMongo
	conf.Options.TargetAddress = incrTestMongoURL()
	conf.Options.ConvertType = utils.ConvertMTypeChange
	conf.Options.QpsIncr = 1000
	conf.Options.QpsIncrBatchNum = 10
	conf.Options.IncreaseExecutorInsertOnDupUpdate = true
	conf.Options.IncreaseExecutorUpsert = true
	conf.Options.TargetMongoDBType = utils.TargetMongoDBTypeReplica
	assert.NoError(t, utils.InitSession("ak", "sk", "", "us-east-1", srv.URL, 1, 5000))

	cleanup := func() {
		srv.Close()
		conf.Options = old
	}
	return f, srv.URL, cleanup
}

func newTestShard(table string) *utils.ShardNode {
	return &utils.ShardNode{
		Shard: &dynamodbstreams.Shard{
			ShardId: aws.String(fsShardID),
		},
		ShardArn: streamARN(),
		Table:    table,
	}
}

func newDispatcherForTest(ckpt checkpoint.Writer, table string) *Dispatcher {
	// Build a streams client against the fake server configured by setupIncrEnv.
	streams, err := utils.CreateDynamoStreamSession("info")
	if err != nil {
		panic(err)
	}
	shard := newTestShard(table)
	metric := new(utils.ReplicationMetric)
	conv := protocol.NewConverter(conf.Options.ConvertType)
	return &Dispatcher{
		id:                  0,
		shard:               shard,
		dynamoStreamSession: streams,
		batchChan:           make(chan *dynamodbstreams.Record, 10),
		executorChan:        make(chan *ExecuteNode, 10),
		converter:           conv,
		ns:                  utils.NS{Database: conf.Options.Id, Collection: table},
		unitTestStr:         "ut",
		metric:              metric,
		ckptWriter:          ckpt,
	}
}

func newTestWriter(t *testing.T, table string) writer.Writer {
	t.Helper()
	w := writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress,
		utils.NS{Database: conf.Options.Id, Collection: table}, conf.Options.LogLevel)
	if w == nil {
		t.Fatal("writer is nil")
	}
	return w
}

func newTestQos() *qps.Qos {
	q := qps.StartQoS(100)
	for i := 0; i < 100; i++ {
		select {
		case q.Bucket <- struct{}{}:
		default:
		}
	}
	return q
}

// A closed shard with no records still runs the executor. Wait for it to
// finish before the next subtest replaces the checkpoint.
type emptyStreamTarget struct {
	writer.Writer
	done chan struct{}
}

func (w emptyStreamTarget) Close() { close(w.done) }

func TestDispatcherRunIteratorSelection(t *testing.T) {
	f, _, cleanup := setupIncrEnv(t)
	w := checkpoint.NewFileWriter(t.TempDir())
	defer cleanup()
	arn := streamARN()
	f.shards[arn] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}

	makeCkpt := func(itType, status, saved string) {
		assert.NoError(t, w.DropAll())
		assert.NoError(t, w.UpdateStatus(checkpoint.CheckpointStatusValueIncrSync))
		assert.NoError(t, w.Insert(&checkpoint.Checkpoint{
			ShardId:        fsShardID,
			SequenceNumber: fsSeq,
			Status:         status,
			IteratorType:   itType,
			ShardIt:        saved,
		}, fsTable))
	}

	cases := []struct {
		name, itType, saved, want string
	}{
		{"initial shard boundary", checkpoint.IteratorTypeTrimHorizon, "", "AT_SEQUENCE_NUMBER"},
		{"latest initial record", checkpoint.IteratorTypeLatest, checkpoint.InitShardIt, "AT_SEQUENCE_NUMBER"},
		{"ignore uncommitted iterator", checkpoint.IteratorTypeLatest, "saved-it", "AT_SEQUENCE_NUMBER"},
		{"resume after committed sequence", checkpoint.IteratorTypeAtSequence, "", "AFTER_SEQUENCE_NUMBER"},
		{"explicit after sequence", checkpoint.IteratorTypeAfterSequence, "", "AFTER_SEQUENCE_NUMBER"},
	}

	// A stale in-memory iterator must not bypass a persisted position.
	checkpoint.GlobalShardIteratorMap.Set(fsShardID, "preset-it")
	defer checkpoint.GlobalShardIteratorMap.Delete(fsShardID)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			makeCkpt(tc.itType, checkpoint.StatusInProcessing, tc.saved)
			f.mu.Lock()
			f.getRecordsArgs = nil
			f.shardIters = nil
			f.mu.Unlock()
			d := newDispatcherForTest(w, fsTable)
			done := make(chan struct{})
			d.targetWriter = emptyStreamTarget{done: done}
			d.Run()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("dispatcher did not finish")
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			assert.Equal(t, []string{fsShardID + "|" + tc.want + "|" + fsSeq}, f.shardIters)
			assert.Equal(t, []string{"it-" + fsShardID + "-" + tc.want}, f.getRecordsArgs)
		})
	}
}

func TestDispatcherRunProcessesRecord(t *testing.T) {
	f, _, cleanup := setupIncrEnv(t)
	w := checkpoint.NewFileWriter(t.TempDir())
	defer cleanup()
	arn := streamARN()
	f.shards[arn] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}
	f.records["it-"+fsShardID+"-AT_SEQUENCE_NUMBER"] = map[string]interface{}{
		"Records": []map[string]interface{}{
			{
				"eventID":   "1",
				"eventName": "INSERT",
				"dynamodb": map[string]interface{}{
					"SequenceNumber": fsNextSeq,
					"Keys": map[string]interface{}{
						"id": map[string]interface{}{"S": "1"},
					},
					"NewImage": map[string]interface{}{
						"id":   map[string]interface{}{"S": "1"},
						"name": map[string]interface{}{"S": "alice"},
					},
				},
			},
		},
	}
	assert.NoError(t, w.DropAll())
	assert.NoError(t, w.UpdateStatus(checkpoint.CheckpointStatusValueIncrSync))
	assert.NoError(t, w.Insert(&checkpoint.Checkpoint{
		ShardId:        fsShardID,
		SequenceNumber: fsSeq,
		Status:         checkpoint.StatusInProcessing,
		IteratorType:   checkpoint.IteratorTypeTrimHorizon,
	}, fsTable))

	conn, err := utils.NewMongoCommunityConn(incrTestMongoURL(), utils.ConnectModePrimary, true)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	defer conn.Client.Database(conf.Options.Id).Drop(context.Background())

	d := newDispatcherForTest(w, fsTable)
	d.targetWriter = newTestWriter(t, fsTable)
	// Run owns both the batcher and executor.
	d.Run()

	// wait for executor to finish writing and mark checkpoint done
	deadline := time.Now().Add(8 * time.Second)
	var status string
	for time.Now().Before(deadline) {
		ck, err := w.Query(fsShardID, fsTable)
		if err == nil && ck.Status == checkpoint.StatusDone {
			assert.Equal(t, fsNextSeq, ck.SequenceNumber)
			assert.Equal(t, checkpoint.IteratorTypeAtSequence, ck.IteratorType)
			status = ck.Status
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	assert.Equal(t, checkpoint.StatusDone, status)

	var out bson2.M
	err = conn.Client.Database(conf.Options.Id).Collection(fsTable).FindOne(context.Background(), bson2.M{"id": "1"}).Decode(&out)
	assert.NoError(t, err)
	assert.Equal(t, "alice", out["name"])
}

func TestRestAPIMetric(t *testing.T) {
	// pick a free port
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()

	w := checkpoint.NewFileWriter(t.TempDir())
	assert.NoError(t, w.Insert(&checkpoint.Checkpoint{
		ShardId:         "s1",
		Status:          checkpoint.StatusInProcessing,
		SequenceNumber:  "100",
		UpdateDate:      "now",
		ApproximateTime: "approx",
	}, "tbl"))
	oldWriter, oldMetric := ckptWriterG, replMetric
	metric := new(utils.ReplicationMetric)
	ckptWriterG = w
	replMetric = metric
	replMetric.AddGet(2)
	replMetric.AddSuccess(3)
	replMetric.AddCheckpoint(1)
	defer func() {
		metric.Close()
		ckptWriterG, replMetric = oldWriter, oldMetric
	}()

	utils.IncrSyncInitHttpApi(port)
	RestAPI()
	go utils.IncrSyncHttpApi.Listen()
	url := fmt.Sprintf("http://127.0.0.1:%d/metric", port)
	var resp *http.Response
	for i := 0; i < 30; i++ {
		resp, err = http.Get(url)
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("GET metric: %v", err)
	}
	body, _ := ioutil.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, 200, resp.StatusCode)
	assert.Contains(t, string(body), `"records_get":2`)
	assert.Contains(t, string(body), `"records_write":3`)
	assert.Contains(t, string(body), `"s1"`)

	// error branch: ExtractCheckpoint fails
	ckptWriterG = errCheckpointWriter{}
	resp, err = http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	body, _ = ioutil.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Contains(t, string(body), `"error"`)
}

type errCheckpointWriter struct{}

func (errCheckpointWriter) FindStatus() (string, error) { return "", fmt.Errorf("err") }
func (errCheckpointWriter) UpdateStatus(string) error   { return fmt.Errorf("err") }
func (errCheckpointWriter) ExtractCheckpoint() (map[string]map[string]*checkpoint.Checkpoint, error) {
	return nil, fmt.Errorf("extract failed")
}
func (errCheckpointWriter) ExtractSingleCheckpoint(string) (map[string]*checkpoint.Checkpoint, error) {
	return nil, fmt.Errorf("err")
}
func (errCheckpointWriter) Insert(*checkpoint.Checkpoint, string) error { return fmt.Errorf("err") }
func (errCheckpointWriter) Update(string, *checkpoint.Checkpoint, string) error {
	return fmt.Errorf("err")
}
func (errCheckpointWriter) UpdateWithSet(string, map[string]interface{}, string) error {
	return fmt.Errorf("err")
}
func (errCheckpointWriter) Query(string, string) (*checkpoint.Checkpoint, error) {
	return nil, fmt.Errorf("err")
}
func (errCheckpointWriter) IncrCacheFileInsert(string, string, string, string, string) error {
	return fmt.Errorf("err")
}
func (errCheckpointWriter) DropAll() error { return fmt.Errorf("err") }

func TestFetcherRunOnce(t *testing.T) {
	GlobalFetcherLock.Lock()
	oldFlag, hadFlag := GlobalFetcherMoreFlag[fsTable]
	delete(GlobalFetcherMoreFlag, fsTable)
	GlobalFetcherLock.Unlock()
	defer func() {
		GlobalFetcherLock.Lock()
		if hadFlag {
			GlobalFetcherMoreFlag[fsTable] = oldFlag
		} else {
			delete(GlobalFetcherMoreFlag, fsTable)
		}
		GlobalFetcherLock.Unlock()
	}()

	f, _, cleanup := setupIncrEnv(t)
	defer cleanup()
	arn := streamARN()
	f.shards[arn] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}

	dir := t.TempDir()
	w := checkpoint.NewFileWriter(dir)
	assert.NoError(t, ioutil.WriteFile(filepath.Join(dir, fsTable), []byte{}, 0644))

	stream := &dynamodbstreams.Stream{
		StreamArn: aws.String(arn),
		TableName: aws.String(fsTable),
	}

	// no existing checkpoint -> inserts prepare checkpoint and dispatches the shard
	shardChan := make(chan *utils.ShardNode, 10)
	fetcherMetric := new(utils.ReplicationMetric)
	defer fetcherMetric.Close()
	fetcher := NewFetcher(fsTable, stream, shardChan, w, fetcherMetric)
	assert.NotNil(t, fetcher)
	md5Map := map[string]uint64{}
	tableEpoch := map[string]int{}
	importQps := newTestQos()
	defer importQps.Close()
	fetcher.runOnce(md5Map, tableEpoch, importQps)
	select {
	case node := <-shardChan:
		assert.Equal(t, fsShardID, *node.Shard.ShardId)
	case <-time.After(time.Second):
		t.Fatal("expected shard dispatch")
	}
	ckpts, err := w.ExtractSingleCheckpoint(fsTable)
	assert.NoError(t, err)
	if assert.Contains(t, ckpts, fsShardID) {
		assert.Equal(t, checkpoint.StatusPrepareProcess, ckpts[fsShardID].Status)
		assert.Equal(t, checkpoint.IteratorTypeTrimHorizon, ckpts[fsShardID].IteratorType)
		assert.Equal(t, fsStart, ckpts[fsShardID].SequenceNumber)
	}

	// same md5 and epoch -> early return without dispatch
	fetcher.runOnce(md5Map, tableEpoch, importQps)
	select {
	case <-shardChan:
		t.Fatal("unexpected dispatch on unchanged shards")
	case <-time.After(200 * time.Millisecond):
	}

	// epoch advanced -> updates local epoch and falls through to re-dispatch
	GlobalFetcherLock.Lock()
	GlobalFetcherMoreFlag[fsTable]++
	GlobalFetcherLock.Unlock()
	fetcher.runOnce(md5Map, tableEpoch, importQps)
	select {
	case node := <-shardChan:
		assert.Equal(t, fsShardID, *node.Shard.ShardId)
	case <-time.After(time.Second):
		t.Fatal("expected dispatch after epoch advance")
	}
	// now epoch matches -> early return again
	fetcher.runOnce(md5Map, tableEpoch, importQps)
	select {
	case <-shardChan:
		t.Fatal("unexpected dispatch after epoch synced")
	case <-time.After(200 * time.Millisecond):
	}

	// existing checkpoint in done / wait-father / prepare states
	for _, st := range []string{checkpoint.StatusDone, checkpoint.StatusWaitFather, checkpoint.StatusPrepareProcess, checkpoint.StatusInProcessing, checkpoint.StatusNotProcess} {
		w2 := checkpoint.NewFileWriter(t.TempDir())
		assert.NoError(t, w2.Insert(&checkpoint.Checkpoint{
			ShardId:        fsShardID,
			Status:         st,
			IteratorType:   checkpoint.IteratorTypeAtSequence,
			SequenceNumber: "50",
		}, fsTable))
		ch := make(chan *utils.ShardNode, 10)
		m2 := new(utils.ReplicationMetric)
		f2 := NewFetcher(fsTable, stream, ch, w2, m2)
		q2 := newTestQos()
		f2.runOnce(map[string]uint64{}, map[string]int{}, q2)
		q2.Close()
		m2.Close()
		select {
		case node := <-ch:
			assert.Equal(t, fsShardID, *node.Shard.ShardId)
			ck, _ := w2.Query(fsShardID, fsTable)
			if st == checkpoint.StatusInProcessing {
				assert.Equal(t, checkpoint.StatusInProcessing, ck.Status)
			} else {
				assert.Equal(t, checkpoint.StatusPrepareProcess, ck.Status)
			}
		case <-time.After(200 * time.Millisecond):
			assert.Equal(t, checkpoint.StatusDone, st)
		}
	}
}

// With journaling the fetcher can capture a child's records while its
// parent is still running. Without a journal only the parent is dispatched.
func TestFetcherParentCapture(t *testing.T) {
	f, _, cleanup := setupIncrEnv(t)
	defer cleanup()
	arn := streamARN()
	childID := "shardId-000000000000000000000002"
	child := shardJSON(childID, fsNextSeq)
	child["ParentShardId"] = fsShardID
	f.shards[arn] = []map[string]interface{}{child, shardJSON(fsShardID, fsStart)}
	stream := &dynamodbstreams.Stream{StreamArn: aws.String(arn), TableName: aws.String(fsTable)}
	for _, spool := range []bool{false, true} {
		t.Run(fmt.Sprintf("spool=%t", spool), func(t *testing.T) {
			conf.Options.Spool = spool
			w := checkpoint.NewFileWriter(t.TempDir())
			if err := w.Insert(&checkpoint.Checkpoint{ShardId: fsShardID, Status: checkpoint.StatusInProcessing, SequenceNumber: fsSeq, IteratorType: checkpoint.IteratorTypeAtSequence}, fsTable); err != nil {
				t.Fatal(err)
			}
			ch := make(chan *utils.ShardNode, 4)
			fetcher := NewFetcher(fsTable, stream, ch, w, new(utils.ReplicationMetric))
			q := newTestQos()
			defer q.Close()
			fetcher.runOnce(map[string]uint64{}, map[string]int{}, q)
			close(ch)
			var got []string
			for node := range ch {
				got = append(got, *node.Shard.ShardId)
			}
			expected := []string{fsShardID}
			if spool {
				expected = append(expected, childID)
			}
			assert.Equal(t, expected, got)
			rows, err := w.ExtractSingleCheckpoint(fsTable)
			if err != nil {
				t.Fatal(err)
			}
			assert.Equal(t, fsSeq, rows[fsShardID].SequenceNumber)
			if spool {
				if assert.Contains(t, rows, childID) {
					assert.Equal(t, fsShardID, rows[childID].FatherId)
					assert.Equal(t, fsNextSeq, rows[childID].SequenceNumber)
				}
			} else {
				assert.NotContains(t, rows, childID)
			}
		})
	}
}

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
		arn, _ := req["StreamArn"].(string)
		f.mu.Lock()
		shards := f.shards[arn]
		f.mu.Unlock()
		if shards == nil {
			shards = []map[string]interface{}{}
		}
		ok(map[string]interface{}{
			"StreamDescription": map[string]interface{}{
				"StreamArn":    arn,
				"TableName":    fsTable,
				"StreamStatus": "ENABLED",
				"Shards":       shards,
			},
		})
	case "GetShardIterator":
		sid, _ := req["ShardId"].(string)
		typ, _ := req["ShardIteratorType"].(string)
		f.mu.Lock()
		f.shardIters = append(f.shardIters, sid+"|"+typ)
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

var testFakeURL string

func setupIncrEnv(t *testing.T) (*isFakeStreams, string, func()) {
	t.Helper()
	conn, err := utils.NewMongoCommunityConn(incrTestMongoURL(), utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	conn.Close()

	f := &isFakeStreams{
		shards:  map[string][]map[string]interface{}{},
		records: map[string]map[string]interface{}{},
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	testFakeURL = srv.URL
	db := fmt.Sprintf("test_incr_%d", time.Now().UnixNano())

	old := conf.Options
	conf.Options.Id = db
	conf.Options.LogLevel = "info"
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
		c, err := utils.NewMongoCommunityConn(incrTestMongoURL(), utils.ConnectModePrimary, true)
		if err == nil {
			_ = c.Client.Database(db).Drop(context.Background())
			c.Close()
		}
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
	utils.InitSession("ak", "sk", "", "us-east-1", testFakeURL, 1, 5000)
	streams, err := utils.CreateDynamoStreamSession("info")
	if err != nil {
		panic(err)
	}
	shard := newTestShard(table)
	metric := utils.NewMetric(utils.TypeIncr, utils.METRIC_CKPT_TIMES|utils.METRIC_SUCCESS|utils.METRIC_TPS)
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
		name     string
		itType   string
		status   string
		saved    string
		wantIter string
	}{
		{"trim horizon", checkpoint.IteratorTypeTrimHorizon, checkpoint.StatusInProcessing, "", "it-" + fsShardID + "-TRIM_HORIZON"},
		{"latest init -> at sequence", checkpoint.IteratorTypeLatest, checkpoint.StatusInProcessing, checkpoint.InitShardIt, "it-" + fsShardID + "-AT_SEQUENCE_NUMBER"},
		{"latest saved iterator", checkpoint.IteratorTypeLatest, checkpoint.StatusInProcessing, "saved-it", "saved-it"},
		{"default after sequence", checkpoint.IteratorTypeAtSequence, checkpoint.StatusInProcessing, "", "it-" + fsShardID + "-AFTER_SEQUENCE_NUMBER"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			makeCkpt(tc.itType, tc.status, tc.saved)
			f.mu.Lock()
			f.getRecordsArgs = nil
			f.shardIters = nil
			f.mu.Unlock()
			d := newDispatcherForTest(w, fsTable)
			defer d.metric.Close()
			d.Run()
			f.mu.Lock()
			args := append([]string(nil), f.getRecordsArgs...)
			f.mu.Unlock()
			assert.Contains(t, args, tc.wantIter)
		})
	}

	// GlobalShardIteratorMap preset bypasses checkpoint query and GetShardIterator.
	makeCkpt(checkpoint.IteratorTypeTrimHorizon, checkpoint.StatusInProcessing, "")
	checkpoint.GlobalShardIteratorMap.Set(fsShardID, "preset-it")
	f.mu.Lock()
	f.getRecordsArgs = nil
	f.mu.Unlock()
	d := newDispatcherForTest(w, fsTable)
	defer d.metric.Close()
	d.Run()
	f.mu.Lock()
	args := append([]string(nil), f.getRecordsArgs...)
	f.mu.Unlock()
	assert.Contains(t, args, "preset-it")
}

func TestDispatcherRunProcessesRecord(t *testing.T) {
	f, _, cleanup := setupIncrEnv(t)
	w := checkpoint.NewFileWriter(t.TempDir())
	defer cleanup()
	arn := streamARN()
	f.shards[arn] = []map[string]interface{}{shardJSON(fsShardID, fsStart)}
	f.records["it-"+fsShardID+"-TRIM_HORIZON"] = map[string]interface{}{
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

	d := newDispatcherForTest(w, fsTable)
	defer d.metric.Close()
	d.targetWriter = newTestWriter(t, fsTable)
	go d.batcher()
	go d.executor()
	d.Run()

	// wait for executor to finish writing and mark checkpoint done
	deadline := time.Now().Add(8 * time.Second)
	var status string
	for time.Now().Before(deadline) {
		ck, err := w.Query(fsShardID, fsTable)
		if err == nil && ck.Status == checkpoint.StatusDone {
			status = ck.Status
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	assert.Equal(t, checkpoint.StatusDone, status)

	conn, err := utils.NewMongoCommunityConn(incrTestMongoURL(), utils.ConnectModePrimary, true)
	assert.NoError(t, err)
	defer conn.Close()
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
	metric := utils.NewMetric(utils.TypeIncr, utils.METRIC_CKPT_TIMES|utils.METRIC_SUCCESS|utils.METRIC_TPS)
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
	fetcherMetric := utils.NewMetric(utils.TypeIncr, utils.METRIC_SUCCESS)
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
		m2 := utils.NewMetric(utils.TypeIncr, utils.METRIC_SUCCESS)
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

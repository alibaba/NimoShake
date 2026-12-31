package full_sync

import (
	"context"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/protocol"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	bson2 "go.mongodb.org/mongo-driver/bson"
)

type fsTable struct {
	desc  map[string]interface{}
	items []map[string]interface{}
}

type fsFakeError struct {
	code    string
	message string
}

type fsFakeDynamo struct {
	mu                sync.Mutex
	tables            map[string]*fsTable
	calls             map[string]int
	listTablesErr     bool
	deleteTableErr    bool
	scanErr           bool
	describeFailAfter int
	scanFailures      map[int64][]fsFakeError
	scanCalls         map[int64]int
	onScan            func()
}

func (f *fsFakeDynamo) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := ioutil.ReadAll(r.Body)
	var req map[string]interface{}
	_ = json.Unmarshal(body, &req)
	target := r.Header.Get("X-Amz-Target")
	if i := strings.LastIndex(target, "."); i >= 0 {
		target = target[i+1:]
	}
	f.mu.Lock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[target]++
	callNum := f.calls[target]
	listTablesErr, deleteTableErr, scanErr := f.listTablesErr, f.deleteTableErr, f.scanErr
	describeFailAfter := f.describeFailAfter
	f.mu.Unlock()
	ok := func(v interface{}) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_ = json.NewEncoder(w).Encode(v)
	}
	fail := func(code, msg string) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"__type": code, "message": msg})
	}
	name, _ := req["TableName"].(string)
	f.mu.Lock()
	tbl := f.tables[name]
	f.mu.Unlock()
	if target == "ListTables" {
		if listTablesErr {
			fail("ValidationException", "list tables failed")
			return
		}
		names := make([]string, 0, len(f.tables))
		for n := range f.tables {
			names = append(names, n)
		}
		ok(map[string]interface{}{"TableNames": names})
		return
	}
	if tbl == nil {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(400)
		_ = json.NewEncoder(w).Encode(map[string]string{"__type": "ResourceNotFoundException", "message": "table not found"})
		return
	}
	switch target {
	case "DescribeTable":
		if describeFailAfter > 0 && callNum > describeFailAfter {
			fail("ResourceNotFoundException", "table not found")
			return
		}
		ok(map[string]interface{}{"Table": tbl.desc})
	case "Scan":
		if scanErr {
			fail("ValidationException", "scan failed")
			return
		}
		segment := int64(-1)
		if v, ok := req["Segment"].(float64); ok {
			segment = int64(v)
		}
		f.mu.Lock()
		var plan []fsFakeError
		idx := 0
		if f.scanFailures != nil {
			plan = f.scanFailures[segment]
			if f.scanCalls == nil {
				f.scanCalls = map[int64]int{}
			}
			idx = f.scanCalls[segment]
			f.scanCalls[segment]++
		}
		hook := f.onScan
		f.mu.Unlock()
		if idx < len(plan) {
			fail(plan[idx].code, plan[idx].message)
			return
		}
		if hook != nil {
			hook()
		}
		ok(map[string]interface{}{"Items": tbl.items, "Count": len(tbl.items), "ScannedCount": len(tbl.items)})
	case "UpdateTable":
		ok(map[string]interface{}{"TableDescription": tbl.desc})
	case "DeleteTable":
		if deleteTableErr {
			fail("ValidationException", "delete failed")
			return
		}
		f.mu.Lock()
		delete(f.tables, name)
		f.mu.Unlock()
		ok(map[string]interface{}{"TableDescription": tbl.desc})
	default:
		w.WriteHeader(400)
		_ = json.NewEncoder(w).Encode(map[string]string{"__type": "UnknownOperationException", "message": target})
	}
}

func fsTableDesc(name string, count int) map[string]interface{} {
	return map[string]interface{}{
		"TableName":   name,
		"TableStatus": "ACTIVE",
		"ItemCount":   count,
		"KeySchema": []map[string]interface{}{
			{"AttributeName": "id", "KeyType": "HASH"},
		},
		"AttributeDefinitions": []map[string]interface{}{
			{"AttributeName": "id", "AttributeType": "S"},
		},
	}
}

func fsMongoURL() string {
	if v := os.Getenv("NIMO_TEST_URL"); v != "" {
		return v
	}
	return "mongodb://127.0.0.1:27119"
}

func setupFullSyncEnv(t *testing.T) (*fsFakeDynamo, func()) {
	t.Helper()
	// Verify local mongo is reachable; tests need it for the writer.
	conn, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	conn.Close()

	f := &fsFakeDynamo{tables: map[string]*fsTable{}}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	db := fmt.Sprintf("test_fs_%d", time.Now().UnixNano())

	old := conf.Options
	conf.Options.Id = db
	conf.Options.LogLevel = "info"
	conf.Options.TargetType = utils.TargetTypeMongo
	conf.Options.TargetAddress = fsMongoURL()
	conf.Options.TargetMongoDBType = utils.TargetMongoDBTypeReplica
	conf.Options.TargetDBExist = ""
	conf.Options.ConvertType = utils.ConvertMTypeChange
	conf.Options.FullConcurrency = 1
	conf.Options.FullReadConcurrency = 1
	conf.Options.FullDocumentConcurrency = 1
	conf.Options.FullDocumentWriteBatch = 10
	conf.Options.FullDocumentParser = 1
	conf.Options.FullEnableIndexPrimary = true
	conf.Options.FullEnableIndexUser = true
	conf.Options.QpsFull = 1000
	conf.Options.QpsFullBatchNum = 100
	conf.Options.SyncSchemaOnly = false
	conf.Options.FullFilterExpression = ""
	assert.NoError(t, utils.InitSession("ak", "sk", "", "us-east-1", srv.URL, 1, 5000))

	cleanup := func() {
		srv.Close()
		c, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
		if err == nil {
			_ = c.Client.Database(db).Drop(context.Background())
			c.Close()
		}
		conf.Options = old
	}
	return f, cleanup
}

func mongoDocCount(t *testing.T, db, collection string) int64 {
	t.Helper()
	conn, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
	if err != nil {
		t.Fatalf("connect mongo: %v", err)
	}
	defer conn.Close()
	n, err := conn.Client.Database(db).Collection(collection).CountDocuments(context.Background(), bson2.M{})
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

func TestCheckTableExists(t *testing.T) {
	_, cleanup := setupFullSyncEnv(t)
	defer cleanup()

	w := writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress,
		utils.NS{Database: conf.Options.Id, Collection: "tbl"}, conf.Options.LogLevel)
	assert.NotNil(t, w)
	// create the collection directly via the driver
	c, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
	assert.NoError(t, err)
	defer c.Close()
	_, err = c.Client.Database(conf.Options.Id).Collection("tbl").InsertOne(context.Background(), bson2.M{"id": "1"})
	assert.NoError(t, err)

	// drop branch
	conf.Options.TargetDBExist = utils.TargetDBExistDrop
	assert.NoError(t, checkTableExists([]string{"tbl"}, w))
	assert.Equal(t, int64(0), mongoDocCount(t, conf.Options.Id, "tbl"))

	// rename branch
	_, err = c.Client.Database(conf.Options.Id).Collection("tbl").InsertOne(context.Background(), bson2.M{"id": "2"})
	assert.NoError(t, err)
	conf.Options.TargetDBExist = utils.TargetDBExistRename
	assert.NoError(t, checkTableExists([]string{"tbl"}, w))
	names, err := c.Client.Database(conf.Options.Id).ListCollectionNames(context.Background(), bson2.M{})
	assert.NoError(t, err)
	renamed := false
	for _, n := range names {
		if strings.HasPrefix(n, "tbl_") {
			renamed = true
		}
	}
	assert.True(t, renamed)

	// The default must reject an existing collection before stream setup and again before copying.
	conf.Options.TargetDBExist = ""
	_, err = c.Client.Database(conf.Options.Id).Collection("tbl").InsertOne(context.Background(), bson2.M{"id": "3"})
	assert.NoError(t, err)
	assert.NoError(t, CheckEmptyTarget([]string{"other"}, w))
	assert.Error(t, CheckEmptyTarget([]string{"tbl"}, w))
	assert.Error(t, checkTableExists([]string{"tbl"}, w))
	assert.Equal(t, int64(1), mongoDocCount(t, conf.Options.Id, "tbl"))
	assert.NoError(t, c.Client.Database(conf.Options.Id).Collection("tbl").FindOne(context.Background(), bson2.M{"id": "3"}).Err())
	w.Close()
}

func TestTableSyncerFullPipeline(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()

	table := "tbl"
	f.tables[table] = &fsTable{
		desc: fsTableDesc(table, 1),
		items: []map[string]interface{}{
			{
				"id":   map[string]interface{}{"S": "1"},
				"name": map[string]interface{}{"S": "alice"},
			},
		},
	}

	UT_TestDocumentSyncer = false
	metric := utils.NewCollectionMetric()
	ts := NewTableSyncer(0, table, metric)
	assert.NotNil(t, ts)
	assert.Contains(t, ts.String(), table)
	assert.Equal(t, uint64(1), ts.count())
	ts.Sync()
	ts.Close()

	assert.Equal(t, utils.StatusFinish, metric.CollectionStatus)
	assert.Equal(t, uint64(1), metric.FinishCount)
	assert.Equal(t, int64(1), mongoDocCount(t, conf.Options.Id, table))

	// parser can also be driven directly with a closed input channel
	parsed := make(chan interface{}, 2)
	ts.fetcherChan = make(chan *dynamodb.ScanOutput, 1)
	ts.parserChan = parsed
	ts.converter = protocol.NewConverter(utils.ConvertMTypeChange)
	go ts.parser(0)
	ts.fetcherChan <- &dynamodb.ScanOutput{
		Items: []map[string]*dynamodb.AttributeValue{
			{"id": {S: aws.String("9")}},
		},
	}
	close(ts.fetcherChan)
	select {
	case v := <-parsed:
		assert.Equal(t, "9", v.(protocol.RawData).Data.(map[string]interface{})["id"])
	case <-time.After(2 * time.Second):
		t.Fatal("parser did not emit")
	}
}

func TestTableSyncerNewAndFetcher(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()

	table := "tbl2"
	f.tables[table] = &fsTable{
		desc: fsTableDesc(table, 2),
		items: []map[string]interface{}{
			{"id": map[string]interface{}{"S": "a"}},
			{"id": map[string]interface{}{"S": "b"}},
		},
	}
	metric := utils.NewCollectionMetric()
	ts := NewTableSyncer(0, table, metric)
	assert.NotNil(t, ts)
	ts.fetcherChan = make(chan *dynamodb.ScanOutput, 2)
	ts.parserChan = make(chan interface{}, 2)
	ts.fetcher()
	out := <-ts.fetcherChan
	assert.Equal(t, int64(2), *out.Count)
	_, stillOpen := <-ts.fetcherChan
	assert.False(t, stillOpen)
}

func TestFullSyncStartAndProgress(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()

	table := "tbl3"
	f.tables[table] = &fsTable{
		desc: fsTableDesc(table, 1),
		items: []map[string]interface{}{
			{
				"id":   map[string]interface{}{"S": "1"},
				"name": map[string]interface{}{"S": "alice"},
			},
		},
	}
	dynamo, err := utils.CreateDynamoSession("info")
	assert.NoError(t, err)
	w := writer.NewWriter(conf.Options.TargetType, conf.Options.TargetAddress,
		utils.NS{Database: conf.Options.Id, Collection: table}, conf.Options.LogLevel)
	assert.NotNil(t, w)

	Start(dynamo, w)
	assert.Equal(t, int64(1), mongoDocCount(t, conf.Options.Id, table))
	w.Close()

	// REST API /progress
	l, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	utils.FullSyncInitHttpApi(port)
	RestAPI()
	go utils.FullSyncHttpApi.Listen()
	var body []byte
	url := fmt.Sprintf("http://127.0.0.1:%d/progress", port)
	for i := 0; i < 30; i++ {
		resp, err := http.Get(url)
		if err == nil {
			body, _ = ioutil.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == 200 {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	assert.Contains(t, string(body), "total_collection_number")
	assert.Contains(t, string(body), "collection_metric")
}

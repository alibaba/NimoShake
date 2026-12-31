package full_sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/ioutil"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/filter"
	"nimo-shake/protocol"
	"nimo-shake/writer"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

const fsInvalidMongoURL = "bad://invalid"

type fsStubWriter struct {
	session    interface{}
	createErr  error
	bulkErr    error
	closeCount int
	batches    [][]interface{}
}

func (w *fsStubWriter) CreateTable(*dynamodb.TableDescription) error { return w.createErr }
func (w *fsStubWriter) PassTableDesc(*dynamodb.TableDescription)     {}
func (w *fsStubWriter) DropTable() error                             { return nil }
func (w *fsStubWriter) WriteBulk(input []interface{}) error {
	w.batches = append(w.batches, input)
	return w.bulkErr
}
func (w *fsStubWriter) Insert([]interface{}, []interface{}) error { return nil }
func (w *fsStubWriter) Delete([]interface{}) error                { return nil }
func (w *fsStubWriter) Update([]interface{}, []interface{}) error { return nil }
func (w *fsStubWriter) Close()                                    { w.closeCount++ }
func (w *fsStubWriter) GetSession() interface{}                   { return w.session }

func fsRecover(fn func()) (recovered interface{}) {
	defer func() { recovered = recover() }()
	fn()
	return nil
}

func TestTableSyncerFetcherFilter(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()

	table := "tbl_filter"
	f.tables[table] = &fsTable{
		desc: fsTableDesc(table, 2),
		items: []map[string]interface{}{
			{"id": map[string]interface{}{"S": "1"}},
			{"id": map[string]interface{}{"S": "2"}},
		},
	}
	conf.Options.FullFilterExpression = "id <> :skip"
	conf.Options.FullFilterAttributeValues = "skip```S```0"

	ts := NewTableSyncer(0, table, utils.NewCollectionMetric())
	assert.NotNil(t, ts)
	ts.fetcherChan = make(chan *dynamodb.ScanOutput, 2)
	ts.parserChan = make(chan interface{}, 2)
	ts.fetcher()

	out := <-ts.fetcherChan
	assert.Equal(t, int64(2), *out.Count)
	_, stillOpen := <-ts.fetcherChan
	assert.False(t, stillOpen)
}

func TestTableSyncerFetcherRetryableErrors(t *testing.T) {
	f := &fsFakeDynamo{tables: map[string]*fsTable{}}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	old := conf.Options
	t.Cleanup(func() { conf.Options = old })
	conf.Options.Id = "test_fs_retry"
	conf.Options.LogLevel = "info"
	conf.Options.TargetType = utils.TargetTypeMongo
	conf.Options.ConvertType = utils.ConvertMTypeChange
	conf.Options.FullReadConcurrency = 3
	conf.Options.FullDocumentWriteBatch = 10
	conf.Options.QpsFull = 1000
	conf.Options.QpsFullBatchNum = 100
	conf.Options.FullFilterExpression = ""
	assert.NoError(t, utils.InitSession("ak", "sk", "", "us-east-1", srv.URL, 0, 5000))

	table := "tbl_retry"
	f.tables[table] = &fsTable{
		desc: fsTableDesc(table, 1),
		items: []map[string]interface{}{
			{"id": map[string]interface{}{"S": "1"}},
		},
	}

	ts := NewTableSyncer(0, table, utils.NewCollectionMetric())
	assert.NotNil(t, ts)
	f.mu.Lock()
	f.scanFailures = map[int64][]fsFakeError{
		0: {{code: dynamodb.ErrCodeProvisionedThroughputExceededException, message: "throttled"}},
		1: {{code: "SerializationError", message: "decode failed"}},
		2: {{code: "ReadError", message: "read failed"}},
	}
	f.scanCalls = map[int64]int{}
	f.mu.Unlock()

	ts.fetcherChan = make(chan *dynamodb.ScanOutput, 8)
	ts.parserChan = make(chan interface{}, 8)
	ts.fetcher()

	count := 0
	for range ts.fetcherChan {
		count++
	}
	assert.Equal(t, 3, count)
}

func TestTableSyncerSyncCrashBranches(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()

	table := "tbl_sync_err"
	f.tables[table] = &fsTable{desc: fsTableDesc(table, 1)}
	ts := NewTableSyncer(0, table, utils.NewCollectionMetric())
	assert.NotNil(t, ts)

	conf.Options.TargetAddress = fsInvalidMongoURL
	recovered := fsRecover(func() { ts.Sync() })
	assert.Contains(t, fmt.Sprint(recovered), "create writer failed")
	conf.Options.TargetAddress = fsMongoURL()

	// More than two key schema entries makes the writer reject CreateTable.
	ts.sourceTableDescribe.KeySchema = []*dynamodb.KeySchemaElement{
		{AttributeName: aws.String("id"), KeyType: aws.String("HASH")},
		{AttributeName: aws.String("sk"), KeyType: aws.String("RANGE")},
		{AttributeName: aws.String("extra"), KeyType: aws.String("RANGE")},
	}
	ts.sourceTableDescribe.AttributeDefinitions = []*dynamodb.AttributeDefinition{
		{AttributeName: aws.String("id"), AttributeType: aws.String("S")},
		{AttributeName: aws.String("sk"), AttributeType: aws.String("S")},
		{AttributeName: aws.String("extra"), AttributeType: aws.String("S")},
	}
	recovered = fsRecover(func() { ts.Sync() })
	assert.Contains(t, fmt.Sprint(recovered), "create table failed")
	ts.Close()
}

func TestTableSyncerParserConversionCrash(t *testing.T) {
	_, cleanup := setupFullSyncEnv(t)
	defer cleanup()

	ts := &tableSyncer{
		id:          0,
		ns:          utils.NS{Database: conf.Options.Id, Collection: "tbl"},
		converter:   protocol.NewConverter(utils.ConvertMTypeChange),
		fetcherChan: make(chan *dynamodb.ScanOutput, 1),
		parserChan:  make(chan interface{}, 1),
	}
	ts.fetcherChan <- &dynamodb.ScanOutput{
		Items: []map[string]*dynamodb.AttributeValue{{"bad": {}}},
	}
	close(ts.fetcherChan)

	recovered := fsRecover(func() { ts.parser(0) })
	assert.Contains(t, fmt.Sprint(recovered), "conversion failed")
}

func TestDocumentSyncerCoverage(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.FullDocumentWriteBatch = 10
	conf.Options.TargetType = utils.TargetTypeMongo
	conf.Options.TargetAddress = fsInvalidMongoURL

	recovered := fsRecover(func() {
		NewDocumentSyncer(0, "tbl", 0, make(chan interface{}), nil, utils.NewCollectionMetric())
	})
	assert.Contains(t, fmt.Sprint(recovered), "create writer failed")

	stub := &fsStubWriter{}
	ds := &documentSyncer{
		tableSyncerId:    0,
		id:               1,
		ns:               utils.NS{Database: "db", Collection: "tbl"},
		writer:           stub,
		collectionMetric: utils.NewCollectionMetric(),
	}
	ds.Close()
	assert.Equal(t, 1, stub.closeCount)
	assert.NoError(t, ds.write(nil))
	assert.Contains(t, ds.String(), "tbl")

	oldUT := UT_TestDocumentSyncer
	UT_TestDocumentSyncer = false
	defer func() { UT_TestDocumentSyncer = oldUT }()

	recording := &fsStubWriter{}
	input := make(chan interface{}, 4)
	input <- map[string]*dynamodb.AttributeValue{"id": {S: aws.String("1")}}
	close(input)
	ds.inputChan = input
	ds.writer = recording
	ds.Run()
	if assert.Len(t, recording.batches, 1) {
		assert.Len(t, recording.batches[0], 1)
	}
	assert.Equal(t, uint64(1), ds.collectionMetric.FinishCount)

	failInput := make(chan interface{}, 1)
	failInput <- map[string]*dynamodb.AttributeValue{"id": {S: aws.String("2")}}
	close(failInput)
	failing := &documentSyncer{
		tableSyncerId:    0,
		id:               2,
		ns:               utils.NS{Database: "db", Collection: "tbl"},
		inputChan:        failInput,
		writer:           &fsStubWriter{bulkErr: errors.New("write boom")},
		collectionMetric: utils.NewCollectionMetric(),
	}
	recovered = fsRecover(func() { failing.Run() })
	assert.Contains(t, fmt.Sprint(recovered), "write data failed")
}

func TestStartCrashBranches(t *testing.T) {
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	f.tables["tbl1"] = &fsTable{desc: fsTableDesc("tbl1", 1)}
	dynamo, err := utils.CreateDynamoSession("info")
	assert.NoError(t, err)

	f.listTablesErr = true
	recovered := fsRecover(func() { Start(dynamo, nil) })
	assert.Contains(t, fmt.Sprint(recovered), "fetch table list failed")
	f.listTablesErr = false

	filter.Init("missing", "")
	recovered = fsRecover(func() { Start(dynamo, nil) })
	assert.Contains(t, fmt.Sprint(recovered), "select source tables")
	filter.Init("", "")

	conn, err := utils.NewMongoCommunityConn(fsMongoURL(), utils.ConnectModePrimary, true)
	assert.NoError(t, err)
	client := conn.Client
	assert.NoError(t, client.Disconnect(context.Background()))
	w := &fsStubWriter{session: client}
	recovered = fsRecover(func() { Start(dynamo, w) })
	assert.Contains(t, fmt.Sprint(recovered), "check table exists failed")
}

func TestCheckTableExistsMongoErrors(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.Id = "testdb"
	conf.Options.TargetType = utils.TargetTypeMongo
	conf.Options.LogLevel = "info"

	for _, tc := range []struct {
		name  string
		exist string
		want  string
	}{
		{"drop", utils.TargetDBExistDrop, "drop target collection"},
		{"rename", utils.TargetDBExistRename, "rename target collection"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
			mt.Run("error propagates", func(mt *mtest.T) {
				conf.Options.TargetDBExist = tc.exist
				listResp := mtest.CreateCursorResponse(0, "testdb.$cmd.listCollections", mtest.FirstBatch,
					bson.D{{Key: "name", Value: "tbl1"}})
				cmdErr := mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 13, Message: "denied"})
				mt.AddMockResponses(listResp, cmdErr)
				w := &fsStubWriter{session: mt.Client}
				err := checkTableExists([]string{"tbl1"}, w)
				assert.Error(t, err)
				if err != nil {
					assert.Contains(t, err.Error(), tc.want)
				}
			})
		})
	}
}

func fsSetProxyAWSEnv(t *testing.T) {
	t.Helper()
	for _, kv := range [][2]string{{"AWS_ACCESS_KEY_ID", "ak"}, {"AWS_SECRET_ACCESS_KEY", "sk"}, {"AWS_EC2_METADATA_DISABLED", "true"}} {
		key, value := kv[0], kv[1]
		old, had := os.LookupEnv(key)
		assert.NoError(t, os.Setenv(key, value))
		if had {
			t.Cleanup(func() { _ = os.Setenv(key, old) })
		} else {
			t.Cleanup(func() { _ = os.Unsetenv(key) })
		}
	}
}

func TestCheckTableExistsProxyErrors(t *testing.T) {
	fsSetProxyAWSEnv(t)
	f, cleanup := setupFullSyncEnv(t)
	defer cleanup()
	f.tables["tbl1"] = &fsTable{desc: fsTableDesc("tbl1", 0)}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()

	old := conf.Options.TargetType
	defer func() { conf.Options.TargetType = old }()
	conf.Options.TargetType = utils.TargetTypeAliyunDynamoProxy
	w := writer.NewDynamoProxyWriter("proxy", srv.URL, utils.NS{Database: conf.Options.Id, Collection: "tbl1"}, "info")
	assert.NotNil(t, w)

	f.listTablesErr = true
	conf.Options.TargetDBExist = ""
	err := checkTableExists([]string{"tbl1"}, w)
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "list table failed")
	}
	f.listTablesErr = false

	conf.Options.TargetDBExist = utils.TargetDBExistDrop
	f.deleteTableErr = true
	err = checkTableExists([]string{"tbl1"}, w)
	assert.Error(t, err)
	if err != nil {
		assert.Contains(t, err.Error(), "drop target collection")
	}
	f.deleteTableErr = false
}

func TestRestAPIProgressStates(t *testing.T) {
	metricNsMapLock.Lock()
	oldMap := metricNsMap
	metricNsMap = make(map[string]*utils.CollectionMetric)
	metricNsMapLock.Unlock()
	defer func() {
		metricNsMapLock.Lock()
		metricNsMap = oldMap
		metricNsMapLock.Unlock()
	}()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	utils.FullSyncInitHttpApi(port)
	RestAPI()
	go utils.FullSyncHttpApi.Listen()

	url := fmt.Sprintf("http://127.0.0.1:%d/progress", port)
	get := func() (map[string]interface{}, []byte) {
		for i := 0; i < 50; i++ {
			resp, err := http.Get(url)
			if err == nil {
				body, _ := ioutil.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					var out map[string]interface{}
					_ = json.Unmarshal(body, &out)
					return out, body
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		return nil, nil
	}

	out, _ := get()
	if assert.NotNil(t, out) {
		assert.Equal(t, "-%", out["progress"])
		assert.Equal(t, float64(0), out["total_collection_number"])
	}

	wait := utils.NewCollectionMetric()
	processing := utils.NewCollectionMetric()
	processing.CollectionStatus = utils.StatusProcessing
	processing.TotalCount = 10
	processing.FinishCount = 5
	finished := utils.NewCollectionMetric()
	finished.CollectionStatus = utils.StatusFinish
	finished.TotalCount = 2
	finished.FinishCount = 2
	metricNsMapLock.Lock()
	metricNsMap["ns1"] = wait
	metricNsMap["ns2"] = processing
	metricNsMap["ns3"] = finished
	metricNsMapLock.Unlock()

	out, body := get()
	if assert.NotNil(t, out) {
		assert.Equal(t, float64(3), out["total_collection_number"])
		assert.Equal(t, float64(1), out["wait_collection_number"])
		assert.Equal(t, float64(1), out["processing_collection_number"])
		assert.Equal(t, float64(1), out["finished_collection_number"])
		assert.Equal(t, "33.33%", out["progress"])
		assert.Contains(t, string(body), "collection_metric")
	}
}

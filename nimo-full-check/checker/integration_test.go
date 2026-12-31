package checker

import (
	"context"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	conf "nimo-full-check/configure"
	shakeUtils "nimo-shake/common"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
)

type fcTable struct {
	items       []map[string]interface{}
	desc        map[string]interface{}
	paginate    bool
	scanErr     bool
	scanRaw     map[string]interface{}
	getErr      bool
	describeErr bool
	callsGet    int
	callsScan   int
}

type fcFakeDynamo struct {
	mu       sync.Mutex
	tables   map[string]*fcTable
	listErr  bool
	calls    map[string]int
	getItems []map[string]interface{}
}

func (f *fcFakeDynamo) serve(w http.ResponseWriter, r *http.Request) {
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
	f.mu.Unlock()

	fail := func(code, msg string) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(400)
		_ = json.NewEncoder(w).Encode(map[string]string{"__type": code, "message": msg})
	}
	ok := func(v interface{}) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_ = json.NewEncoder(w).Encode(v)
	}
	name, _ := req["TableName"].(string)

	switch target {
	case "ListTables":
		if f.listErr {
			fail("InternalServerError", "list failed")
			return
		}
		f.mu.Lock()
		names := make([]string, 0, len(f.tables))
		for n := range f.tables {
			names = append(names, n)
		}
		f.mu.Unlock()
		sort.Strings(names)
		ok(map[string]interface{}{"TableNames": names})
	case "DescribeTable":
		f.mu.Lock()
		tbl := f.tables[name]
		f.mu.Unlock()
		if tbl == nil || tbl.describeErr {
			fail("ResourceNotFoundException", "table not found")
			return
		}
		ok(map[string]interface{}{"Table": tbl.desc})
	case "Scan":
		f.mu.Lock()
		tbl := f.tables[name]
		f.mu.Unlock()
		if tbl == nil || tbl.scanErr {
			fail("ResourceNotFoundException", "scan failed")
			return
		}
		tbl.callsScan++
		if tbl.scanRaw != nil {
			ok(tbl.scanRaw)
			return
		}
		if tbl.paginate && len(tbl.items) > 1 {
			start, has := req["ExclusiveStartKey"]
			if !has || start == nil {
				ok(map[string]interface{}{
					"Items":            tbl.items[:1],
					"Count":            1,
					"ScannedCount":     1,
					"LastEvaluatedKey": map[string]interface{}{"idx": map[string]interface{}{"N": "1"}},
				})
				return
			}
			ok(map[string]interface{}{
				"Items":        tbl.items[1:],
				"Count":        len(tbl.items) - 1,
				"ScannedCount": len(tbl.items) - 1,
			})
			return
		}
		ok(map[string]interface{}{"Items": tbl.items, "Count": len(tbl.items), "ScannedCount": len(tbl.items)})
	case "GetItem":
		f.mu.Lock()
		tbl := f.tables[name]
		f.mu.Unlock()
		if tbl == nil || tbl.getErr {
			fail("ResourceNotFoundException", "get failed")
			return
		}
		tbl.callsGet++
		key, _ := req["Key"].(map[string]interface{})
		for _, item := range tbl.items {
			match := true
			for k, kv := range key {
				if !jsonEqual(kv, item[k]) {
					match = false
					break
				}
			}
			if match {
				f.mu.Lock()
				f.getItems = append(f.getItems, item)
				f.mu.Unlock()
				ok(map[string]interface{}{"Item": item})
				return
			}
		}
		ok(map[string]interface{}{})
	default:
		fail("UnknownOperationException", "unknown "+target)
	}
}

func jsonEqual(a, b interface{}) bool {
	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	return string(ab) == string(bb)
}

func newTable(name string, items []map[string]interface{}) *fcTable {
	return &fcTable{
		items: items,
		desc: map[string]interface{}{
			"TableName":   name,
			"TableStatus": "ACTIVE",
			"ItemCount":   len(items),
			"KeySchema": []map[string]interface{}{
				{"AttributeName": "id", "KeyType": "HASH"},
			},
			"AttributeDefinitions": []map[string]interface{}{
				{"AttributeName": "id", "AttributeType": "S"},
			},
		},
	}
}

func newDynamoClient(t *testing.T, f *fcFakeDynamo) (*dynamodb.DynamoDB, func()) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	sess, err := session.NewSession(&aws.Config{
		Region:      aws.String("us-east-1"),
		Credentials: credentials.NewStaticCredentials("ak", "sk", ""),
		Endpoint:    aws.String(srv.URL),
		DisableSSL:  aws.Bool(true),
	})
	if err != nil {
		srv.Close()
		t.Fatalf("session: %v", err)
	}
	return dynamodb.New(sess), srv.Close
}

func testMongoURL() string {
	if v := os.Getenv("NIMO_TEST_URL"); v != "" {
		return v
	}
	return "mongodb://127.0.0.1:27119"
}

func setupCheckerEnv(t *testing.T) (*fcFakeDynamo, *dynamodb.DynamoDB, *shakeUtils.MongoCommunityConn, string, func()) {
	t.Helper()
	conn, err := shakeUtils.NewMongoCommunityConn(testMongoURL(), shakeUtils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	db := fmt.Sprintf("test_fc_%d", time.Now().UnixNano())
	diffDir := filepath.Join(t.TempDir(), "diff")
	assert.NoError(t, os.MkdirAll(diffDir, 0755))

	old := conf.Opts
	conf.Opts.Id = db
	conf.Opts.CheckMode = "dynamodb"
	conf.Opts.ConvertType = shakeUtils.ConvertMTypeChange
	conf.Opts.Sample = 0
	conf.Opts.Parallel = 1
	conf.Opts.QpsFull = 1000
	conf.Opts.QpsFullBatchNum = 10
	conf.Opts.DiffOutputFile = diffDir
	conf.Opts.FilterCollectionWhite = ""
	conf.Opts.FilterCollectionBlack = ""
	conf.Opts.LogLevel = "info"

	f := &fcFakeDynamo{tables: map[string]*fcTable{}}
	client, closeSrv := newDynamoClient(t, f)
	cleanup := func() {
		closeSrv()
		_ = conn.Client.Database(db).Drop(context.Background())
		conn.Close()
		conf.Opts = old
	}
	return f, client, conn, diffDir, cleanup
}

func item(id, name string, age string) map[string]interface{} {
	return map[string]interface{}{
		"id":   map[string]interface{}{"S": id},
		"name": map[string]interface{}{"S": name},
		"age":  map[string]interface{}{"N": age},
	}
}

func TestDocumentCheckerDynamoModeMatchAndPagination(t *testing.T) {
	f, client, conn, diffDir, cleanup := setupCheckerEnv(t)
	defer cleanup()

	table := newTable("tbl1", []map[string]interface{}{
		item("1", "alice", "30"),
		item("2", "bob", "40"),
	})
	table.paginate = true
	f.tables["tbl1"] = table

	_, err := conn.Client.Database(conf.Opts.Id).Collection("tbl1").InsertMany(context.Background(), []interface{}{
		bson.M{"id": "1", "name": "alice", "age": 30},
		bson.M{"id": "2", "name": "bob", "age": 40},
	})
	assert.NoError(t, err)

	dc := NewDocumentChecker(0, "tbl1", client, conn)
	assert.NotNil(t, dc)
	assert.Contains(t, dc.String(), "tbl1")
	dc.Run()

	// all matched -> diff file removed
	_, statErr := os.Stat(filepath.Join(diffDir, "tbl1"))
	assert.True(t, os.IsNotExist(statErr))
	assert.Equal(t, 2, table.callsScan)
	assert.Equal(t, "id", dc.primaryKeyWithType.name)
	assert.NotNil(t, dc.sampler)
}

func TestDocumentCheckerDynamoModeMismatch(t *testing.T) {
	f, client, conn, diffDir, cleanup := setupCheckerEnv(t)
	defer cleanup()

	f.tables["tbl1"] = newTable("tbl1", []map[string]interface{}{
		item("1", "alice", "30"),
		item("2", "changed", "40"),
		item("3", "missing-in-mongo", "50"),
	})
	_, err := conn.Client.Database(conf.Opts.Id).Collection("tbl1").InsertMany(context.Background(), []interface{}{
		bson.M{"id": "1", "name": "alice", "age": 30},
		bson.M{"id": "2", "name": "bob", "age": 40},
	})
	assert.NoError(t, err)

	NewDocumentChecker(0, "tbl1", client, conn).Run()
	data, err := ioutil.ReadFile(filepath.Join(diffDir, "tbl1"))
	assert.NoError(t, err)
	assert.Contains(t, string(data), "!=")
	assert.Contains(t, string(data), "target query failed")
}

func TestDocumentCheckerMongoMode(t *testing.T) {
	f, client, conn, diffDir, cleanup := setupCheckerEnv(t)
	defer cleanup()
	conf.Opts.CheckMode = "mongodb"

	f.tables["tbl1"] = newTable("tbl1", []map[string]interface{}{
		item("1", "alice", "30"),
		item("2", "bob", "40"),
	})
	_, err := conn.Client.Database(conf.Opts.Id).Collection("tbl1").InsertMany(context.Background(), []interface{}{
		bson.M{"id": "1", "name": "alice", "age": 30},
		bson.M{"id": "2", "name": "bob", "age": 40},
	})
	assert.NoError(t, err)

	NewDocumentChecker(0, "tbl1", client, conn).Run()
	_, statErr := os.Stat(filepath.Join(diffDir, "tbl1"))
	assert.True(t, os.IsNotExist(statErr))
	assert.GreaterOrEqual(t, f.tables["tbl1"].callsGet, 2)
}

func TestDocumentCheckerMongoModeMismatch(t *testing.T) {
	f, client, conn, diffDir, cleanup := setupCheckerEnv(t)
	defer cleanup()
	conf.Opts.CheckMode = "mongodb"

	// empty DynamoDB table -> GetItem not found for every mongo doc
	f.tables["tbl1"] = newTable("tbl1", []map[string]interface{}{})
	_, err := conn.Client.Database(conf.Opts.Id).Collection("tbl1").InsertMany(context.Background(), []interface{}{
		bson.M{"id": "1", "name": "alice", "age": 30},
	})
	assert.NoError(t, err)

	NewDocumentChecker(0, "tbl1", client, conn).Run()
	data, err := ioutil.ReadFile(filepath.Join(diffDir, "tbl1"))
	assert.NoError(t, err)
	assert.Contains(t, string(data), "dynamodb item not found")

	// Each run owns its diff file. Keep the missing-item report intact.
	conf.Opts.DiffOutputFile = t.TempDir()
	f.tables["tbl1"].items = []map[string]interface{}{item("1", "different", "30")}
	NewDocumentChecker(0, "tbl1", client, conn).Run()
	data, err = ioutil.ReadFile(filepath.Join(conf.Opts.DiffOutputFile, "tbl1"))
	assert.NoError(t, err)
	assert.Contains(t, string(data), "!=")
}

func TestExactValuesInBothModes(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	row := item("reordered-set", "alice", "30")
	row["tags"] = map[string]interface{}{"SS": []string{"a", "b"}}
	f.tables["tbl1"] = newTable("tbl1", []map[string]interface{}{
		row,
		item("rounded-number", "bob", "9007199254740993"),
	})
	_, err := conn.Client.Database(conf.Opts.Id).Collection("tbl1").InsertMany(context.Background(), []interface{}{
		bson.M{"id": "reordered-set", "name": "alice", "age": 30, "tags": bson.A{"b", "a"}},
		bson.M{"id": "rounded-number", "name": "bob", "age": float64(9007199254740992)},
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, mode := range []string{"dynamodb", "mongodb"} {
		t.Run(mode, func(t *testing.T) {
			conf.Opts.CheckMode = mode
			conf.Opts.DiffOutputFile = t.TempDir()
			NewDocumentChecker(0, "tbl1", client, conn).Run()
			data, err := ioutil.ReadFile(filepath.Join(conf.Opts.DiffOutputFile, "tbl1"))
			assert.NoError(t, err)
			assert.Contains(t, string(data), "rounded-number")
			assert.Contains(t, string(data), "!=")
			assert.NotContains(t, string(data), "reordered-set")
		})
	}
}

func TestCheckerRunBothModes(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	f.tables["tbl1"] = newTable("tbl1", []map[string]interface{}{item("1", "alice", "30")})
	_, err := conn.Client.Database(conf.Opts.Id).Collection("tbl1").InsertOne(context.Background(),
		bson.M{"id": "1", "name": "alice", "age": 30})
	assert.NoError(t, err)

	c := NewChecker(client, conn)
	assert.NoError(t, c.Run())

	// mongodb baseline mode: mongo list -> dynamo existence check -> compare
	conf.Opts.CheckMode = "mongodb"
	assert.NoError(t, c.Run())

	// unknown mode falls into dynamodb branch
	conf.Opts.CheckMode = "dynamodb"
	assert.NoError(t, c.Run())
}

func TestCheckerErrorsAndHelpers(t *testing.T) {
	f, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()

	// converter creation failure
	conf.Opts.ConvertType = "bad"
	assert.Nil(t, NewDocumentChecker(0, "tbl1", client, conn))
	conf.Opts.ConvertType = shakeUtils.ConvertMTypeChange

	c := NewChecker(client, conn)
	assert.Error(t, c.checkTableExistInMongoDB([]string{"missing"}))

	f.tables["tbl1"] = newTable("tbl1", nil)
	assert.Error(t, c.checkTableExistInDynamoDB([]string{"missing"}))
	assert.NoError(t, c.checkTableExistInDynamoDB([]string{"tbl1"}))

	// describe table failure surfaces
	f.tables["tbl1"].describeErr = true
	assert.Error(t, c.checkTableExistInDynamoDB([]string{"tbl1"}))
	f.tables["tbl1"].describeErr = false

	// list tables error surfaces from Run and fetch helpers
	f.listErr = true
	conf.Opts.CheckMode = "dynamodb"
	assert.Error(t, c.Run())
	conf.Opts.CheckMode = "mongodb"
	assert.Error(t, c.Run())
	f.listErr = false

	// checkOutline failures
	dc := NewDocumentChecker(0, "no-such-table", client, conn)
	assert.Error(t, dc.checkOutline())
}

func TestFetchMongoTableList(t *testing.T) {
	_, client, conn, _, cleanup := setupCheckerEnv(t)
	defer cleanup()
	_, err := conn.Client.Database(conf.Opts.Id).Collection("tbl1").InsertOne(context.Background(), bson.M{"id": "1"})
	assert.NoError(t, err)
	c := NewChecker(client, conn)
	list, err := c.fetchMongoTableList()
	assert.NoError(t, err)
	assert.Contains(t, list, "tbl1")
}

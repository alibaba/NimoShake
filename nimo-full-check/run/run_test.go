package run

import (
	"context"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	checkUtils "nimo-full-check/common"
	conf "nimo-full-check/configure"
	shakeUtils "nimo-shake/common"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
)

func serveFake(t *testing.T) (*httptest.Server, map[string]func(map[string]interface{}) interface{}) {
	t.Helper()
	handlers := map[string]func(map[string]interface{}) interface{}{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := ioutil.ReadAll(r.Body)
		var req map[string]interface{}
		_ = json.Unmarshal(body, &req)
		target := r.Header.Get("X-Amz-Target")
		if i := strings.LastIndex(target, "."); i >= 0 {
			target = target[i+1:]
		}
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		h, ok := handlers[target]
		if !ok {
			w.WriteHeader(400)
			_ = json.NewEncoder(w).Encode(map[string]string{"__type": "UnknownOperationException", "message": target})
			return
		}
		_ = json.NewEncoder(w).Encode(h(req))
	}))
	return srv, handlers
}

func TestRunStartDynamoMode(t *testing.T) {
	mongoURL := os.Getenv("NIMO_TEST_URL")
	if mongoURL == "" {
		mongoURL = "mongodb://127.0.0.1:27119"
	}
	conn, err := shakeUtils.NewMongoCommunityConn(mongoURL, shakeUtils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	db := fmt.Sprintf("test_fc_run_%d", time.Now().UnixNano())
	defer func() {
		_ = conn.Client.Database(db).Drop(context.Background())
		conn.Close()
	}()
	_, err = conn.Client.Database(db).Collection("tbl").InsertOne(context.Background(),
		bson.M{"id": "1", "name": "alice", "age": 30})
	assert.NoError(t, err)

	items := []map[string]interface{}{
		{
			"id":   map[string]interface{}{"S": "1"},
			"name": map[string]interface{}{"S": "alice"},
			"age":  map[string]interface{}{"N": "30"},
		},
	}
	tableDesc := map[string]interface{}{
		"TableName":   "tbl",
		"TableStatus": "ACTIVE",
		"ItemCount":   len(items),
		"KeySchema": []map[string]interface{}{
			{"AttributeName": "id", "KeyType": "HASH"},
		},
		"AttributeDefinitions": []map[string]interface{}{
			{"AttributeName": "id", "AttributeType": "S"},
		},
	}
	srv, handlers := serveFake(t)
	defer srv.Close()
	handlers["ListTables"] = func(map[string]interface{}) interface{} {
		return map[string]interface{}{"TableNames": []string{"tbl"}}
	}
	handlers["DescribeTable"] = func(map[string]interface{}) interface{} {
		return map[string]interface{}{"Table": tableDesc}
	}
	handlers["Scan"] = func(map[string]interface{}) interface{} {
		return map[string]interface{}{"Items": items, "Count": len(items), "ScannedCount": len(items)}
	}
	handlers["GetItem"] = func(req map[string]interface{}) interface{} {
		return map[string]interface{}{"Item": items[0]}
	}

	old := conf.Opts
	defer func() { conf.Opts = old }()
	conf.Opts.Id = db
	conf.Opts.SourceAccessKeyID = "ak"
	conf.Opts.SourceSecretAccessKey = "sk"
	conf.Opts.SourceEndpointUrl = srv.URL
	conf.Opts.SourceRegion = "us-east-1"
	conf.Opts.TargetAddress = mongoURL
	conf.Opts.CheckMode = checkUtils.CheckModeDynamoDB
	conf.Opts.ConvertType = shakeUtils.ConvertMTypeChange
	conf.Opts.Sample = 0
	conf.Opts.Parallel = 1
	conf.Opts.QpsFull = 1000
	conf.Opts.QpsFullBatchNum = 10
	conf.Opts.DiffOutputFile = filepath.Join(t.TempDir(), "diff")
	assert.NoError(t, os.MkdirAll(conf.Opts.DiffOutputFile, 0755))

	// run checker end-to-end; matching data must leave no diff file
	Start()
	entries, err := ioutil.ReadDir(conf.Opts.DiffOutputFile)
	assert.NoError(t, err)
	assert.Empty(t, entries)
}

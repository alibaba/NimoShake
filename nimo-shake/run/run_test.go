package run

import (
	"context"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/stretchr/testify/assert"
)

type runFakeDynamo struct {
	mu     sync.Mutex
	tables map[string][]map[string]interface{}
}

func (f *runFakeDynamo) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := ioutil.ReadAll(r.Body)
	var req map[string]interface{}
	_ = json.Unmarshal(body, &req)
	target := r.Header.Get("X-Amz-Target")
	if i := strings.LastIndex(target, "."); i >= 0 {
		target = target[i+1:]
	}
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	name, _ := req["TableName"].(string)
	f.mu.Lock()
	items, ok := f.tables[name]
	f.mu.Unlock()
	fail := func(code, msg string) {
		w.WriteHeader(400)
		_ = json.NewEncoder(w).Encode(map[string]string{"__type": code, "message": msg})
	}
	switch target {
	case "ListTables":
		names := make([]string, 0, len(f.tables))
		f.mu.Lock()
		for n := range f.tables {
			names = append(names, n)
		}
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"TableNames": names})
	case "DescribeTable":
		if !ok {
			fail("ResourceNotFoundException", "not found")
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"Table": map[string]interface{}{
			"TableName":   name,
			"TableStatus": "ACTIVE",
			"ItemCount":   len(items),
			"KeySchema": []map[string]interface{}{
				{"AttributeName": "id", "KeyType": "HASH"},
			},
			"AttributeDefinitions": []map[string]interface{}{
				{"AttributeName": "id", "AttributeType": "S"},
			},
		}})
	case "Scan":
		if !ok {
			fail("ResourceNotFoundException", "not found")
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"Items": items, "Count": len(items), "ScannedCount": len(items),
		})
	default:
		fail("UnknownOperationException", target)
	}
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	p := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	return p
}

func TestRunStartFullSync(t *testing.T) {
	mongoURL := os.Getenv("NIMO_TEST_URL")
	if mongoURL == "" {
		mongoURL = "mongodb://127.0.0.1:27119"
	}
	conn, err := utils.NewMongoCommunityConn(mongoURL, utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	db := fmt.Sprintf("test_run_full_%d", time.Now().UnixNano())
	defer func() {
		_ = conn.Client.Database(db).Drop(context.Background())
		conn.Close()
	}()

	f := &runFakeDynamo{tables: map[string][]map[string]interface{}{
		"tbl": {
			{
				"id":   map[string]interface{}{"S": "1"},
				"name": map[string]interface{}{"S": "alice"},
			},
		},
	}}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()

	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = conf.Configuration{
		Id:                      db,
		LogLevel:                "info",
		SyncMode:                utils.SyncModeFull,
		SourceAccessKeyID:       "ak",
		SourceSecretAccessKey:   "sk",
		SourceRegion:            "us-east-1",
		SourceEndpointUrl:       srv.URL,
		SourceSessionMaxRetries: 1,
		SourceSessionTimeout:    5000,
		QpsFull:                 1000,
		QpsFullBatchNum:         100,
		QpsIncr:                 1000,
		QpsIncrBatchNum:         100,
		TargetType:              utils.TargetTypeMongo,
		TargetAddress:           mongoURL,
		TargetMongoDBType:       utils.TargetMongoDBTypeReplica,
		FullConcurrency:         1,
		FullReadConcurrency:     1,
		FullDocumentConcurrency: 1,
		FullDocumentWriteBatch:  10,
		FullDocumentParser:      1,
		FullEnableIndexPrimary:  true,
		FullEnableIndexUser:     true,
		ConvertType:             utils.ConvertMTypeChange,
		IncreaseConcurrency:     1,
		CheckpointType:          "file",
		CheckpointDb:            filepath.Join(t.TempDir(), "ckpt"),
		FullSyncHTTPListenPort:  freePort(t),
		IncrSyncHTTPListenPort:  freePort(t),
		SystemProfile:           0,
	}
	Start()

	n, err := conn.Client.Database(db).Collection("tbl").CountDocuments(context.Background(), map[string]interface{}{})
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)
}

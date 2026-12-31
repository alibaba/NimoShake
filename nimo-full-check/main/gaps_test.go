package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	conf "nimo-full-check/configure"
	shakeUtils "nimo-shake/common"
	shakeFilter "nimo-shake/filter"

	"github.com/stretchr/testify/assert"
)

func TestSanitizeOptionsRejectsInvalidFilter(t *testing.T) {
	save := conf.Opts
	defer func() { conf.Opts = save }()
	setValid(t)
	conf.Opts.Sample = 0
	conf.Opts.FilterExpression = "age >"
	conf.Opts.FilterValues = ""

	err := sanitizeOptions()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "invalid or unsupported row filter")
	}
}

func TestSanitizeOptionsMkdirDiffOutputError(t *testing.T) {
	save := conf.Opts
	defer func() { conf.Opts = save }()
	setValid(t)
	conf.Opts.Sample = 0
	conf.Opts.FilterExpression = ""
	conf.Opts.FilterValues = ""
	// os.Mkdir (not MkdirAll) fails when the parent directory is absent.
	conf.Opts.DiffOutputFile = filepath.Join(t.TempDir(), "missing-parent", "diff")

	err := sanitizeOptions()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "mkdir diffOutputFile")
	}
}

func TestSanitizeOptionsRenameDiffOutputError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can rename inside a read-only directory")
	}
	save := conf.Opts
	defer func() { conf.Opts = save }()
	setValid(t)
	conf.Opts.Sample = 0
	conf.Opts.FilterExpression = ""
	conf.Opts.FilterValues = ""

	parent := t.TempDir()
	dir := filepath.Join(parent, "diff")
	assert.NoError(t, os.Mkdir(dir, 0755))
	assert.NoError(t, os.Chmod(parent, 0555))
	defer os.Chmod(parent, 0755)
	conf.Opts.DiffOutputFile = dir

	err := sanitizeOptions()
	if assert.Error(t, err) {
		assert.Contains(t, err.Error(), "rename to newFile")
	}
}

func TestMainNoArgsCrashesOnInvalidConfig(t *testing.T) {
	save := conf.Opts
	oldArgs := os.Args
	defer func() {
		conf.Opts = save
		os.Args = oldArgs
	}()

	conf.Opts.SourceAccessKeyID = ""
	conf.Opts.SourceSecretAccessKey = ""
	conf.Opts.TargetAddress = ""
	conf.Opts.Version = false
	conf.Opts.Sample = 0
	conf.Opts.LogLevel = "info"
	conf.Opts.FilterExpression = ""
	conf.Opts.FilterValues = ""
	conf.Opts.FilterCollectionWhite = ""
	conf.Opts.FilterCollectionBlack = ""
	os.Args = []string{"nimo-full-check"}

	defer func() {
		r := recover()
		e, ok := r.(Exit)
		if !assert.True(t, ok, "expected Exit panic, got %#v", r) {
			return
		}
		assert.Equal(t, -4, e.Code)
	}()
	main()
}

func TestMainRunsCheckerSuccessfully(t *testing.T) {
	mongoURL := os.Getenv("NIMO_TEST_URL")
	if mongoURL == "" {
		mongoURL = "mongodb://127.0.0.1:27119"
	}
	conn, err := shakeUtils.NewMongoCommunityConn(mongoURL, shakeUtils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	db := fmt.Sprintf("test_fc_main_%d", time.Now().UnixNano())
	ctx := context.Background()
	defer func() {
		_ = conn.Client.Database(db).Drop(ctx)
		conn.Close()
	}()
	assert.NoError(t, conn.Client.Database(db).CreateCollection(ctx, "tbl"))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req map[string]interface{}
		_ = json.Unmarshal(body, &req)
		target := r.Header.Get("X-Amz-Target")
		if i := strings.LastIndex(target, "."); i >= 0 {
			target = target[i+1:]
		}
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		switch target {
		case "ListTables":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"TableNames": []string{"tbl"}})
		case "DescribeTable":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"Table": map[string]interface{}{
				"TableName": "tbl", "TableStatus": "ACTIVE", "ItemCount": 0,
				"KeySchema":            []map[string]interface{}{{"AttributeName": "id", "KeyType": "HASH"}},
				"AttributeDefinitions": []map[string]interface{}{{"AttributeName": "id", "AttributeType": "S"}},
			}})
		case "Scan":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"Items": []interface{}{}, "Count": 0, "ScannedCount": 0})
		default:
			w.WriteHeader(400)
			_ = json.NewEncoder(w).Encode(map[string]string{"__type": "UnknownOperationException", "message": target})
		}
	}))
	defer srv.Close()

	save := conf.Opts
	oldArgs := os.Args
	defer func() {
		conf.Opts = save
		os.Args = oldArgs
		shakeFilter.Init("", "")
	}()
	conf.Opts.SourceAccessKeyID = ""
	conf.Opts.SourceSecretAccessKey = ""
	conf.Opts.SourceSessionToken = ""
	conf.Opts.SourceRegion = ""
	conf.Opts.SourceEndpointUrl = ""
	conf.Opts.TargetAddress = ""
	conf.Opts.FilterExpression = ""
	conf.Opts.FilterValues = ""
	conf.Opts.ConvertID = ""
	conf.Opts.FilterCollectionWhite = ""
	conf.Opts.FilterCollectionBlack = ""
	conf.Opts.Version = false

	os.Args = []string{
		"nimo-full-check",
		"-s", "ak",
		"--sourceSecretAccessKey", "sk",
		"--sourceRegion", "us-east-1",
		"--sourceEndpointUrl", srv.URL,
		"-t", mongoURL,
		"-i", db,
		"-d", filepath.Join(t.TempDir(), "diff"),
		"-p", "1",
		"-e", "0",
		"--qpsFull", "1000",
		"--qpsFullBatchNum", "10",
		"--filterCollectionWhite", "tbl",
		"--convertType", "mchange",
		"--checkMode", "dynamodb",
	}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("main panicked: %v", r)
		}
	}()
	main()
}

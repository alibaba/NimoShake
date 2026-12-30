package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	utils "nimo-shake/common"
	"nimo-shake/configure"
	"nimo-shake/filter"

	"go.mongodb.org/mongo-driver/bson"
)

func runMainForTest(t *testing.T, args []string) interface{} {
	t.Helper()
	oldArgs := os.Args
	oldFlags := flag.CommandLine
	oldOpts := conf.Options
	oldProcs := runtime.GOMAXPROCS(0)
	defer func() {
		os.Args = oldArgs
		flag.CommandLine = oldFlags
		conf.Options = oldOpts
		runtime.GOMAXPROCS(oldProcs)
		filter.Init("", "")
	}()

	os.Args = args
	flag.CommandLine = flag.NewFlagSet(args[0], flag.ContinueOnError)
	var panicked interface{}
	func() {
		defer func() { panicked = recover() }()
		main()
	}()
	return panicked
}

func writeConf(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "nimo-shake.conf")
	if err := ioutil.WriteFile(path, []byte(body), 0644); err != nil {
		t.Fatalf("write conf: %v", err)
	}
	return path
}

const validConfBody = `conf.version = 3
id = orders
log.file =
log.level = info
log.buffer = true
system_profile = -1
full_sync.http_port = 9341
incr_sync.http_port = 9340
sync_mode = full
source.access_key_id = ak
source.secret_access_key = sk
source.region = us-east-1
qps.full = 10
qps.full.batch_num = 10
qps.incr = 10
qps.incr.batch_num = 10
target.type = mongodb
target.address = mongodb://127.0.0.1:27119
target.mongodb.type = replica
full.concurrency = 1
full.read.concurrency = 1
full.document.concurrency = 1
full.document.write.batch = 10
full.document.parser = 1
full.enable_index.user = true
full.executor.insert_on_dup_update = true
increase.concurrency = 1
increase.executor.insert_on_dup_update = true
increase.executor.upsert = true
`

func assertExitCode(t *testing.T, p interface{}, code int) {
	t.Helper()
	e, ok := p.(Exit)
	if !ok {
		t.Fatalf("expected Exit panic, got %#v", p)
	}
	if e.Code != code {
		t.Fatalf("expected exit code %d, got %d", code, e.Code)
	}
}

func TestMainVersionAndUsageReturn(t *testing.T) {
	if p := runMainForTest(t, []string{"nimo-shake", "-version"}); p != nil {
		t.Fatalf("unexpected panic for -version: %#v", p)
	}
	if p := runMainForTest(t, []string{"nimo-shake"}); p != nil {
		t.Fatalf("unexpected panic without -conf: %#v", p)
	}
}

func TestMainConfigAndStartupErrors(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.conf")
	assertExitCode(t, runMainForTest(t, []string{"nimo-shake", "-conf=" + missing}), -1)

	badParse := writeConf(t, "unknown.key = 1\n")
	assertExitCode(t, runMainForTest(t, []string{"nimo-shake", "-conf=" + badParse}), -2)

	emptyFile := writeConf(t, "")
	assertExitCode(t, runMainForTest(t, []string{"nimo-shake", "-conf=" + emptyFile}), -2)

	// sanitizeOptions failure
	badMode := writeConf(t, "conf.version = 3\nsync_mode = incr\n")
	assertExitCode(t, runMainForTest(t, []string{"nimo-shake", "-conf=" + badMode}), -4)

	// checkStorage failure: drop without -allow-drop match
	dropConf := writeConf(t, validConfBody+"target.db.exist = drop\n")
	assertExitCode(t, runMainForTest(t, []string{"nimo-shake", "-conf=" + dropConf}), -4)

	// CheckFcv failure
	oldFcv := writeConf(t, "conf.version = 0\n"+validConfBody[len("conf.version = 3\n"):])
	assertExitCode(t, runMainForTest(t, []string{"nimo-shake", "-conf=" + oldFcv}), -5)
}

func TestMainLoggerInitFailure(t *testing.T) {
	dir := t.TempDir()
	oldwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chdir(oldwd) }()
	if err := os.MkdirAll("logs", 0755); err != nil {
		t.Fatal(err)
	}
	if err := ioutil.WriteFile(filepath.Join("logs", "blocked"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	confPath := writeConf(t, validConfBody+"log.file = blocked/run.log\n")
	assertExitCode(t, runMainForTest(t, []string{"nimo-shake", "-conf=" + confPath}), -3)
}

func TestMainFullResumeStartupSuccess(t *testing.T) {
	mongoURL := os.Getenv("NIMO_TEST_URL")
	if mongoURL == "" {
		t.Skip("integration test requires NIMO_TEST_URL to be set explicitly")
	}
	conn, err := utils.NewMongoCommunityConn(mongoURL, utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	defer conn.Close()

	db := fmt.Sprintf("test_main_startup_%d_%d", time.Now().UnixNano(), os.Getpid())
	existing, err := conn.Client.Database(db).ListCollectionNames(context.Background(), bson.M{})
	if err != nil {
		t.Fatalf("list collections in %q: %v", db, err)
	}
	if len(existing) != 0 {
		t.Fatalf("destination database %q already has collections %v; refusing destructive cleanup", db, existing)
	}
	// Register cleanup only after confirming the database does not pre-exist, so
	// this test can only drop the database it created itself.
	t.Cleanup(func() {
		c, err := utils.NewMongoCommunityConn(mongoURL, utils.ConnectModePrimary, true)
		if err == nil {
			_ = c.Client.Database(db).Drop(context.Background())
			c.Close()
		}
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := ioutil.ReadAll(r.Body)
		var req map[string]interface{}
		_ = json.Unmarshal(body, &req)
		target := r.Header.Get("X-Amz-Target")
		if i := strings.LastIndex(target, "."); i >= 0 {
			target = target[i+1:]
		}
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		switch target {
		case "DescribeTable":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"Table": map[string]interface{}{
				"TableName":   "tbl",
				"TableArn":    "arn:aws:dynamodb:us-east-1:123456789012:table/tbl",
				"TableId":     "table-id",
				"TableStatus": "ACTIVE",
				"ItemCount":   0,
				"KeySchema": []map[string]interface{}{
					{"AttributeName": "id", "KeyType": "HASH"},
				},
				"AttributeDefinitions": []map[string]interface{}{
					{"AttributeName": "id", "AttributeType": "S"},
				},
			}})
		case "Scan":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"Items": []interface{}{}, "Count": 0, "ScannedCount": 0,
			})
		default:
			w.WriteHeader(400)
			_ = json.NewEncoder(w).Encode(map[string]string{"__type": "UnknownOperationException", "message": target})
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	oldwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chdir(oldwd) }()

	resumeDir := filepath.Join(dir, "resume")
	if err := os.Mkdir(resumeDir, 0700); err != nil {
		t.Fatal(err)
	}
	body := strings.Replace(validConfBody, "mongodb://127.0.0.1:27119", mongoURL, 1)
	body = strings.Replace(body, "id = orders", "id = "+db, 1)
	body += "source.endpoint_url = " + srv.URL + "\n" +
		"filter.collection.white = tbl\n" +
		"full.resume = true\n" +
		"full.resume.dir = " + resumeDir + "\n" +
		"full.executor.insert_on_dup_update = true\n"
	confPath := writeConf(t, body)
	if p := runMainForTest(t, []string{"nimo-shake", "-conf=" + confPath}); p != nil {
		t.Fatalf("unexpected panic: %#v", p)
	}
}

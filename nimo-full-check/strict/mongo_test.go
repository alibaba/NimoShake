package strict

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	utils "nimo-shake/common"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// strictRunID makes fixture databases unique to this run (full nanosecond
// timestamp + pid). The hard safety guarantee is the emptiness check in
// setupStrictMongo, which aborts before registering cleanup on any collision.
var strictRunID = fmt.Sprintf("%d_%d", time.Now().UnixNano(), os.Getpid())

func strictMongoURL() string {
	if v := os.Getenv("NIMO_TEST_URL"); v != "" {
		return v
	}
	return "mongodb://127.0.0.1:27119"
}

type strictFake struct {
	item   map[string]interface{}
	status string
	ttl    string
}

func (f *strictFake) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := ioutil.ReadAll(r.Body)
	var req map[string]interface{}
	_ = json.Unmarshal(body, &req)
	target := r.Header.Get("X-Amz-Target")
	if i := strings.LastIndex(target, "."); i >= 0 {
		target = target[i+1:]
	}
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	enc := func(v interface{}) { _ = json.NewEncoder(w).Encode(v) }
	switch target {
	case "DescribeTable":
		enc(map[string]interface{}{"Table": map[string]interface{}{
			"TableName":   "tbl1",
			"TableStatus": f.status,
			"KeySchema": []map[string]interface{}{
				{"AttributeName": "_id", "KeyType": "HASH"},
			},
			"AttributeDefinitions": []map[string]interface{}{
				{"AttributeName": "_id", "AttributeType": "S"},
			},
		}})
	case "DescribeTimeToLive":
		enc(map[string]interface{}{"TimeToLiveDescription": map[string]interface{}{
			"TimeToLiveStatus": f.ttl,
		}})
	case "Scan":
		enc(map[string]interface{}{"Items": []map[string]interface{}{f.item}, "Count": 1, "ScannedCount": 1})
	case "GetItem":
		// Match the requested TableName and Key so a regression that sends the
		// wrong DynamoDB key cannot still pass the reverse-lookup check.
		tbl, _ := req["TableName"].(string)
		key, _ := req["Key"].(map[string]interface{})
		idAttr, _ := key["_id"].(map[string]interface{})
		gotID, _ := idAttr["S"].(string)
		var wantID string
		if a, ok := f.item["_id"].(map[string]interface{}); ok {
			wantID, _ = a["S"].(string)
		}
		if tbl == "tbl1" && gotID != "" && gotID == wantID {
			enc(map[string]interface{}{"Item": f.item})
		} else {
			enc(map[string]interface{}{"Item": map[string]interface{}{}})
		}
	default:
		w.WriteHeader(400)
		enc(map[string]string{"__type": "UnknownOperationException", "message": target})
	}
}

func strictArgs(db, mongoURL, fakeURL string) []string {
	return []string{
		"--id", db,
		"--targetAddress", mongoURL,
		"--sourceAccessKeyID", "ak",
		"--sourceSecretAccessKey", "sk",
		"--sourceRegion", "us-east-1",
		"--sourceEndpointUrl", fakeURL,
		"--filterCollectionWhite", "tbl1",
		"--convertId", "pre",
		"--qpsFull", "1000",
		"--qpsFullBatchNum", "10",
	}
}

func setupStrictMongo(t *testing.T, withDoc bool) (*mongo.Client, string, func()) {
	t.Helper()
	url := os.Getenv("NIMO_TEST_URL")
	if url == "" {
		t.Skip("destructive strict fixture requires NIMO_TEST_URL to be set explicitly")
	}
	conn, err := utils.NewMongoCommunityConn(url, utils.ConnectModePrimary, true)
	if err != nil {
		t.Skipf("local mongo not reachable: %v", err)
	}
	db := "test_strict_" + strictRunID
	// Abort (without registering cleanup) if the database already holds data, so
	// a name collision can never delete a database the test did not create.
	names, err := conn.Client.Database(db).ListCollectionNames(context.Background(), bson.M{})
	if err != nil {
		conn.Close()
		t.Fatalf("list fixture collections in %q: %v", db, err)
	}
	if len(names) > 0 {
		conn.Close()
		t.Fatalf("fixture database %q already has collections %v; refusing destructive cleanup", db, names)
	}
	// Command reads with majority read concern; fixture writes must be
	// majority+journal committed before Command runs, or reads intermittently
	// miss the just-written document.
	coll := conn.Client.Database(db).Collection("tbl1",
		options.Collection().SetWriteConcern(utils.JournalWriteConcern()))
	_, err = coll.Indexes().CreateOne(context.Background(), mongo.IndexModel{
		Keys:    bson.D{{Key: "pre_id", Value: 1}},
		Options: options.Index().SetUnique(true),
	})
	if err != nil {
		conn.Close()
		t.Fatalf("create fixture index in %q: %v", db, err)
	}
	if withDoc {
		if _, err = coll.InsertOne(context.Background(), bson.M{"pre_id": "1", "name": "alice"}); err != nil {
			conn.Close()
			t.Fatalf("insert fixture doc in %q: %v", db, err)
		}
	}
	cleanup := func() {
		_ = conn.Client.Database(db).Drop(context.Background())
		conn.Close()
	}
	return conn.Client, db, cleanup
}

func TestCommandClean(t *testing.T) {
	f := &strictFake{
		item:   map[string]interface{}{"_id": map[string]interface{}{"S": "1"}, "name": map[string]interface{}{"S": "alice"}},
		status: "ACTIVE",
		ttl:    "DISABLED",
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()

	_, db, cleanup := setupStrictMongo(t, true)
	defer cleanup()

	var out, diag bytes.Buffer
	rc := Command(strictArgs(db, strictMongoURL(), srv.URL), &out, &diag)
	assert.Equal(t, clean, rc, "diagnostics: %s out: %s", diag.String(), out.String())
	assert.Contains(t, out.String(), `"Table":"tbl1"`)
	assert.Empty(t, diag.String())
}

func TestCommandMismatch(t *testing.T) {
	f := &strictFake{
		item:   map[string]interface{}{"_id": map[string]interface{}{"S": "1"}, "name": map[string]interface{}{"S": "alice"}},
		status: "ACTIVE",
		ttl:    "DISABLED",
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()

	client, db, cleanup := setupStrictMongo(t, false)
	defer cleanup()
	_, err := client.Database(db).Collection("tbl1",
		options.Collection().SetWriteConcern(utils.JournalWriteConcern())).
		InsertOne(context.Background(), bson.M{"pre_id": "1", "name": "bob"})
	assert.NoError(t, err)

	var out, diag bytes.Buffer
	rc := Command(strictArgs(db, strictMongoURL(), srv.URL), &out, &diag)
	assert.Equal(t, different, rc, "out: %s diag: %s", out.String(), diag.String())
	assert.Contains(t, out.String(), `"ForwardMismatch":1`)
}

func TestCommandMissingTarget(t *testing.T) {
	f := &strictFake{
		item:   map[string]interface{}{"_id": map[string]interface{}{"S": "1"}, "name": map[string]interface{}{"S": "alice"}},
		status: "ACTIVE",
		ttl:    "DISABLED",
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()
	_, db, cleanup := setupStrictMongo(t, false)
	defer cleanup()

	var out, diag bytes.Buffer
	rc := Command(strictArgs(db, strictMongoURL(), srv.URL), &out, &diag)
	assert.Equal(t, different, rc)
	assert.Contains(t, out.String(), `"MissingTarget":1`)
}

func TestCommandMissingSource(t *testing.T) {
	f := &strictFake{
		item:   map[string]interface{}{"_id": map[string]interface{}{"S": "1"}, "name": map[string]interface{}{"S": "alice"}},
		status: "ACTIVE",
		ttl:    "DISABLED",
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	defer srv.Close()

	client, db, cleanup := setupStrictMongo(t, false)
	defer cleanup()
	coll := client.Database(db).Collection("tbl1",
		options.Collection().SetWriteConcern(utils.JournalWriteConcern()))
	_, err := coll.InsertOne(context.Background(), bson.M{"pre_id": "1", "name": "alice"})
	assert.NoError(t, err)
	// A target-only row whose key is absent from the source must surface as
	// MissingSource through the reverse GetItem lookup.
	_, err = coll.InsertOne(context.Background(), bson.M{"pre_id": "2", "name": "bob"})
	assert.NoError(t, err)

	var out, diag bytes.Buffer
	rc := Command(strictArgs(db, strictMongoURL(), srv.URL), &out, &diag)
	assert.Equal(t, different, rc, "out: %s diag: %s", out.String(), diag.String())
	assert.Contains(t, out.String(), `"MissingSource":1`)
}

func TestCommandHelpAndInvalidArgs(t *testing.T) {
	var out, diag bytes.Buffer
	assert.Equal(t, clean, Command([]string{"--help"}, &out, &diag))
	assert.Contains(t, out.String(), "strict")

	out.Reset()
	diag.Reset()
	assert.Equal(t, incomplete, Command([]string{"--id"}, &out, &diag))
	assert.NotEmpty(t, diag.String())

	// invalid rate parameters
	out.Reset()
	diag.Reset()
	args := strictArgs("db", "mongodb://127.0.0.1:27017", "http://127.0.0.1:1")
	args = append(args, "--qpsFull", "0")
	assert.Equal(t, incomplete, Command(args, &out, &diag))
	assert.Contains(t, diag.String(), "invalid connection or rate parameters")
}

func TestMongoTableHelpers(t *testing.T) {
	client, db, cleanup := setupStrictMongo(t, true)
	defer cleanup()
	mt := mongoTable{client.Database(db).Collection("tbl1")}

	idx, err := mt.indexes()
	assert.NoError(t, err)
	assert.NotEmpty(t, idx)

	doc, err := mt.lookup(bson.M{"pre_id": "1"})
	assert.NoError(t, err)
	assert.Equal(t, "alice", doc["name"])

	missing, err := mt.lookup(bson.M{"pre_id": "nope"})
	assert.NoError(t, err)
	assert.Nil(t, missing)

	count := 0
	assert.NoError(t, mt.each(func(bson.M) error { count++; return nil }))
	assert.Equal(t, 1, count)
}

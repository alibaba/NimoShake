package writer

import (
	"encoding/json"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
)

type dpFakeState struct {
	mu             sync.Mutex
	calls          map[string]int
	createErr      bool
	describeStatus string
	describeCalls  int
	describeErr    bool
	batchErr       bool
	batchErrMsg    string
	updateErr      bool
	deleteErr      bool
	createTableReq map[string]interface{}
	updateExprs    []string
}

func (s *dpFakeState) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := ioutil.ReadAll(r.Body)
	var req map[string]interface{}
	_ = json.Unmarshal(body, &req)
	target := r.Header.Get("X-Amz-Target")
	if i := strings.LastIndex(target, "."); i >= 0 {
		target = target[i+1:]
	}
	s.mu.Lock()
	if s.calls == nil {
		s.calls = map[string]int{}
	}
	s.calls[target]++
	s.mu.Unlock()
	ok := func(v interface{}) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_ = json.NewEncoder(w).Encode(v)
	}
	fail := func(msg string) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(400)
		_ = json.NewEncoder(w).Encode(map[string]string{"__type": "InternalServerError", "message": msg})
	}
	switch target {
	case "CreateTable":
		s.mu.Lock()
		s.createTableReq = req
		createErr := s.createErr
		s.mu.Unlock()
		if createErr {
			fail("create failed")
			return
		}
		ok(map[string]interface{}{"TableDescription": map[string]interface{}{"TableName": req["TableName"]}})
	case "DescribeTable":
		s.mu.Lock()
		s.describeCalls++
		status := s.describeStatus
		descErr := s.describeErr
		s.mu.Unlock()
		if descErr {
			fail("describe failed")
			return
		}
		if status == "" {
			status = "ACTIVE"
		}
		ok(map[string]interface{}{"Table": map[string]interface{}{
			"TableName":   req["TableName"],
			"TableStatus": status,
		}})
	case "DeleteTable":
		s.mu.Lock()
		delErr := s.deleteErr
		s.mu.Unlock()
		if delErr {
			fail("delete failed")
			return
		}
		ok(map[string]interface{}{"TableDescription": map[string]interface{}{"TableName": req["TableName"]}})
	case "BatchWriteItem":
		s.mu.Lock()
		bErr := s.batchErr
		msg := s.batchErrMsg
		s.mu.Unlock()
		if bErr {
			fail(msg)
			return
		}
		ok(map[string]interface{}{"UnprocessedItems": map[string]interface{}{}})
	case "UpdateItem":
		s.mu.Lock()
		uErr := s.updateErr
		if expr, ok := req["UpdateExpression"].(string); ok {
			s.updateExprs = append(s.updateExprs, expr)
		}
		s.mu.Unlock()
		if uErr {
			fail("update failed")
			return
		}
		ok(map[string]interface{}{})
	default:
		fail("unknown " + target)
	}
}

func setEnvForTest(t *testing.T, key, val string) {
	t.Helper()
	old, had := os.LookupEnv(key)
	assert.NoError(t, os.Setenv(key, val))
	if had {
		t.Cleanup(func() { _ = os.Setenv(key, old) })
	} else {
		t.Cleanup(func() { _ = os.Unsetenv(key) })
	}
}

func TestDynamoProxyWriter(t *testing.T) {
	// NewDynamoProxyWriter relies on the AWS default credential chain; provide
	// static env credentials so the SDK does not probe the EC2 metadata service.
	setEnvForTest(t, "AWS_ACCESS_KEY_ID", "ak")
	setEnvForTest(t, "AWS_SECRET_ACCESS_KEY", "sk")
	setEnvForTest(t, "AWS_EC2_METADATA_DISABLED", "true")
	st := &dpFakeState{}
	srv := httptest.NewServer(http.HandlerFunc(st.serve))
	defer srv.Close()

	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options.FullEnableIndexUser = true

	ns := utils.NS{Database: "db", Collection: "tbl"}
	dpw, ok := NewWriter(utils.TargetTypeAliyunDynamoProxy, srv.URL, ns, "info").(*DynamoProxyWriter)
	if !ok || dpw == nil {
		t.Fatal("expected a non-nil DynamoProxyWriter from NewWriter")
	}
	assert.Equal(t, utils.TargetTypeAliyunDynamoProxy, dpw.String())
	assert.NotNil(t, dpw.GetSession())
	dpw.PassTableDesc(&dynamodb.TableDescription{})
	_ = NewDynamoProxyWriter("proxy-debug", srv.URL, ns, "debug")
	dpw.Close()

	desc := &dynamodb.TableDescription{
		TableName: aws.String("tbl"),
		AttributeDefinitions: []*dynamodb.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: aws.String("S")},
		},
		KeySchema: []*dynamodb.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: aws.String("HASH")},
		},
		GlobalSecondaryIndexes: []*dynamodb.GlobalSecondaryIndexDescription{
			{
				IndexName: aws.String("gsi"),
				KeySchema: []*dynamodb.KeySchemaElement{
					{AttributeName: aws.String("id"), KeyType: aws.String("HASH")},
				},
				// nil projection must be replaced by an empty one
			},
		},
		LocalSecondaryIndexes: []*dynamodb.LocalSecondaryIndexDescription{
			{
				IndexName: aws.String("lsi"),
				KeySchema: []*dynamodb.KeySchemaElement{
					{AttributeName: aws.String("id"), KeyType: aws.String("HASH")},
				},
			},
		},
	}
	assert.NoError(t, dpw.CreateTable(desc))
	assert.NotNil(t, st.createTableReq["GlobalSecondaryIndexes"])
	assert.NotNil(t, st.createTableReq["LocalSecondaryIndexes"])

	// create error path
	st.createErr = true
	assert.Error(t, dpw.CreateTable(desc))
	st.createErr = false

	// describe non-ACTIVE then ACTIVE via retry
	st.mu.Lock()
	st.describeStatus = "CREATING"
	st.mu.Unlock()
	go func() {
		for {
			time.Sleep(50 * time.Millisecond)
			st.mu.Lock()
			n := st.describeCalls
			if n >= 1 {
				st.describeStatus = "ACTIVE"
				st.mu.Unlock()
				return
			}
			st.mu.Unlock()
		}
	}()
	assert.NoError(t, dpw.CreateTable(desc))

	// describe error keeps checkReady retrying until CallbackRetry gives up
	st.mu.Lock()
	st.describeErr = true
	st.mu.Unlock()
	assert.Error(t, dpw.CreateTable(desc))
	st.mu.Lock()
	st.describeErr = false
	st.mu.Unlock()

	// DropTable
	assert.NoError(t, dpw.DropTable())
	st.mu.Lock()
	st.deleteErr = true
	st.mu.Unlock()
	assert.Error(t, dpw.DropTable())
	st.mu.Lock()
	st.deleteErr = false
	st.mu.Unlock()

	// WriteBulk
	items := []interface{}{
		map[string]*dynamodb.AttributeValue{"id": {S: aws.String("1")}},
	}
	assert.NoError(t, dpw.WriteBulk(nil))
	assert.NoError(t, dpw.WriteBulk(items))
	st.mu.Lock()
	st.batchErr = true
	st.batchErrMsg = "xxxx"
	st.mu.Unlock()
	assert.Error(t, dpw.WriteBulk(items))
	st.mu.Lock()
	st.batchErr = false
	st.mu.Unlock()

	// Insert
	assert.NoError(t, dpw.Insert(nil, nil))
	assert.NoError(t, dpw.Insert(items, items))
	st.mu.Lock()
	st.batchErr = true
	st.batchErrMsg = "xxxx"
	st.mu.Unlock()
	assert.Error(t, dpw.Insert(items, items)) // op "i" is not ignored
	st.mu.Lock()
	st.batchErr = false
	st.mu.Unlock()

	// Delete
	assert.NoError(t, dpw.Delete(nil))
	assert.NoError(t, dpw.Delete(items))
	st.mu.Lock()
	st.batchErr = true
	st.batchErrMsg = "xxxx"
	st.mu.Unlock()
	// Delete propagates the SDK error (the error string has a code prefix)
	assert.Error(t, dpw.Delete(items))
	st.mu.Lock()
	st.batchErr = false
	st.mu.Unlock()

	// Update
	assert.NoError(t, dpw.Update(nil, nil))
	vals := []interface{}{
		map[string]*dynamodb.AttributeValue{
			"id":   {S: aws.String("1")},
			"name": {S: aws.String("alice")},
		},
	}
	assert.NoError(t, dpw.Update(vals, items))
	assert.Len(t, st.updateExprs, 1)
	assert.True(t, strings.HasPrefix(st.updateExprs[0], "SET "))
	// update error is propagated (not silently swallowed)
	st.mu.Lock()
	st.updateErr = true
	st.mu.Unlock()
	assert.Error(t, dpw.Update(vals, items))
	st.mu.Lock()
	st.updateErr = false
	st.mu.Unlock()
}

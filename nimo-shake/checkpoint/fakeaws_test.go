package checkpoint

import (
	"encoding/json"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/aws/aws-sdk-go/service/dynamodbstreams"
)

// fakeDynamo is a minimal JSON-protocol endpoint for the DynamoDB and
// DynamoDBStreams calls exercised by checkpoint management.
type fakeDynamo struct {
	mu                sync.Mutex
	tables            []string
	latest            map[string]string
	streamDisabled    bool
	streams           []map[string]interface{}
	streamPages       map[string]map[string]interface{}
	describe          map[string]map[string]interface{}
	getRecords        map[string]map[string]interface{}
	failListTables    bool
	failListStreams   bool
	listStreamsFailAt int
	failGetRecords    bool
	describeFailAt    int
	failUpdateTable   bool
	iteratorErrors    map[string]bool
	recordsErrors     map[string]bool
	updateTables      []string
	calls             map[string]int
}

func (f *fakeDynamo) count(target string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	return f.calls[target]
}

func (f *fakeDynamo) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := ioutil.ReadAll(r.Body)
	var req map[string]interface{}
	_ = json.Unmarshal(body, &req)
	target := r.Header.Get("X-Amz-Target")
	suffix := target
	if i := strings.LastIndex(target, "."); i >= 0 {
		suffix = target[i+1:]
	}
	f.mu.Lock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[suffix]++
	callNum := f.calls[suffix]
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

	switch suffix {
	case "ListTables":
		if f.failListTables {
			fail("InternalServerError", "list tables failed")
			return
		}
		f.mu.Lock()
		tables := append([]string(nil), f.tables...)
		f.mu.Unlock()
		ok(map[string]interface{}{"TableNames": tables})
	case "DescribeTable":
		name, _ := req["TableName"].(string)
		arn, exists := f.latest[name]
		if !exists {
			fail("ResourceNotFoundException", "describe table failed")
			return
		}
		ok(map[string]interface{}{"Table": map[string]interface{}{
			"TableName": name, "LatestStreamArn": arn,
			"StreamSpecification": map[string]interface{}{"StreamEnabled": !f.streamDisabled},
		}})
	case "UpdateTable":
		name, _ := req["TableName"].(string)
		if f.failUpdateTable {
			fail("InternalServerError", "update table failed")
			return
		}
		f.mu.Lock()
		f.updateTables = append(f.updateTables, name)
		f.mu.Unlock()
		ok(map[string]interface{}{"TableDescription": map[string]interface{}{"TableName": name}})
	case "ListStreams":
		if f.failListStreams || (f.listStreamsFailAt > 0 && callNum == f.listStreamsFailAt) {
			fail("InternalServerError", "list streams failed")
			return
		}
		f.mu.Lock()
		pages := f.streamPages
		streams := append([]map[string]interface{}(nil), f.streams...)
		f.mu.Unlock()
		if pages != nil {
			start, _ := req["ExclusiveStartStreamArn"].(string)
			page, exists := pages[start]
			if !exists {
				fail("ResourceNotFoundException", "stream page not found")
				return
			}
			ok(page)
			return
		}
		ok(map[string]interface{}{"Streams": streams})
	case "DescribeStream":
		if f.describeFailAt > 0 && callNum == f.describeFailAt {
			fail("InternalServerError", "describe stream failed")
			return
		}
		arn, _ := req["StreamArn"].(string)
		f.mu.Lock()
		if after, _ := req["ExclusiveStartShardId"].(string); after != "" {
			arn += "/" + after
		}
		desc, exists := f.describe[arn]
		f.mu.Unlock()
		if !exists {
			fail("ResourceNotFoundException", "stream not found")
			return
		}
		ok(map[string]interface{}{"StreamDescription": desc})
	case "GetShardIterator":
		sid, _ := req["ShardId"].(string)
		typ, _ := req["ShardIteratorType"].(string)
		f.mu.Lock()
		iteratorErr := f.iteratorErrors[sid]
		f.mu.Unlock()
		if iteratorErr {
			fail("InternalServerError", "get shard iterator failed")
			return
		}
		ok(map[string]interface{}{"ShardIterator": "it-" + sid + "-" + typ})
	case "GetRecords":
		if f.failGetRecords {
			fail("InternalServerError", "get records failed")
			return
		}
		it, _ := req["ShardIterator"].(string)
		f.mu.Lock()
		out, exists := f.getRecords[it]
		recordsErr := f.recordsErrors[it]
		f.mu.Unlock()
		if recordsErr {
			fail("InternalServerError", "get records failed")
			return
		}
		if !exists {
			ok(map[string]interface{}{"Records": []interface{}{}})
			return
		}
		ok(out)
	default:
		fail("UnknownOperationException", "unknown target "+target)
	}
}

func newFakeDynamoClients(t *testing.T, f *fakeDynamo) (*dynamodb.DynamoDB, *dynamodbstreams.DynamoDBStreams, func()) {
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
		t.Fatalf("new session: %v", err)
	}
	return dynamodb.New(sess), dynamodbstreams.New(sess), srv.Close
}

func streamARN(table string) string {
	return "arn:aws:dynamodb:us-east-1:123456789012:table/" + table + "/stream/1"
}

func newStream(table string, status string) map[string]interface{} {
	return map[string]interface{}{
		"StreamArn":      streamARN(table),
		"TableName":      table,
		"StreamStatus":   status,
		"StreamViewType": "NEW_AND_OLD_IMAGES",
	}
}

func newDescribe(table, status string, shards ...map[string]interface{}) map[string]interface{} {
	if shards == nil {
		shards = []map[string]interface{}{}
	}
	return map[string]interface{}{
		"StreamArn":      streamARN(table),
		"TableName":      table,
		"StreamStatus":   status,
		"StreamViewType": "NEW_AND_OLD_IMAGES",
		"Shards":         shards,
	}
}

func newShard(id, start string, ending *string) map[string]interface{} {
	rng := map[string]interface{}{"StartingSequenceNumber": start}
	if ending != nil {
		rng["EndingSequenceNumber"] = *ending
	}
	return map[string]interface{}{"ShardId": id, "SequenceNumberRange": rng}
}

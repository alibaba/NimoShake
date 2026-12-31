package strict

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestScalarIdentityEdges(t *testing.T) {
	c := config{}
	if v, ok := c.scalar(&dynamodb.AttributeValue{BOOL: aws.Bool(true)}); !ok || v != true {
		t.Fatalf("bool scalar: %v %v", v, ok)
	}
	if v, ok := c.scalar(nil); ok || v != nil {
		t.Fatalf("nil scalar: %v %v", v, ok)
	}
	if v, ok := c.scalar(&dynamodb.AttributeValue{NULL: aws.Bool(false)}); ok || v != nil {
		t.Fatalf("false null scalar: %v %v", v, ok)
	}

	nan, err := primitive.ParseDecimal128("NaN")
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := identity(nan); ok || v != nil {
		t.Fatalf("NaN decimal identity: %v %v", v, ok)
	}

	if c.fields(nil, bson.M{}, true) {
		t.Fatal("top-level _id must be ObjectID when prefix empty")
	}
	if !c.fields(nil, bson.M{"_id": primitive.NewObjectID()}, true) {
		t.Fatal("plain ObjectID top-level document should match")
	}
	pre := config{Prefix: "pre"}
	if pre.fields(row{"name": {S: aws.String("a")}}, bson.M{"_id": "not-oid"}, true) {
		t.Fatal("prefixed top-level _id must be ObjectID")
	}
}

func TestEqualEdges(t *testing.T) {
	c := config{}
	if c.equal(nil, "x") {
		t.Fatal("nil attribute cannot equal anything")
	}
	if c.equal(&dynamodb.AttributeValue{L: []*dynamodb.AttributeValue{{S: aws.String("a")}}}, bson.A{}) {
		t.Fatal("list length mismatch")
	}
	if c.equal(&dynamodb.AttributeValue{SS: aws.StringSlice([]string{"a"})}, bson.A{}) {
		t.Fatal("set length mismatch")
	}
	if c.equal(&dynamodb.AttributeValue{SS: aws.StringSlice([]string{"a"})}, bson.A{bson.M{}}) {
		t.Fatal("unknown scalar type cannot match")
	}
	if !c.equal(&dynamodb.AttributeValue{BS: [][]byte{{1}, {2}}}, bson.A{primitive.Binary{Data: []byte{2}}, primitive.Binary{Data: []byte{1}}}) {
		t.Fatal("binary set equality")
	}
	if c.equal(&dynamodb.AttributeValue{NS: []*string{nil}}, bson.A{int64(1)}) {
		t.Fatal("nil numeric set element must be rejected")
	}
	if c.equal(&dynamodb.AttributeValue{}, "x") {
		t.Fatal("empty attribute is not a scalar")
	}
}

func TestSelectorAndSourceKeyEdges(t *testing.T) {
	c := config{}
	if _, err := c.selector(row{}, nil); err == nil {
		t.Fatal("empty key schema must fail")
	}
	bin := []byte{1, 2}
	if key := c.sourceKey(bson.M{"pk": primitive.Binary{Subtype: 4, Data: bin}}, []string{"pk"}); key != nil {
		t.Fatalf("non-zero binary subtype accepted: %v", key)
	}
	key := c.sourceKey(bson.M{"pk": primitive.Binary{Data: bin}}, []string{"pk"})
	if key == nil || !reflect.DeepEqual(key["pk"].B, bin) {
		t.Fatalf("binary subtype zero key: %v", key)
	}
	if key := c.sourceKey(bson.M{"pk": int32(5)}, []string{"pk"}); key != nil {
		t.Fatalf("unsupported type accepted: %v", key)
	}
}

func TestKeyNamesAndAssessNilEdges(t *testing.T) {
	if _, err := keyNames([]*dynamodb.KeySchemaElement{nil}); err == nil {
		t.Fatal("nil key element must fail")
	}
	if _, err := keyNames([]*dynamodb.KeySchemaElement{{KeyType: aws.String("RANGE"), AttributeName: aws.String("r")}}); err == nil {
		t.Fatal("missing hash key must fail")
	}
	if _, err := keyNames([]*dynamodb.KeySchemaElement{
		{KeyType: aws.String("HASH"), AttributeName: aws.String("k")},
		{KeyType: aws.String("RANGE"), AttributeName: aws.String("k")},
	}); err == nil {
		t.Fatal("duplicate hash/sort key must fail")
	}
	if _, err := keyNames([]*dynamodb.KeySchemaElement{
		{KeyType: aws.String("HASH"), AttributeName: aws.String("k")},
		{KeyType: aws.String("RANGE"), AttributeName: aws.String("s")},
		{KeyType: aws.String("OTHER"), AttributeName: aws.String("x")},
	}); err == nil {
		t.Fatal("length mismatch must fail")
	}

	desc := &dynamodb.TableDescription{
		GlobalSecondaryIndexes: []*dynamodb.GlobalSecondaryIndexDescription{nil},
		LocalSecondaryIndexes:  []*dynamodb.LocalSecondaryIndexDescription{nil},
	}
	indexes := []index{{Unique: true, Key: bson.D{{Key: "pk", Value: int32(1)}}}}
	a := assess(config{}, desc, []string{"pk"}, "DISABLED", indexes)
	if a.MissingGSIs != 1 || a.MissingLSIs != 1 || !a.needsReview() {
		t.Fatalf("nil index descriptions: %+v", a)
	}
}

type describeFake struct {
	*fixture
	out *dynamodb.DescribeTableOutput
	err error
}

func (d *describeFake) DescribeTable(*dynamodb.DescribeTableInput) (*dynamodb.DescribeTableOutput, error) {
	return d.out, d.err
}

func TestVerifyDescribeAndKeyErrors(t *testing.T) {
	base := &fixture{}
	c := config{}
	for name, tc := range map[string]struct {
		f   *describeFake
		err string
	}{
		"dynamo error": {&describeFake{fixture: base, err: errors.New("down")}, "source table unavailable"},
		"nil output":   {&describeFake{fixture: base}, "source table unavailable"},
		"nil table":    {&describeFake{fixture: base, out: &dynamodb.DescribeTableOutput{}}, "source table unavailable"},
		"inactive": {&describeFake{fixture: base, out: &dynamodb.DescribeTableOutput{Table: &dynamodb.TableDescription{
			TableStatus: aws.String("DELETING"),
		}}}, "source table unavailable"},
	} {
		if _, err := verify(tc.f, tc.f, c, "tbl", func() {}); err == nil || err.Error() != tc.err {
			t.Errorf("%s: err=%v want %q", name, err, tc.err)
		}
	}

	badSchema := &describeFake{
		fixture: base,
		out: &dynamodb.DescribeTableOutput{Table: &dynamodb.TableDescription{
			TableStatus: aws.String("ACTIVE"),
			KeySchema:   []*dynamodb.KeySchemaElement{nil},
		}},
	}
	if _, err := verify(badSchema, badSchema, c, "tbl", func() {}); err == nil {
		t.Fatal("nil key schema must fail verification")
	}
}

func TestVerifyReverseMismatchForUnsupportedKeyType(t *testing.T) {
	c := config{Filter: "pk > :min", Values: "min```S```m"}
	f := fixture{
		source: row{"pk": {S: aws.String("one")}},
		target: []bson.M{
			{"_id": primitive.NewObjectID(), "pk": "one"},
			{"_id": primitive.NewObjectID(), "pk": int32(3)},
		},
	}
	r, err := verify(&f, &f, c, "example", func() {})
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if r.ReverseMismatch != 1 || r.Target != 2 || r.exit(clean) != different {
		t.Fatalf("report=%+v", r)
	}
}

func TestMongoTableEachVisitError(t *testing.T) {
	client, db, cleanup := setupStrictMongo(t, true)
	defer cleanup()
	mt := mongoTable{client.Database(db).Collection("tbl1")}
	if err := mt.each(func(bson.M) error { return errors.New("stop") }); err == nil {
		t.Fatal("visit error must propagate")
	}
}

func TestMongoTableUnreachableErrors(t *testing.T) {
	ctx := context.Background()
	client, err := mongo.Connect(ctx, options.Client().
		ApplyURI("mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=50&connectTimeoutMS=50"))
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	defer client.Disconnect(ctx)
	mt := mongoTable{client.Database("db").Collection("c")}
	if _, err := mt.indexes(); err == nil {
		t.Fatal("indexes on unreachable server must fail")
	}
	if err := mt.each(func(bson.M) error { return nil }); err == nil {
		t.Fatal("each on unreachable server must fail")
	}
}

func TestConfigValidateExtraErrors(t *testing.T) {
	base := config{ID: "db", Target: "uri", Access: "a", Secret: "s", Region: "r", QPS: 1, Batch: 1, Tables: "orders"}
	bad := base
	bad.Prefix = "pre.x"
	if _, err := bad.validate(); err == nil {
		t.Fatal("dot prefix must fail")
	}
	bad = base
	bad.Prefix = "$bad"
	if _, err := bad.validate(); err == nil {
		t.Fatal("dollar prefix must fail")
	}
	bad = base
	bad.Values = "a```N```1"
	if _, err := bad.validate(); err == nil {
		t.Fatal("bindings without filter must fail")
	}
	bad = base
	bad.Filter = "pk = :a"
	bad.Values = "a```N```1~~~a```N```2"
	if _, err := bad.validate(); err == nil {
		t.Fatal("duplicate binding names must fail")
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func newStrictServer(t *testing.T, f *strictFake) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	return srv
}

func TestCommandSessionSetupFailure(t *testing.T) {
	// Session setup failure: an unreadable CA bundle aborts session.NewSession.
	t.Setenv("AWS_CA_BUNDLE", "/nonexistent/ca.pem")
	var out, diag bytes.Buffer
	rc := Command(strictArgs("db", "mongodb://127.0.0.1:27119", "http://127.0.0.1:1"), &out, &diag)
	if rc != incomplete || !bytes.Contains(diag.Bytes(), []byte("DynamoDB session setup failed")) {
		t.Fatalf("session failure: rc=%d diag=%q", rc, diag.String())
	}
}

func TestCommandSetupFailuresAndEncodeError(t *testing.T) {
	// Invalid MongoDB URI makes mongo.Connect fail immediately.
	var out, diag bytes.Buffer
	rc := Command(strictArgs("db", "://bad", "http://127.0.0.1:1"), &out, &diag)
	if rc != incomplete || !bytes.Contains(diag.Bytes(), []byte("MongoDB client setup failed")) {
		t.Fatalf("mongo setup failure: rc=%d diag=%q", rc, diag.String())
	}

	// verify error surfaces as an incomplete table before any JSON output.
	fake := &strictFake{status: "DELETING", ttl: "DISABLED"}
	srv := newStrictServer(t, fake)
	out.Reset()
	diag.Reset()
	rc = Command(strictArgs("db", "mongodb://127.0.0.1:27119", srv.URL), &out, &diag)
	if rc != incomplete || !bytes.Contains(diag.Bytes(), []byte(`table "tbl1" incomplete`)) {
		t.Fatalf("verify failure: rc=%d diag=%q", rc, diag.String())
	}

	// JSON encode failure returns incomplete even when verification is clean.
	cleanFake := &strictFake{
		item:   map[string]interface{}{"_id": map[string]interface{}{"S": "1"}, "name": map[string]interface{}{"S": "alice"}},
		status: "ACTIVE",
		ttl:    "DISABLED",
	}
	cleanSrv := newStrictServer(t, cleanFake)
	_, db, cleanup := setupStrictMongo(t, true)
	defer cleanup()
	diag.Reset()
	rc = Command(strictArgs(db, strictMongoURL(), cleanSrv.URL), failWriter{}, &diag)
	if rc != incomplete {
		t.Fatalf("encode failure rc=%d diag=%q", rc, diag.String())
	}
}

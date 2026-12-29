package strict

import (
	"bytes"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestBSONContract(t *testing.T) {
	c := config{Prefix: "pre"}
	precise := "0.1234567890123456789012345678901234"
	d, err := primitive.ParseDecimal128(precise)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 16)
	src := row{
		"_id":     {N: aws.String("9007199254740993")},
		"amount":  {N: &precise},
		"data":    {B: b},
		"numbers": {NS: aws.StringSlice([]string{"2", "1"})},
		"labels":  {SS: aws.StringSlice([]string{"a", "b"})},
		"list":    {L: []*dynamodb.AttributeValue{{N: aws.String("2")}, {N: aws.String("1")}}},
		"meta":    {M: row{"_id": {S: aws.String("nested")}, "nil": {NULL: aws.Bool(true)}}},
	}
	dst := bson.M{"_id": primitive.NewObjectID(), "pre_id": int64(9007199254740993), "amount": d, "data": primitive.Binary{Data: b},
		"numbers": bson.A{int64(1), int64(2)}, "labels": bson.A{"b", "a"}, "list": bson.A{int64(2), int64(1)},
		"meta": bson.M{"_id": "nested", "nil": nil}}
	if !c.fields(src, dst, true) {
		t.Fatal("strict comparison rejected equivalent BSON")
	}
	for k, v := range (bson.M{"pre_id": float64(9007199254740992), "amount": 0.123, "data": primitive.Binary{Subtype: 4, Data: b},
		"numbers": bson.A{int32(1), int64(2)}, "labels": bson.A{"b", "b"}, "list": bson.A{int64(1), int64(2)}, "meta": bson.M{"_id": "nested"}}) {
		old := dst[k]
		dst[k] = v
		if c.fields(src, dst, true) {
			t.Errorf("missed %s mismatch", k)
		}
		dst[k] = old
	}
	keys := []string{"_id", "amount"}
	selector, err := c.selector(src, keys)
	if err != nil || selector["pre_id"] != dst["pre_id"] || selector["amount"] != d {
		t.Fatal("composite selector", err)
	}
	if !reflect.DeepEqual(c.sourceKey(dst, keys), row{"_id": src["_id"], "amount": src["amount"]}) {
		t.Fatal("reverse composite key")
	}
	src["pre_id"] = src["_id"]
	if c.fields(src, dst, true) {
		t.Fatal("collision")
	}
}

func TestRejectUnsafeSelectors(t *testing.T) {
	c := config{Numbers: "double"}
	if _, ok := c.number("0.5"); !ok {
		t.Fatal("exact double")
	}
	for _, n := range []string{"0.1", "9007199254740993", "NaN", "Inf"} {
		if _, ok := c.number(n); ok {
			t.Fatalf("inexact double %s", n)
		}
	}
	c.Numbers = "exact"
	for _, name := range []string{"foo.bar", "$key"} {
		if _, err := c.selector(row{name: {N: aws.String("5")}}, []string{name}); err == nil {
			t.Errorf("unsafe key %s", name)
		}
	}
	if _, ok := c.number("12345678901234567890123456789012345678"); ok {
		t.Fatal("unrepresentable decimal")
	}
}

func keys(names ...string) []*dynamodb.KeySchemaElement {
	var result []*dynamodb.KeySchemaElement
	for i, name := range names {
		result = append(result, &dynamodb.KeySchemaElement{KeyType: aws.String([]string{"HASH", "RANGE"}[i]), AttributeName: aws.String(name)})
	}
	return result
}

func TestIndexAssessment(t *testing.T) {
	desc := &dynamodb.TableDescription{
		GlobalSecondaryIndexes: []*dynamodb.GlobalSecondaryIndexDescription{{KeySchema: keys("category")}},
		LocalSecondaryIndexes:  []*dynamodb.LocalSecondaryIndexDescription{{KeySchema: keys("_id", "created")}},
	}
	primary := []string{"_id", "version"}
	indexes := []index{
		{Key: bson.D{{Key: "pre_id", Value: int32(1)}, {Key: "version", Value: int32(1)}}, Unique: true},
		{Key: bson.D{{Key: "category", Value: int32(-1)}}},
		{Key: bson.D{{Key: "pre_id", Value: int32(1)}, {Key: "created", Value: int32(1)}}},
	}
	c := config{Prefix: "pre"}
	if assess(c, desc, primary, "DISABLED", indexes).needsReview() {
		t.Fatal("matching key coverage")
	}
	if !assess(c, desc, primary, "ENABLED", indexes).needsReview() {
		t.Fatal("TTL needs a date mapping")
	}
	indexes[0].Unique = false
	indexes[1].Partial = bson.M{"status": "active"}
	indexes[2].Key[0], indexes[2].Key[1] = indexes[2].Key[1], indexes[2].Key[0]
	indexes[2].TTL = int32(0)
	a := assess(c, desc, primary, "DISABLED", indexes)
	if a.UniquePrimary || a.TargetTTLIndexes != 1 || a.MissingGSIs != 1 || a.MissingLSIs != 1 || !a.needsReview() {
		t.Fatalf("%+v", a)
	}
}

type fixture struct {
	source       row
	target       []bson.M
	fail         string
	scans, reads int
}

func (f *fixture) DescribeTable(*dynamodb.DescribeTableInput) (*dynamodb.DescribeTableOutput, error) {
	return &dynamodb.DescribeTableOutput{Table: &dynamodb.TableDescription{TableStatus: aws.String("ACTIVE"), KeySchema: keys("pk")}}, nil
}
func (f *fixture) DescribeTimeToLive(*dynamodb.DescribeTimeToLiveInput) (*dynamodb.DescribeTimeToLiveOutput, error) {
	if f.fail == "ttl" {
		return nil, errors.New("denied")
	}
	return &dynamodb.DescribeTimeToLiveOutput{TimeToLiveDescription: &dynamodb.TimeToLiveDescription{TimeToLiveStatus: aws.String("DISABLED")}}, nil
}
func (f *fixture) Scan(in *dynamodb.ScanInput) (*dynamodb.ScanOutput, error) {
	f.scans++
	if !aws.BoolValue(in.ConsistentRead) || in.FilterExpression == nil || in.ExpressionAttributeValues[":min"] == nil {
		return nil, errors.New("wrong scope")
	}
	first := &dynamodb.ScanOutput{Count: aws.Int64(0), ScannedCount: aws.Int64(1), LastEvaluatedKey: row{"pk": {S: aws.String("out")}}}
	if f.scans == 1 || f.fail == "repeat" {
		return first, nil
	}
	out := &dynamodb.ScanOutput{Count: aws.Int64(1), ScannedCount: aws.Int64(1), Items: []row{f.source}}
	if f.fail == "page" {
		out.Items = nil
	}
	return out, nil
}
func (f *fixture) GetItem(in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
	f.reads++
	if !aws.BoolValue(in.ConsistentRead) || f.fail == "get" {
		return nil, errors.New("read error")
	}
	if original := f.source["pk"]; original != nil && original.N != nil {
		// GetItem must use the original decimal key, not another decimal
		// that happens to round to the same double.
		if aws.StringValue(in.Key["pk"].N) != *original.N {
			return &dynamodb.GetItemOutput{}, nil
		}
		return &dynamodb.GetItemOutput{Item: f.source}, nil
	}
	if aws.StringValue(in.Key["pk"].S) == "extra" {
		return &dynamodb.GetItemOutput{}, nil
	}
	return &dynamodb.GetItemOutput{Item: row{"pk": in.Key["pk"]}}, nil
}
func (f *fixture) indexes() ([]index, error) {
	if f.fail == "indexes" {
		return nil, errors.New("missing")
	}
	return []index{{Unique: true, Key: bson.D{{Key: "pk", Value: int32(1)}}}}, nil
}
func (f *fixture) lookup(q bson.M) (bson.M, error) {
	if f.fail == "lookup" {
		return nil, errors.New("failed")
	}
	for _, d := range f.target {
		if d["pk"] == q["pk"] {
			return d, nil
		}
	}
	return nil, nil
}
func (f *fixture) each(visit func(bson.M) error) error {
	for _, d := range f.target {
		if err := visit(d); err != nil {
			return err
		}
	}
	if f.fail == "cursor" {
		return errors.New("interrupted")
	}
	return nil
}

func TestDoubleKeyBothDirections(t *testing.T) {
	c := config{Numbers: "double", Filter: "pk > :min", Values: "min```N```0"}
	for _, tc := range []struct {
		source string
		target float64
		exact  bool
	}{
		{"1000000000000000128", 1000000000000000128, true},
		{"1.000000000931322574615478515625", 1 + 1.0/(1<<30), true},
		{"9007199254740993", 9007199254740992, false},
		{"0.1", 0.1, false},
	} {
		f := fixture{
			source: row{"pk": {N: aws.String(tc.source)}},
			target: []bson.M{{"_id": primitive.NewObjectID(), "pk": tc.target}},
		}
		r, err := verify(&f, &f, c, "example", func() {})
		if tc.exact {
			if err != nil || r.exit(clean) != clean || f.reads != 1 {
				t.Errorf("key %s: report=%+v reads=%d err=%v", tc.source, r, f.reads, err)
			}
		} else if err == nil || f.reads != 0 {
			t.Errorf("accepted rounded key %s", tc.source)
		}
	}
}

func TestInvalidDoubleSourceKeys(t *testing.T) {
	c := config{Numbers: "double"}
	for _, x := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), 0.1, math.SmallestNonzeroFloat64, math.MaxFloat64} {
		if key := c.sourceKey(bson.M{"pk": x}, []string{"pk"}); key != nil {
			t.Errorf("accepted %v as a DynamoDB key", x)
		}
	}
	for _, x := range []float64{0, -0.5, -1000000000000000128} {
		if key := c.sourceKey(bson.M{"pk": x}, []string{"pk"}); key == nil {
			t.Errorf("rejected exact key %v", x)
		}
	}
}

func TestBothDirections(t *testing.T) {
	c := config{Filter: "pk > :min", Values: "min```S```m"}
	for _, tc := range []struct {
		names []string
		code  int
	}{
		{[]string{"one"}, clean}, {nil, different}, {[]string{"one", "extra"}, different},
		{[]string{"one", "filtered"}, different}, {[]string{"filtered"}, different},
	} {
		f := fixture{source: row{"pk": {S: aws.String("one")}}}
		for _, name := range tc.names {
			f.target = append(f.target, bson.M{"_id": primitive.NewObjectID(), "pk": name})
		}
		r, e := verify(&f, &f, c, "example", func() {})
		if e != nil || f.scans != 2 || f.reads != len(f.target) || r.exit(clean) != tc.code || r.exit(different) != different {
			t.Errorf("rows=%v report=%+v err=%v", tc.names, r, e)
		}
	}
	for _, stage := range []string{"indexes", "ttl", "page", "repeat", "get", "lookup", "cursor"} {
		f := fixture{fail: stage, source: row{"pk": {S: aws.String("one")}}, target: []bson.M{{"_id": primitive.NewObjectID(), "pk": "one"}}}
		if _, e := verify(&f, &f, c, "example", func() {}); e == nil {
			t.Errorf("accepted %s", stage)
		}
	}
	if (report{}).exit(clean) != review {
		t.Fatal("empty scope should require review")
	}
}

func TestScopeAndDiagnostics(t *testing.T) {
	c := config{ID: "db", Target: "uri", Access: "access", Secret: "secret", Region: "region", QPS: 1, Batch: 1, Tables: "orders; customers"}
	names, err := c.validate()
	if err != nil || !reflect.DeepEqual(names, []string{"orders", "customers"}) {
		t.Fatal(names, err)
	}
	for _, names := range []string{"", "orders;", "orders; orders"} {
		c.Tables = names
		if _, err := c.validate(); err == nil {
			t.Errorf("unsafe scope %q", names)
		}
	}
	var log bytes.Buffer
	if Command([]string{"--sourceSecretAccessKey=marker", "--sample=-1"}, &log, &log) != incomplete || bytes.Contains(log.Bytes(), []byte("marker")) {
		t.Fatal("invalid argument handling")
	}
}

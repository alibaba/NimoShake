package checker

import (
	"testing"

	shakeUtils "nimo-shake/common"
	shakeConf "nimo-shake/configure"
	"nimo-shake/protocol"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestExactComparison(t *testing.T) {
	a, _ := primitive.ParseDecimal128("0.100000000000000000000000000000001")
	b, _ := primitive.ParseDecimal128("0.100000000000000000000000000000002")
	x := []interface{}{"left", "right"}
	y := []interface{}{"right", "left"}
	if equalValue(x, y) || !equalValue(protocol.Set(x), y) || equalValue(protocol.Set(x), []interface{}{"left", "left"}) {
		t.Fatal("list or set")
	}
	if equalValue(a, b) || equalValue(int64(9007199254740993), float64(9007199254740992)) || equalValue(1, "1") || equalValue(false, 0) || !equalValue(int32(13), int64(13)) {
		t.Fatal("precision")
	}
	src := map[string]interface{}{"_id": "source"}
	dest := map[string]interface{}{"_id": "other"}
	if interIsEqual(src, dest) || src["_id"] == nil || !interIsEqual(map[string]interface{}{}, dest) {
		t.Fatal("id")
	}
	if equalValue(map[string]interface{}{"n": nil}, map[string]interface{}{"m": nil}) {
		t.Fatal("missing is not null")
	}
	k, e := keyAttribute(a)
	if e != nil || *k.N != a.String() {
		t.Fatal("decimal key")
	}
}

func TestReverseKeysAndScope(t *testing.T) {
	old := shakeConf.Options.ConvertId
	defer func() { shakeConf.Options.ConvertId = old }()
	shakeConf.Options.ConvertId = "src"
	dc := &DocumentChecker{
		converter:          new(protocol.MTypeConverter),
		primaryKeyWithType: KeyUnion{name: "_id", tp: "N"},
		sortKeyWithType:    KeyUnion{name: "sk", tp: "N"},
	}
	const decimal = "0.1234567890123456789012345678901234"
	row := map[string]*dynamodb.AttributeValue{
		"_id":    {N: aws.String("9007199254740993")},
		"sk":     {N: aws.String(decimal)},
		"age":    {N: aws.String("11")},
		"labels": {SS: aws.StringSlice([]string{"a", "b"})},
	}
	match, err := shakeUtils.CompileFilter("age > :min", "min```N```10")
	if err != nil {
		t.Fatal(err)
	}
	src, err := dc.sourceDocument(row, match)
	if err != nil {
		t.Fatal(err)
	}
	sk, err := primitive.ParseDecimal128(decimal)
	if err != nil {
		t.Fatal(err)
	}
	target := map[string]interface{}{
		"_id": primitive.NewObjectID(), "src_id": int64(9007199254740993),
		"sk": sk, "age": int32(11), "labels": []interface{}{"b", "a"},
	}
	if !interIsEqual(src, target) {
		t.Fatal("source shape or precision lost in reverse check")
	}
	query, err := dc.mongoKey(src.(map[string]interface{}))
	if err != nil || len(query) != 2 || query["src_id"] != target["src_id"] || query["sk"] != sk {
		t.Fatal("incorrect forward key", query, err)
	}
	key, err := dc.dynamoKey(target)
	if err != nil || len(key) != 2 || key["_id"] == nil || key["sk"] == nil ||
		aws.StringValue(key["_id"].N) != "9007199254740993" || aws.StringValue(key["sk"].N) != decimal {
		t.Fatal("incorrect reverse key", key, err)
	}
	if _, err := dc.sourceDocument(nil, match); err == nil {
		t.Fatal("missing source item")
	}
	row["age"].N = aws.String("9")
	if _, err := dc.sourceDocument(row, match); err == nil {
		t.Fatal("filtered-out item on target")
	}
	delete(target, "src_id")
	if _, err := dc.dynamoKey(target); err == nil {
		t.Fatal("missing converted key")
	}
}

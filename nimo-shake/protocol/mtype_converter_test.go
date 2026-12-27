package protocol

import (
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	conf "nimo-shake/configure"
)

func TestMChangeBSONRoundTrip(t *testing.T) {
	old := conf.Options.ConvertId
	defer func() { conf.Options.ConvertId = old }()
	conf.Options.ConvertId = "pre"
	const amount = "12345678901234567890.12345678901234"
	item := map[string]*dynamodb.AttributeValue{
		"_id":    {N: aws.String("9007199254740993")},
		"prices": {NS: aws.StringSlice([]string{"1", "1.5", amount})},
		"info": {M: map[string]*dynamodb.AttributeValue{
			"_id":  {S: aws.String("inner")},
			"data": {L: []*dynamodb.AttributeValue{{NULL: aws.Bool(true)}, {B: []byte{42}}, {M: map[string]*dynamodb.AttributeValue{}}}},
		}},
	}
	raw, err := new(MTypeConverter).Run(item)
	if err != nil {
		t.Fatal(err)
	}
	fields := raw.(RawData).Data.(map[string]interface{})
	if _, ok := fields["prices"].(Set); !ok {
		t.Fatal("lost set metadata before verification")
	}
	encoded, err := bson.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	var doc bson.M
	if err := bson.Unmarshal(encoded, &doc); err != nil {
		t.Fatal(err)
	}
	if doc["pre_id"] != int64(9007199254740993) {
		t.Fatalf("incorrect key: %#v", doc["pre_id"])
	}
	prices := doc["prices"].(primitive.A)
	if len(prices) != 3 || prices[0] != int64(1) || prices[1].(primitive.Decimal128).String() != "1.5" || prices[2].(primitive.Decimal128).String() != amount {
		t.Fatalf("wrong numbers: %#v", prices)
	}
	info := doc["info"].(bson.M)
	data := info["data"].(primitive.A)
	if info["_id"] != "inner" || data[0] != nil || data[1].(primitive.Binary).Data[0] != 42 || len(data[2].(bson.M)) != 0 {
		t.Fatalf("lost nested data: %#v", info)
	}
}

func TestMChangeNumberBoundaries(t *testing.T) {
	for _, s := range []string{"9223372036854775808", "-9223372036854775809", "0.1234567890123456789012345678901234"} {
		v, err := number(s)
		if err != nil || v.(primitive.Decimal128).String() != s {
			t.Fatalf("%s: %v (%v)", s, v, err)
		}
	}
	for _, s := range []string{"99999999999999999999999999999999999999", "NaN", "Infinity"} {
		if _, err := number(s); err == nil {
			t.Fatalf("accepted %s", s)
		}
	}
}

func TestRejectIDCollision(t *testing.T) {
	old := conf.Options.ConvertId
	defer func() { conf.Options.ConvertId = old }()
	conf.Options.ConvertId = "pre"
	row := map[string]*dynamodb.AttributeValue{
		"_id":    {S: aws.String("first")},
		"pre_id": {S: aws.String("second")},
	}
	for _, c := range []Converter{new(MTypeConverter), new(TypeConverter), new(RawConverter)} {
		if _, err := c.Run(row); err == nil {
			t.Errorf("%T silently overwrote pre_id", c)
		}
	}
}

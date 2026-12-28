package protocol

import (
	"testing"

	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	bson2 "go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestNewConverter(t *testing.T) {
	assert.IsType(t, &RawConverter{}, NewConverter("raw"))
	assert.IsType(t, &TypeConverter{}, NewConverter("change"))
	assert.IsType(t, &MTypeConverter{}, NewConverter("mchange"))
	assert.IsType(t, &SameConverter{}, NewConverter("same"))
	assert.Nil(t, NewConverter("unknown"))
}

func TestSameConverter(t *testing.T) {
	src := map[string]*dynamodb.AttributeValue{
		"id": {S: aws.String("1")},
	}
	sc := new(SameConverter)
	out, err := sc.Run(src)
	assert.NoError(t, err)
	assert.Equal(t, src, out)
}

func TestMTypeConverter(t *testing.T) {
	old := conf.Options.ConvertId
	defer func() { conf.Options.ConvertId = old }()
	conf.Options.ConvertId = "pre"

	src := map[string]*dynamodb.AttributeValue{
		"_id":        {S: aws.String("id1")},
		"name":       {S: aws.String("alice")},
		"age":        {N: aws.String("30")},
		"tags":       {SS: []*string{aws.String("a"), aws.String("b")}},
		"nested":     {M: map[string]*dynamodb.AttributeValue{"k": {S: aws.String("v")}}},
		"nullable":   {NULL: aws.Bool(true)},
		"enabled":    {BOOL: aws.Bool(false)},
		"binaryData": {B: []byte{1, 2, 3}},
	}
	conv := new(MTypeConverter)
	out, err := conv.Run(src)
	assert.NoError(t, err)
	rd, ok := out.(RawData)
	assert.True(t, ok)
	assert.Greater(t, rd.Size, 0)
	data := rd.Data.(map[string]interface{})
	assert.Equal(t, "id1", data["pre_id"])
	_, hasID := data["_id"]
	assert.False(t, hasID)
	assert.Equal(t, "alice", data["name"])
	assert.Equal(t, nil, data["nullable"])
	assert.Equal(t, false, data["enabled"])

	// Empty top-level images must not turn into empty replacements.
	_, err = conv.Run(map[string]*dynamodb.AttributeValue{})
	assert.Error(t, err)
	assert.Equal(t, int64(30), data["age"])
}

func TestRawConverterEdges(t *testing.T) {
	rc := new(RawConverter)
	_, err := rc.Run(map[string]*dynamodb.AttributeValue{})
	assert.Error(t, err)

	old := conf.Options.ConvertId
	defer func() { conf.Options.ConvertId = old }()
	conf.Options.ConvertId = "pre"
	out, err := rc.Run(map[string]*dynamodb.AttributeValue{
		"_id": {S: aws.String("x")},
	})
	assert.NoError(t, err)
	assert.Equal(t, bson2.M{"pre_id": bson2.M{"S": "x"}}, out.(RawData).Data)
}

func TestTypeConverterEdges(t *testing.T) {
	tc := new(TypeConverter)
	_, err := tc.Run(map[string]*dynamodb.AttributeValue{})
	assert.Error(t, err)

	old := conf.Options.ConvertId
	defer func() { conf.Options.ConvertId = old }()
	conf.Options.ConvertId = "p_"

	src := map[string]*dynamodb.AttributeValue{
		"_id":      {S: aws.String("x")},
		"decimal":  {N: aws.String("12.5")},
		"decimals": {NS: []*string{aws.String("1.5"), aws.String("2.5")}},
		"mixedNS":  {NS: []*string{aws.String("1"), aws.String("2.5")}},
	}
	out, err := tc.Run(src)
	assert.NoError(t, err)
	val, err := primitive.ParseDecimal128("12.5")
	assert.NoError(t, err)
	data := out.(RawData).Data.(bson2.M)
	assert.Equal(t, "x", data["p__id"])
	assert.Equal(t, val, data["decimal"])
	assert.Equal(t, []primitive.Decimal128{mustDecimal(t, "1.5"), mustDecimal(t, "2.5")}, data["decimals"])
	// mixed NS must not panic; all values become Decimal128
	assert.Equal(t, []primitive.Decimal128{mustDecimal(t, "1"), mustDecimal(t, "2.5")}, data["mixedNS"])
}

func mustDecimal(t *testing.T, s string) primitive.Decimal128 {
	t.Helper()
	v, err := primitive.ParseDecimal128(s)
	assert.NoError(t, err)
	return v
}

func TestTypeConverterNumberSets(t *testing.T) {
	for _, values := range [][]string{
		{"1", "9007199254740993"},
		{"2.5", "9007199254740993"},
		{"9007199254740993", "2.5"},
	} {
		out, err := new(TypeConverter).Run(map[string]*dynamodb.AttributeValue{
			"prices": {NS: aws.StringSlice(values)},
		})
		if err != nil {
			t.Fatal(err)
		}
		assert.Equal(t, []primitive.Decimal128{
			mustDecimal(t, values[0]), mustDecimal(t, values[1]),
		}, out.(RawData).Data.(bson2.M)["prices"])
	}
	// Do not fall back to a rounded float for an unrepresentable set member.
	_, err := new(TypeConverter).Run(map[string]*dynamodb.AttributeValue{
		"prices": {NS: aws.StringSlice([]string{"1", "12345678901234567890123456789012345"})},
	})
	assert.Error(t, err)
}

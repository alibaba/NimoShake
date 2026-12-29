package protocol

import (
	"testing"

	conf "nimo-shake/configure"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	bson2 "go.mongodb.org/mongo-driver/bson"
)

func TestRawConverterValidation(t *testing.T) {
	rc := new(RawConverter)

	// nil attribute
	_, err := rc.Run(map[string]*dynamodb.AttributeValue{"x": nil})
	assert.Error(t, err)

	// nil child inside a list
	_, err = rc.Run(map[string]*dynamodb.AttributeValue{
		"x": {L: []*dynamodb.AttributeValue{nil}},
	})
	assert.Error(t, err)

	// empty input parses to nil
	_, err = rc.Run(map[string]*dynamodb.AttributeValue{})
	assert.Error(t, err)

	// _id collision after conversion
	old := conf.Options.ConvertId
	conf.Options.ConvertId = "pre"
	defer func() { conf.Options.ConvertId = old }()
	_, err = rc.Run(map[string]*dynamodb.AttributeValue{
		"_id":    {S: aws.String("a")},
		"pre_id": {S: aws.String("b")},
	})
	assert.Error(t, err)

	// nested map collision is detected recursively
	_, err = rc.Run(map[string]*dynamodb.AttributeValue{
		"outer": {M: map[string]*dynamodb.AttributeValue{
			"_id":    {S: aws.String("a")},
			"pre_id": {S: aws.String("b")},
		}},
	})
	assert.Error(t, err)
}

func TestRawConverterValid(t *testing.T) {
	rc := new(RawConverter)
	out, err := rc.Run(map[string]*dynamodb.AttributeValue{
		"a": {S: aws.String("x")},
		"n": {N: aws.String("5")},
	})
	assert.NoError(t, err)
	data := out.(RawData).Data.(bson2.M)
	assert.Equal(t, bson2.M{"S": "x"}, data["a"])
	assert.Equal(t, bson2.M{"N": "5"}, data["n"])
}

func TestCheckRawValueNil(t *testing.T) {
	assert.Error(t, checkRawValue(nil))
	assert.NoError(t, checkRawValue(&dynamodb.AttributeValue{S: aws.String("ok")}))
}

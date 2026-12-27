package checker

import (
	"fmt"
	"math/big"
	"reflect"
	"strconv"

	"nimo-shake/protocol"

	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/aws/aws-sdk-go/service/dynamodb/dynamodbattribute"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// Compare numeric values without first rounding large integers or decimals to float64.
func rational(v interface{}) (*big.Rat, bool) {
	switch n := v.(type) {
	case primitive.Decimal128:
		return new(big.Rat).SetString(n.String())
	case int, int32, int64:
		return new(big.Rat).SetInt64(reflect.ValueOf(v).Int()), true
	case float32, float64:
		r := new(big.Rat).SetFloat64(reflect.ValueOf(v).Float())
		return r, r != nil
	}
	return nil, false
}

func equalValue(src, dst interface{}) bool {
	if x, ok := rational(src); ok {
		y, numeric := rational(dst)
		return numeric && x.Cmp(y) == 0
	}
	switch a := src.(type) {
	case map[string]interface{}:
		b, ok := dst.(map[string]interface{})
		if !ok || len(a) != len(b) {
			return false
		}
		for k, v := range a {
			w, present := b[k]
			if !present || !equalValue(v, w) {
				return false
			}
		}
		return true
	case []interface{}:
		b, ok := dst.([]interface{})
		if !ok || len(a) != len(b) {
			return false
		}
		for i, v := range a {
			if !equalValue(v, b[i]) {
				return false
			}
		}
		return true
	case protocol.Set:
		// MongoDB stores both Lists and Sets as arrays. Only Sets can be reordered.
		b, ok := dst.([]interface{})
		if !ok || len(a) != len(b) {
			return false
		}
		seen := make(map[string]int, len(a))
		key := func(v interface{}) string {
			if n, ok := rational(v); ok {
				return "n" + n.RatString()
			}
			return fmt.Sprintf("%T:%v", v, v)
		}
		for _, v := range a {
			seen[key(v)]++
		}
		for _, v := range b {
			k := key(v)
			if seen[k] == 0 {
				return false
			}
			seen[k]--
		}
		return true
	default:
		return reflect.DeepEqual(src, dst)
	}
}

func interIsEqual(src, dst interface{}) bool {
	a, ok := src.(map[string]interface{})
	b, ok2 := dst.(map[string]interface{})
	if !ok || !ok2 {
		return false
	}
	// Ignore an automatically generated MongoDB _id, never a source _id.
	if _, exists := a["_id"]; exists {
		return equalValue(a, b)
	}
	clean := make(map[string]interface{}, len(b))
	for k, v := range b {
		if k != "_id" {
			clean[k] = v
		}
	}
	return equalValue(a, clean)
}

func keyAttribute(v interface{}) (*dynamodb.AttributeValue, error) {
	if v == nil {
		return nil, fmt.Errorf("missing document key")
	}
	if d, ok := v.(primitive.Decimal128); ok {
		s := d.String()
		return &dynamodb.AttributeValue{N: &s}, nil
	}
	if d, ok := v.(float64); ok {
		s := strconv.FormatFloat(d, 'g', -1, 64)
		return &dynamodb.AttributeValue{N: &s}, nil
	}
	return dynamodbattribute.Marshal(v)
}

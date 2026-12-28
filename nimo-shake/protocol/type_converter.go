package protocol

import (
	"fmt"

	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// change uses Decimal128 for numbers and typed slices for sets.
type TypeConverter struct{}

func decimal(s string) (primitive.Decimal128, error) {
	n, e := primitive.ParseDecimal128(s)
	if e != nil || n.IsNaN() || n.IsInf() != 0 {
		return n, fmt.Errorf("number cannot be represented exactly as BSON Decimal128")
	}
	return n, nil
}

// Keep the legacy change layout (typed sets and recursive _id mapping).
func typedFields(input map[string]*dynamodb.AttributeValue) (bson.M, error) {
	out, err := convertFields(input, true, typedValue)
	return bson.M(out), err
}

func typedValue(a *dynamodb.AttributeValue) (interface{}, error) {
	if a == nil {
		return nil, fmt.Errorf("nil attribute")
	}
	switch {
	case a.N != nil:
		return decimal(*a.N)
	case a.M != nil:
		return typedFields(a.M)
	case a.L != nil:
		l := make([]interface{}, len(a.L))
		for i, v := range a.L {
			n, e := typedValue(v)
			if e != nil {
				return nil, e
			}
			l[i] = n
		}
		return l, nil
	case a.NS != nil:
		l := make([]primitive.Decimal128, len(a.NS))
		for i, v := range a.NS {
			if v == nil {
				return nil, fmt.Errorf("nil number")
			}
			n, e := decimal(*v)
			if e != nil {
				return nil, e
			}
			l[i] = n
		}
		return l, nil
	case a.SS != nil:
		l := make([]string, len(a.SS))
		for i, v := range a.SS {
			if v == nil {
				return nil, fmt.Errorf("nil string")
			}
			l[i] = *v
		}
		return l, nil
	case a.BS != nil:
		return a.BS, nil
	case a.NULL != nil && !*a.NULL:
		return false, nil
	default:
		return convertAttribute(a)
	}
}

func (*TypeConverter) Run(input map[string]*dynamodb.AttributeValue) (interface{}, error) {
	if len(input) == 0 {
		return RawData{}, fmt.Errorf("missing image or key")
	}
	data, e := typedFields(input)
	if e != nil {
		return RawData{}, e
	}
	encoded, e := bson.Marshal(data)
	if e != nil {
		return RawData{}, e
	}
	return RawData{Size: len(encoded), Data: data}, nil
}

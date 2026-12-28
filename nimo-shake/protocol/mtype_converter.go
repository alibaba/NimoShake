package protocol

import (
	"fmt"
	"strconv"

	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"

	conf "nimo-shake/configure"
)

// MChangeFormat identifies the on-disk BSON mapping, independent of the binary version.
const MChangeFormat = "mchange-exact-v1"

type MTypeConverter struct{}

// Set encodes as a BSON array. The checker retains the source shape until comparison.
type Set []interface{}

// Unmarshalling into interface{} decodes numbers as float64 by default.
// Even two adjacent partition keys can then produce the same selector.
func number(s string) (interface{}, error) {
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n, nil
	}
	return decimal(s)
}

func convertFields(input map[string]*dynamodb.AttributeValue, root bool, convert func(*dynamodb.AttributeValue) (interface{}, error)) (map[string]interface{}, error) {
	out := make(map[string]interface{}, len(input))
	for k, v := range input {
		if root {
			k = conf.ConvertIdFunc(k)
		}
		if _, ok := out[k]; ok {
			return nil, fmt.Errorf("field name collision after _id conversion")
		}
		value, err := convert(v)
		if err != nil {
			return nil, fmt.Errorf("field %q: %w", k, err)
		}
		out[k] = value
	}
	return out, nil
}

func convertAttribute(a *dynamodb.AttributeValue) (interface{}, error) {
	if a == nil {
		return nil, fmt.Errorf("nil attribute")
	}
	switch {
	case a.S != nil:
		return *a.S, nil
	case a.N != nil:
		return number(*a.N)
	case a.B != nil:
		return a.B, nil
	case a.BOOL != nil:
		return *a.BOOL, nil
	case a.NULL != nil && *a.NULL:
		return nil, nil
	case a.M != nil:
		return convertFields(a.M, false, convertAttribute)
	case a.L != nil:
		values := make([]interface{}, 0, len(a.L))
		for _, item := range a.L {
			v, e := convertAttribute(item)
			if e != nil {
				return nil, e
			}
			values = append(values, v)
		}
		return values, nil
	case a.NS != nil || a.SS != nil || a.BS != nil:
		values := Set{}
		for _, v := range a.NS {
			if v == nil {
				return nil, fmt.Errorf("nil number")
			}
			n, e := number(*v)
			if e != nil {
				return nil, e
			}
			values = append(values, n)
		}
		for _, v := range a.SS {
			if v == nil {
				return nil, fmt.Errorf("nil string")
			}
			values = append(values, *v)
		}
		for _, v := range a.BS {
			values = append(values, v)
		}
		return values, nil
	}
	return nil, fmt.Errorf("unsupported attribute")
}

func (*MTypeConverter) Run(input map[string]*dynamodb.AttributeValue) (interface{}, error) {
	if len(input) == 0 {
		return RawData{}, fmt.Errorf("missing image or key")
	}
	out, err := convertFields(input, true, convertAttribute)
	if err != nil {
		return RawData{}, err
	}
	encoded, err := bson.Marshal(out)
	if err != nil {
		return RawData{}, err
	}
	return RawData{Size: len(encoded), Data: out}, nil
}

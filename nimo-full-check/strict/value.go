package strict

import (
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go/service/dynamodb"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type row = map[string]*dynamodb.AttributeValue

func (c config) mapped(name string) string {
	if name == "_id" {
		return c.Prefix + name
	}
	return name
}

// Never build a lookup selector from a rounded source number, even when
// checking a legacy migration that used doubles.
func (c config) number(s string) (interface{}, bool) {
	if c.Numbers == "double" {
		f, err := strconv.ParseFloat(s, 64)
		r, ok := new(big.Rat).SetString(s)
		return f, err == nil && ok && new(big.Rat).SetFloat64(f).Cmp(r) == 0
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return i, true
	}
	d, err := primitive.ParseDecimal128(s)
	return d, err == nil && !d.IsNaN() && d.IsInf() == 0
}

func (c config) scalar(v *dynamodb.AttributeValue) (interface{}, bool) {
	if v != nil {
		switch {
		case v.N != nil:
			return c.number(*v.N)
		case v.S != nil:
			return *v.S, true
		case v.B != nil:
			return primitive.Binary{Data: v.B}, true
		case v.BOOL != nil:
			return *v.BOOL, true
		case v.NULL != nil && *v.NULL:
			return nil, true
		}
	}
	return nil, false
}

// Scalar identities include the BSON type. Preserve the binary subtype even
// if two byte sequences happen to be identical.
func identity(v interface{}) (interface{}, bool) {
	switch x := v.(type) {
	case primitive.Binary:
		return struct {
			Subtype byte
			Data    string
		}{x.Subtype, string(x.Data)}, true
	case primitive.Decimal128:
		r, ok := new(big.Rat).SetString(x.String())
		if !ok {
			return nil, false
		}
		type decimal string
		return decimal(r.RatString()), true
	case string, int64, float64, bool, nil:
		return x, true
	default:
		return nil, false
	}
}

func (c config) fields(src row, dst bson.M, top bool) bool {
	if top && c.Prefix != "" && src["_id"] != nil && src[c.mapped("_id")] != nil {
		return false
	}
	expected := len(src)
	if top && (c.Prefix != "" || src["_id"] == nil) {
		if _, ok := dst["_id"].(primitive.ObjectID); !ok {
			return false
		}
		expected++
	}
	if len(dst) != expected {
		return false
	}
	for name, attr := range src {
		if top {
			name = c.mapped(name)
		}
		v, ok := dst[name]
		if !ok || !c.equal(attr, v) {
			return false
		}
	}
	return true
}

func (c config) equal(attr *dynamodb.AttributeValue, dst interface{}) bool {
	if attr == nil {
		return false
	}
	if attr.M != nil {
		m, ok := dst.(bson.M)
		return ok && c.fields(attr.M, m, false)
	}
	if attr.L != nil {
		a, ok := dst.(bson.A)
		if !ok || len(a) != len(attr.L) {
			return false
		}
		for i, v := range attr.L {
			if !c.equal(v, a[i]) {
				return false
			}
		}
		return true
	}
	if attr.SS != nil || attr.NS != nil || attr.BS != nil {
		a, ok := dst.(bson.A)
		if !ok || len(a) != len(attr.SS)+len(attr.NS)+len(attr.BS) {
			return false
		}
		frequencies := make(map[interface{}]int, len(a))
		for _, v := range a {
			key, ok := identity(v)
			if !ok {
				return false
			}
			frequencies[key]++
		}
		for i := range a {
			var value dynamodb.AttributeValue
			switch {
			case attr.SS != nil:
				value.S = attr.SS[i]
			case attr.NS != nil:
				value.N = attr.NS[i]
			case attr.BS != nil:
				value.B = attr.BS[i]
			}
			scalar, ok := c.scalar(&value)
			if !ok {
				return false
			}
			key, ok := identity(scalar)
			if !ok || frequencies[key] == 0 {
				return false
			}
			frequencies[key]--
		}
		return true
	}
	scalar, ok := c.scalar(attr)
	if !ok {
		return false
	}
	x, xok := identity(scalar)
	y, yok := identity(dst)
	return xok && yok && x == y
}

func (c config) selector(item row, keys []string) (bson.M, error) {
	query := bson.M{}
	for _, name := range keys {
		v, ok := c.scalar(item[name])
		if !ok || v == nil {
			return nil, fmt.Errorf("unrepresentable primary key")
		}
		field := c.mapped(name)
		if field == "" || strings.ContainsAny(field, ".\x00") || strings.HasPrefix(field, "$") {
			return nil, fmt.Errorf("unsupported primary key name")
		}
		query[field] = v
	}
	if len(query) != len(keys) || len(keys) == 0 {
		return nil, fmt.Errorf("invalid mapped key schema")
	}
	return query, nil
}

func (c config) sourceKey(doc bson.M, keys []string) row {
	key := row{}
	for _, name := range keys {
		var attr dynamodb.AttributeValue
		switch x := doc[c.mapped(name)].(type) {
		case string:
			attr.S = &x
		case primitive.Binary:
			if x.Subtype != 0 {
				return nil
			}
			attr.B = x.Data
		case float64:
			// The shortest round-trip decimal can name a different DynamoDB
			// key. Use its full 38-digit precision and reject any rounding
			// with the same exactness check as the forward selector.
			n := strconv.FormatFloat(x, 'g', 38, 64)
			if value, ok := c.number(n); !ok || value != x {
				return nil
			}
			attr.N = &n
		case int64, primitive.Decimal128:
			n := fmt.Sprint(x)
			attr.N = &n
		default:
			return nil
		}
		key[name] = &attr
	}
	return key
}

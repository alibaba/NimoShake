package protocol

import (
	"reflect"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/dynamodb"
	"github.com/stretchr/testify/assert"
	bson2 "go.mongodb.org/mongo-driver/bson"
)

func TestRawDFSEdgeKinds(t *testing.T) {
	rc := new(RawConverter)

	if out := rc.dfs(reflect.Value{}); out != nil {
		t.Fatalf("invalid value: %#v", out)
	}

	var iface interface{}
	v := reflect.ValueOf(&iface).Elem()
	if out := rc.dfs(v); out != nil {
		t.Fatalf("nil interface: %#v", out)
	}
	iface = "hello"
	if out := rc.dfs(v); out != (RawData{5, "hello"}) {
		t.Fatalf("non-nil interface: %#v", out)
	}

	cases := []struct {
		in   interface{}
		want RawData
	}{
		{int(7), RawData{8, int64(7)}},
		{int64(7), RawData{8, int64(7)}},
		{int8(7), RawData{1, int8(7)}},
		{int16(7), RawData{2, int16(7)}},
		{int32(7), RawData{4, int32(7)}},
		{uint(7), RawData{8, uint64(7)}},
		{uint64(7), RawData{8, uint64(7)}},
		{uint8(7), RawData{1, uint8(7)}},
		{uint16(7), RawData{2, uint16(7)}},
		{uint32(7), RawData{4, uint32(7)}},
		{true, RawData{1, true}},
	}
	for _, tc := range cases {
		if got := rc.dfs(reflect.ValueOf(tc.in)); got != tc.want {
			t.Errorf("%T: got %#v want %#v", tc.in, got, tc.want)
		}
	}

	if out := rc.dfs(reflect.ValueOf(3.5)); out != nil {
		t.Fatalf("unsupported float should return nil, got %#v", out)
	}

	// A map value that converts to a slice exercises the map list branch.
	in := map[string]interface{}{"x": []interface{}{"v"}}
	md := rc.dfs(reflect.ValueOf(in)).(RawData)
	assert.Equal(t, []interface{}{"v"}, md.Data.(bson2.M)["x"])

	// Grouped field names pass through the list converter unchanged.
	list := []interface{}{"a", "b"}
	assert.Equal(t, list, rc.convertListToDetailList("other", list))
}

func TestMTypeConverterEdgeCases(t *testing.T) {
	if _, err := convertAttribute(nil); err == nil {
		t.Fatal("nil attribute must fail")
	}
	if _, err := convertAttribute(&dynamodb.AttributeValue{}); err == nil {
		t.Fatal("empty attribute must fail")
	}
	if _, err := convertAttribute(&dynamodb.AttributeValue{L: []*dynamodb.AttributeValue{nil}}); err == nil {
		t.Fatal("nil list item must fail")
	}
	if _, err := convertAttribute(&dynamodb.AttributeValue{NS: []*string{nil}}); err == nil {
		t.Fatal("nil NS item must fail")
	}
	if _, err := convertAttribute(&dynamodb.AttributeValue{NS: aws.StringSlice([]string{"NaN"})}); err == nil {
		t.Fatal("unrepresentable NS number must fail")
	}
	if _, err := convertAttribute(&dynamodb.AttributeValue{SS: []*string{nil}}); err == nil {
		t.Fatal("nil SS item must fail")
	}
	bs, err := convertAttribute(&dynamodb.AttributeValue{BS: [][]byte{{1}, {2}}})
	if err != nil {
		t.Fatalf("BS: %v", err)
	}
	assert.Equal(t, Set{[]byte{1}, []byte{2}}, bs)

	mc := new(MTypeConverter)
	if _, err := mc.Run(map[string]*dynamodb.AttributeValue{"b": {BS: [][]byte{{1}}}}); err != nil {
		t.Fatalf("Run BS: %v", err)
	}
	if _, err := mc.Run(map[string]*dynamodb.AttributeValue{"a\x00b": {S: aws.String("v")}}); err == nil {
		t.Fatal("null byte key must fail BSON marshal")
	}
}

func TestTypeConverterEdgeCases(t *testing.T) {
	if _, err := typedValue(nil); err == nil {
		t.Fatal("nil attribute must fail")
	}
	if _, err := typedValue(&dynamodb.AttributeValue{L: []*dynamodb.AttributeValue{nil}}); err == nil {
		t.Fatal("nil list item must fail")
	}
	if _, err := typedValue(&dynamodb.AttributeValue{NS: []*string{nil}}); err == nil {
		t.Fatal("nil NS item must fail")
	}
	if _, err := typedValue(&dynamodb.AttributeValue{SS: []*string{nil}}); err == nil {
		t.Fatal("nil SS item must fail")
	}
	tc := new(TypeConverter)
	if _, err := tc.Run(map[string]*dynamodb.AttributeValue{"a\x00b": {S: aws.String("v")}}); err == nil {
		t.Fatal("null byte key must fail BSON marshal")
	}
}

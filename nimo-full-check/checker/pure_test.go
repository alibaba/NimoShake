package checker

import (
	"testing"

	"nimo-shake/protocol"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestNestedListAndSetComparison(t *testing.T) {
	src := map[string]interface{}{
		"set":    protocol.Set{3, 1, 2},
		"nested": map[string]interface{}{"list": []interface{}{"b", "a"}},
		"bytes":  []byte{3, 2, 1},
		"null":   nil,
	}
	dst := convertToMap(primitive.M{
		"set":    primitive.A{1, 2, 3},
		"nested": primitive.M{"list": primitive.A{"b", "a"}},
		"bytes":  primitive.Binary{Data: []byte{3, 2, 1}},
		"null":   nil,
	}).(map[string]interface{})

	// MongoDB represents both sets and lists as arrays. Only sets may be reordered.
	assert.True(t, equalValue(src, dst))
	assert.Equal(t, protocol.Set{3, 1, 2}, src["set"])
	assert.Equal(t, []interface{}{1, 2, 3}, dst["set"])
	dst["bytes"] = []byte{1, 2, 3}
	assert.False(t, equalValue(src, dst))
	dst["bytes"] = []byte{3, 2, 1}
	dst["nested"].(map[string]interface{})["list"] = []interface{}{"a", "b"}
	assert.False(t, equalValue(src, dst))
}

func TestConvertToMap(t *testing.T) {
	assert.Nil(t, convertToMap(nil))

	m, ok := convertToMap(map[string]interface{}{"a": 1}).(map[string]interface{})
	assert.True(t, ok)
	assert.Equal(t, 1, m["a"])

	pm := convertToMap(primitive.M{"a": primitive.A{1, 2}}).(map[string]interface{})
	assert.Equal(t, []interface{}{1, 2}, pm["a"])

	pd := convertToMap(primitive.D{{Key: "k", Value: "v"}, {Key: "m", Value: primitive.M{"x": 1}}}).(map[string]interface{})
	assert.Equal(t, "v", pd["k"])
	assert.Equal(t, map[string]interface{}{"x": 1}, pd["m"])

	oid := primitive.NewObjectID()
	assert.Equal(t, oid, convertToMap(oid))
	assert.False(t, equalValue(oid.Hex(), convertToMap(oid)))

	bin := primitive.Binary{Subtype: 0, Data: []byte{1, 2}}
	assert.Equal(t, []byte{1, 2}, convertToMap(bin))

	rawBytes := []byte{9, 8}
	outBytes, ok := convertToMap(rawBytes).([]byte)
	assert.True(t, ok)
	assert.Equal(t, rawBytes, outBytes)

	strs := convertToMap([]string{"a", "b"}).([]interface{})
	assert.Equal(t, []interface{}{"a", "b"}, strs)

	pa := convertToMap(primitive.A{primitive.M{"a": 1}}).([]interface{})
	assert.Equal(t, map[string]interface{}{"a": 1}, pa[0])

	assert.Equal(t, "scalar", convertToMap("scalar"))
}

func TestCompareMapAndIgnoreGeneratedID(t *testing.T) {
	a := map[string]interface{}{
		"id":  1,
		"num": int64(5),
		"set": protocol.Set{"b", "a"},
		"nested": map[string]interface{}{
			"v": 2,
		},
	}
	b := map[string]interface{}{
		"id":  float64(1),
		"num": float64(5),
		"set": []interface{}{"a", "b"},
		"nested": map[string]interface{}{
			"v": int32(2),
		},
	}
	assert.True(t, equalValue(a, b))
	assert.False(t, equalValue(a, map[string]interface{}{"id": 2}))
	assert.False(t, equalValue(map[string]interface{}{"x": "str"}, map[string]interface{}{"x": 1}))

	mongoDoc := map[string]interface{}{"_id": "x", "id": float64(1), "num": float64(5), "set": []interface{}{"a", "b"},
		"nested": map[string]interface{}{"v": int32(2)}}
	assert.True(t, interIsEqual(a, mongoDoc))
	assert.False(t, interIsEqual(a, "not-a-map"))
	assert.False(t, interIsEqual("not-a-map", mongoDoc))
	assert.False(t, interIsEqual(a, map[string]interface{}{"id": 3}))
}

func TestSample(t *testing.T) {
	assert.True(t, NewSample(0, 10).Hit())
	assert.True(t, NewSample(10, 10).Hit())
	assert.True(t, NewSample(20, 10).Hit())

	s := NewSample(5, 10)
	hits := 0
	for i := 0; i < 200; i++ {
		if s.Hit() {
			hits++
		}
	}
	assert.Greater(t, hits, 0)
	assert.Less(t, hits, 200)
}

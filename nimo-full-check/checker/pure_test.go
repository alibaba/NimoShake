package checker

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestSortSlicesInData(t *testing.T) {
	assert.Nil(t, sortSlicesInData(nil))

	// []byte must stay untouched
	b := []byte{3, 2, 1}
	assert.Equal(t, b, sortSlicesInData(b))

	in := map[string]interface{}{
		"set": []interface{}{3, 1, 2},
		"nested": map[string]interface{}{
			"list": []interface{}{"b", "a"},
		},
	}
	out := sortSlicesInData(in).(map[string]interface{})
	assert.Equal(t, []interface{}{1, 2, 3}, out["set"])
	nested := out["nested"].(map[string]interface{})
	assert.Equal(t, []interface{}{"a", "b"}, nested["list"])
	// input is not mutated in place
	assert.Equal(t, []interface{}{3, 1, 2}, in["set"])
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
	assert.Equal(t, oid.Hex(), convertToMap(oid))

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

func TestCompareMapDataAndInterIsEqual(t *testing.T) {
	a := map[string]interface{}{
		"id":  1,
		"num": int64(5),
		"set": []interface{}{"b", "a"},
		"nested": map[string]interface{}{
			"v": 2,
		},
	}
	b := map[string]interface{}{
		"id":  float64(1),
		"num": float64(5),
		"set": []interface{}{"a", "b"}, // different order, sorts equal
		"nested": map[string]interface{}{
			"v": int32(2),
		},
	}
	assert.True(t, compareMapData(a, b))
	assert.False(t, compareMapData(a, map[string]interface{}{"id": 2}))
	assert.False(t, compareMapData(map[string]interface{}{"x": "str"}, map[string]interface{}{"x": 1}))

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

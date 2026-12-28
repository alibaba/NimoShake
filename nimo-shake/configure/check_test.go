package conf

import (
	"io/ioutil"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
)

func writeTemp(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "test.conf")
	assert.NoError(t, ioutil.WriteFile(p, []byte(content), 0644))
	return p
}

func TestCheckFcv(t *testing.T) {
	t.Run("missing file", func(t *testing.T) {
		_, err := CheckFcv(filepath.Join(t.TempDir(), "nope.conf"), 1)
		assert.Error(t, err)
	})

	t.Run("illegal value", func(t *testing.T) {
		p := writeTemp(t, "conf.version = abc\n")
		_, err := CheckFcv(p, 1)
		assert.Error(t, err)
	})

	t.Run("version below fcv", func(t *testing.T) {
		p := writeTemp(t, "conf.version = 0\n")
		v, err := CheckFcv(p, 1)
		assert.Equal(t, 0, v)
		assert.Error(t, err)
	})

	t.Run("version missing", func(t *testing.T) {
		p := writeTemp(t, "id = x\n")
		_, err := CheckFcv(p, 1)
		assert.Error(t, err)
	})

	t.Run("ok", func(t *testing.T) {
		p := writeTemp(t, "# comment\nconf.version = 3\n")
		v, err := CheckFcv(p, 1)
		assert.NoError(t, err)
		assert.Equal(t, 3, v)
	})
}

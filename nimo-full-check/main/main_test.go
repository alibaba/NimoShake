package main

import (
	"io/ioutil"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	common "nimo-full-check/common"
	conf "nimo-full-check/configure"
	shakeUtils "nimo-shake/common"

	"github.com/stretchr/testify/assert"
)

func setValid(t *testing.T) {
	t.Helper()
	conf.Opts.SourceAccessKeyID = "ak"
	conf.Opts.SourceSecretAccessKey = "sk"
	conf.Opts.TargetAddress = "mongodb://127.0.0.1:27017"
	conf.Opts.Parallel = 4
	conf.Opts.QpsFull = 100
	conf.Opts.QpsFullBatchNum = 10
	conf.Opts.DiffOutputFile = filepath.Join(t.TempDir(), "diff")
	conf.Opts.ConvertType = shakeUtils.ConvertMTypeChange
	conf.Opts.CheckMode = common.CheckModeDynamoDB
	conf.Opts.FilterCollectionWhite = ""
	conf.Opts.FilterCollectionBlack = ""
}

func TestSanitizeOptions(t *testing.T) {
	save := conf.Opts
	defer func() { conf.Opts = save }()

	cases := []struct {
		name    string
		mutate  func(*testing.T)
		wantErr string
		check   func(*testing.T)
	}{
		{"valid", func(t *testing.T) {}, "", nil},
		{"missing access key", func(t *testing.T) { conf.Opts.SourceAccessKeyID = "" }, "can't be empty", nil},
		{"missing secret", func(t *testing.T) { conf.Opts.SourceSecretAccessKey = "" }, "can't be empty", nil},
		{"missing target", func(t *testing.T) { conf.Opts.TargetAddress = "" }, "targetAddress can't be empty", nil},
		{"parallel 0", func(t *testing.T) { conf.Opts.Parallel = 0 }, "parallel should >= 1", nil},
		{"qps negative", func(t *testing.T) { conf.Opts.QpsFull = -1 }, "qps.full should > 0", nil},
		{"qps zero default", func(t *testing.T) { conf.Opts.QpsFull = 0 }, "", func(t *testing.T) {
			assert.Equal(t, 10000, conf.Opts.QpsFull)
		}},
		{"batch default", func(t *testing.T) { conf.Opts.QpsFullBatchNum = 0 }, "", func(t *testing.T) {
			assert.Equal(t, int64(128), conf.Opts.QpsFullBatchNum)
		}},
		{"diff empty", func(t *testing.T) { conf.Opts.DiffOutputFile = "" }, "diff output file shouldn't be empty", nil},
		{"diff new dir", func(t *testing.T) {
			conf.Opts.DiffOutputFile = filepath.Join(t.TempDir(), "newdiff")
		}, "", func(t *testing.T) {
			st, err := os.Stat(conf.Opts.DiffOutputFile)
			assert.NoError(t, err)
			assert.True(t, st.IsDir())
		}},
		{"diff existing renamed", func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "diff")
			assert.NoError(t, os.Mkdir(dir, 0755))
			assert.NoError(t, ioutil.WriteFile(filepath.Join(dir, "old"), []byte("x"), 0644))
			conf.Opts.DiffOutputFile = dir
		}, "", func(t *testing.T) {
			st, err := os.Stat(conf.Opts.DiffOutputFile)
			assert.NoError(t, err)
			assert.True(t, st.IsDir())
			entries, err := ioutil.ReadDir(conf.Opts.DiffOutputFile)
			assert.NoError(t, err)
			assert.Empty(t, entries)
			parent := filepath.Dir(conf.Opts.DiffOutputFile)
			files, _ := ioutil.ReadDir(parent)
			renamed := false
			for _, f := range files {
				if matched, _ := regexp.MatchString(`^diff-\d{4}-\d{2}-\d{2}T`, f.Name()); matched {
					renamed = true
				}
			}
			assert.True(t, renamed)
		}},
		{"convert empty defaults", func(t *testing.T) { conf.Opts.ConvertType = "" }, "", func(t *testing.T) {
			assert.Equal(t, shakeUtils.ConvertMTypeChange, conf.Opts.ConvertType)
		}},
		{"convert change rejected", func(t *testing.T) { conf.Opts.ConvertType = "change" }, "convertType[change] illegal", nil},
		{"check mode mongodb", func(t *testing.T) { conf.Opts.CheckMode = common.CheckModeMongoDB }, "", nil},
		{"check mode invalid", func(t *testing.T) { conf.Opts.CheckMode = "bad" }, "checkMode[bad] illegal", nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conf.Opts = save
			setValid(t)
			tc.mutate(t)
			err := sanitizeOptions()
			if tc.wantErr == "" {
				assert.NoError(t, err)
			} else if assert.Error(t, err) {
				assert.Contains(t, err.Error(), tc.wantErr)
			}
			if tc.check != nil {
				tc.check(t)
			}
		})
	}
}

func TestRejectNegativeSampleBeforeCreatingOutput(t *testing.T) {
	original := conf.Opts
	defer func() { conf.Opts = original }()
	setValid(t)
	conf.Opts.Sample = -1
	if err := sanitizeOptions(); assert.Error(t, err) {
		assert.Contains(t, err.Error(), "sample")
	}
	_, err := os.Stat(conf.Opts.DiffOutputFile)
	assert.True(t, os.IsNotExist(err), "invalid sample size must not create the diff directory")
}

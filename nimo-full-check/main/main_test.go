package main

import (
	"strings"
	"testing"

	conf "nimo-full-check/configure"
)

func TestRejectNegativeSampleBeforeCreatingOutput(t *testing.T) {
	original := conf.Opts
	defer func() { conf.Opts = original }()
	conf.Opts.SourceAccessKeyID = "synthetic"
	conf.Opts.SourceSecretAccessKey = "synthetic"
	conf.Opts.TargetAddress = "synthetic"
	conf.Opts.Sample = -1
	if err := sanitizeOptions(); err == nil || !strings.Contains(err.Error(), "sample") {
		t.Fatal("negative sample count must fail validation")
	}
}

package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCrashPanicsWithExitCode(t *testing.T) {
	defer func() {
		r := recover()
		e, ok := r.(Exit)
		assert.True(t, ok)
		assert.Equal(t, -4, e.Code)
	}()
	crash("boom", -4)
}

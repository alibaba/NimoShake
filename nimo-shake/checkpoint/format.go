package checkpoint

import (
	"fmt"

	utils "nimo-shake/common"
	conf "nimo-shake/configure"
	"nimo-shake/protocol"
)

// Version the persisted mapping, not the binary. Both old and new binaries
// accept the same converter names, but their BSON keys may compare differently.
func conversionFormat() string {
	switch conf.Options.ConvertType {
	case utils.ConvertMTypeChange:
		return protocol.MChangeFormat
	case utils.ConvertTypeChange:
		return "change-decimal-v1"
	}
	return ""
}

func formatError() error {
	return fmt.Errorf("missing or incompatible checkpoint conversion format: start a fresh full copy into a clean target with a new checkpoint store")
}

func (s Status) checkedValue() (string, error) {
	if s.ConversionFormat != conversionFormat() {
		return "", formatError()
	}
	return s.Value, nil
}

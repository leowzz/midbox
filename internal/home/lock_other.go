//go:build !windows && !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly

package home

import (
	"errors"
	"os"
)

func lockDirectory(*os.Root) (*os.File, error) {
	return nil, errors.New("telemetry directory locking unsupported on this platform")
}

func syncDirectory(_ *os.File) error {
	return errors.New("telemetry directory sync unsupported on this platform")
}

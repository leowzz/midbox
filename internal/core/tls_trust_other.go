//go:build !darwin && !windows && !linux

package core

import (
	"context"
	"fmt"
	"runtime"
)

func checkTrustStatusWithRunner(_ context.Context, certPath string, _ TrustOptions, _ trustCmdRunner) (*TrustStatus, error) {
	info, _, err := LoadCertInfo(certPath)
	if err != nil {
		return nil, err
	}
	return &TrustStatus{
		CertInfo: *info,
		Store:    fmt.Sprintf("unsupported (%s)", runtime.GOOS),
		Scope:    "system",
		Trusted:  false,
	}, nil
}

func trustCACertWithRunner(_ context.Context, _ string, _ TrustOptions, _ trustCmdRunner) (*TrustActionResult, error) {
	return nil, fmt.Errorf("automatic CA trust installation is not supported on %s", runtime.GOOS)
}

func untrustCACertWithRunner(_ context.Context, _ string, _ TrustOptions, _ trustCmdRunner) (*TrustActionResult, error) {
	return nil, fmt.Errorf("automatic CA trust removal is not supported on %s", runtime.GOOS)
}

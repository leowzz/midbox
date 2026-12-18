//go:build !darwin && !linux

package snapshot

import "context"

func cloneDirPlatform(ctx context.Context, src, dst string) (string, error) {
	if err := copyDirPureGo(ctx, src, dst); err != nil {
		return "", err
	}
	return CloneModeCopy, nil
}

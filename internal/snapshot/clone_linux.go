//go:build linux

package snapshot

import (
	"context"
	"os/exec"
)

func cloneDirPlatform(ctx context.Context, src, dst string) (string, error) {
	// Require true filesystem reflink CoW (Btrfs / XFS / etc.) so CloneMode
	// accurately reflects whether CoW was used.
	cmd := exec.CommandContext(ctx, "cp", "-a", "--reflink=always", "--", src, dst)
	if err := cmd.Run(); err == nil {
		return CloneModeCoW, nil
	}

	_ = removeAllForce(dst)
	if err := ctx.Err(); err != nil {
		return "", err
	}

	if err := copyDirPureGo(ctx, src, dst); err != nil {
		return "", err
	}
	return CloneModeCopy, nil
}

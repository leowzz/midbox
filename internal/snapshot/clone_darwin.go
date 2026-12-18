//go:build darwin

package snapshot

import (
	"context"
	"os/exec"
)

func cloneDirPlatform(ctx context.Context, src, dst string) (string, error) {
	// APFS CoW clone: -c requests clonefile(2), -R copies recursively without
	// following symlinks, -p preserves mode/timestamps/flags.
	cmd := exec.CommandContext(ctx, "cp", "-cRp", "--", src, dst)
	if err := cmd.Run(); err == nil {
		return CloneModeCoW, nil
	}

	// Clean up any partial output from failed CoW attempt before falling back.
	_ = removeAllForce(dst)
	if err := ctx.Err(); err != nil {
		return "", err
	}

	if err := copyDirPureGo(ctx, src, dst); err != nil {
		return "", err
	}
	return CloneModeCopy, nil
}

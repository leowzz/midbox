//go:build !unix

package scenario

import (
	"context"
	"errors"
)

func startRedis(context.Context, string) (string, string, func() error, error) {
	return "", "", nil, errors.New("private Redis verification requires Unix process groups and sockets")
}

package home

import (
	"os"
	"syscall"
	"unsafe"
)

// Windows locks a byte in a permanent, empty file. Never delete a lock file
// on unlock: a concurrent opener must contend for the same inode.
func lockDirectory(root *os.Root) (*os.File, error) {
	const name = ".midbox.lock"
	if _, err := privateFile(root, name); err != nil {
		return nil, err
	}
	f, err := root.OpenFile(name, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	const exclusive, failImmediately = 2, 1
	var offset syscall.Overlapped
	lockFile := syscall.NewLazyDLL("kernel32.dll").NewProc("LockFileEx")
	ok, _, err := lockFile.Call(f.Fd(), exclusive|failImmediately, 0, 1, 0, uintptr(unsafe.Pointer(&offset)))
	if ok == 0 {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// Windows has no equivalent of fsync on directories. The staging file is
// flushed before replacement, as on Unix.
func syncDirectory(_ *os.File) error { return nil }

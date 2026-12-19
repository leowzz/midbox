package scripts_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
)

var (
	scriptBinDir   string
	scriptBinMu    sync.Mutex
	scriptBinCache = map[string]*cachedScriptBin{}
)

type cachedScriptBin struct {
	once sync.Once
	path string
	err  error
}

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "midbox-scripts-test-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create scripts test temp dir: %v\n", err)
		os.Exit(1)
	}
	scriptBinDir = dir
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func buildScriptBin(t *testing.T, name, source string) string {
	t.Helper()

	scriptBinMu.Lock()
	entry, ok := scriptBinCache[name]
	if !ok {
		entry = &cachedScriptBin{}
		scriptBinCache[name] = entry
	}
	scriptBinMu.Unlock()

	entry.once.Do(func() {
		binName := name
		if runtime.GOOS == "windows" {
			binName += ".exe"
		}
		binPath := filepath.Join(scriptBinDir, binName)
		cmd := exec.Command("go", "build", "-o", binPath, source)
		if out, err := cmd.CombinedOutput(); err != nil {
			entry.err = fmt.Errorf("build %s: %v\n%s", source, err, out)
			return
		}
		entry.path = binPath
	})

	if entry.err != nil {
		t.Fatal(entry.err)
	}
	return entry.path
}

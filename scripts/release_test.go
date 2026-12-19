package scripts_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func buildReleaseBin(t *testing.T) string {
	t.Helper()
	binName := "release-tool"
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(t.TempDir(), binName)
	cmd := exec.Command("go", "build", "-o", binPath, "./release.go")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build release.go: %v\n%s", err, out)
	}
	return binPath
}

func runTool(t *testing.T, bin string, env []string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	if len(env) > 0 {
		cmd.Env = append(os.Environ(), env...)
	}
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func initFakeReleaseRepo(t *testing.T, initialVersion string) string {
	t.Helper()
	repo := t.TempDir()

	writeFile := func(rel, content string) {
		full := filepath.Join(repo, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", full, err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", full, err)
		}
	}

	writeFile("VERSION", initialVersion+"\n")
	writeFile("web/package.json", "{\n  \"name\": \"midbox-console\",\n  \"private\": true,\n  \"version\": \""+initialVersion+"\"\n}\n")
	writeFile("cmd/midbox/main.go", "package main\n\nvar version = \""+initialVersion+"\"\n")

	runGit(t, repo, "init", "-b", "main")
	runGit(t, repo, "config", "user.name", "Test Bot")
	runGit(t, repo, "config", "user.email", "bot@example.com")
	runGit(t, repo, "add", ".")
	runGit(t, repo, "commit", "-m", "feat: initial commit")
	return repo
}

func TestReleaseTool_VersionGetSetCheck(t *testing.T) {
	bin := buildReleaseBin(t)
	repo := initFakeReleaseRepo(t, "0.1.0")

	out, err := runTool(t, bin, nil, "version", "get", "--root", repo)
	if err != nil || out != "v0.1.0" {
		t.Fatalf("version get = (%q, %v), want v0.1.0", out, err)
	}

	out, err = runTool(t, bin, nil, "version", "get", "--root", repo, "--bump-patch", "--numeric")
	if err != nil || out != "0.1.1" {
		t.Fatalf("version get --bump-patch --numeric = (%q, %v), want 0.1.1", out, err)
	}

	if out, err := runTool(t, bin, nil, "version", "check", "--root", repo, "v0.1.0"); err != nil {
		t.Fatalf("version check v0.1.0 failed: %v\n%s", err, out)
	}

	// Drift web/package.json and ensure check catches it.
	if err := os.WriteFile(filepath.Join(repo, "web", "package.json"), []byte("{\n  \"version\": \"0.1.9\"\n}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := runTool(t, bin, nil, "version", "check", "--root", repo); err == nil || !strings.Contains(out, "web/package.json=0.1.9") {
		t.Fatalf("expected mismatch error, got (%q, %v)", out, err)
	}

	// Set synchronizes all 3 files.
	if out, err := runTool(t, bin, nil, "version", "set", "--root", repo, "v0.2.0-rc.1"); err != nil {
		t.Fatalf("version set failed: %v\n%s", err, out)
	}
	if out, err := runTool(t, bin, nil, "version", "check", "--root", repo, "v0.2.0-rc.1"); err != nil {
		t.Fatalf("version check after set failed: %v\n%s", err, out)
	}
}

func TestReleaseTool_ReleaseWorkflowAndGuards(t *testing.T) {
	bin := buildReleaseBin(t)
	repo := initFakeReleaseRepo(t, "0.1.0")

	// Dirty worktree must be rejected.
	if err := os.WriteFile(filepath.Join(repo, "untracked.txt"), []byte("dirty\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := runTool(t, bin, nil, "release", "--root", repo); err == nil || !strings.Contains(out, "clean Git worktree") {
		t.Fatalf("expected dirty worktree error, got (%q, %v)", out, err)
	}
	_ = os.Remove(filepath.Join(repo, "untracked.txt"))

	// Default patch bump: 0.1.0 -> v0.1.1
	if out, err := runTool(t, bin, nil, "release", "--root", repo); err != nil {
		t.Fatalf("default patch release failed: %v\n%s", err, out)
	}
	if msg := runGit(t, repo, "log", "-1", "--pretty=%s"); msg != "chore: release v0.1.1" {
		t.Fatalf("unexpected commit message: %q", msg)
	}
	if tag := runGit(t, repo, "tag", "--list", "v0.1.1"); tag != "v0.1.1" {
		t.Fatalf("expected tag v0.1.1, got %q", tag)
	}

	// Downgrade must be rejected.
	if out, err := runTool(t, bin, nil, "release", "--root", repo, "--v", "0.1.0"); err == nil || !strings.Contains(out, "older than current version") {
		t.Fatalf("expected downgrade error, got (%q, %v)", out, err)
	}

	// Duplicate tag must be rejected.
	if out, err := runTool(t, bin, nil, "release", "--root", repo, "--v", "0.1.1"); err == nil || !strings.Contains(out, "already exists") {
		t.Fatalf("expected duplicate tag error, got (%q, %v)", out, err)
	}

	// RC release: explicit V + RC -> v0.2.0-rc.1
	if out, err := runTool(t, bin, nil, "release", "--root", repo, "--v", "0.2.0", "--rc", "1"); err != nil {
		t.Fatalf("rc release failed: %v\n%s", err, out)
	}
	if tag := runGit(t, repo, "tag", "--list", "v0.2.0-rc.1"); tag != "v0.2.0-rc.1" {
		t.Fatalf("expected tag v0.2.0-rc.1, got %q", tag)
	}

	// Promote prerelease to stable with bare `release`: v0.2.0-rc.1 -> v0.2.0
	if out, err := runTool(t, bin, nil, "release", "--root", repo); err != nil {
		t.Fatalf("promote release failed: %v\n%s", err, out)
	}
	if tag := runGit(t, repo, "tag", "--list", "v0.2.0"); tag != "v0.2.0" {
		t.Fatalf("expected tag v0.2.0, got %q", tag)
	}
	if out, err := runTool(t, bin, nil, "version", "check", "--root", repo, "v0.2.0"); err != nil {
		t.Fatalf("version check v0.2.0 failed: %v\n%s", err, out)
	}
}

func TestReleaseTool_VerifyTagAndNotes(t *testing.T) {
	bin := buildReleaseBin(t)
	repo := initFakeReleaseRepo(t, "0.1.0")
	bare := t.TempDir()
	runGit(t, bare, "init", "--bare")
	runGit(t, repo, "remote", "add", "origin", bare)

	if out, err := runTool(t, bin, nil, "release", "--root", repo, "--v", "0.2.0-rc.1"); err != nil {
		t.Fatalf("release v0.2.0-rc.1 failed: %v\n%s", err, out)
	}

	// Before push, verify-tag must reject commit not on any remote branch.
	if out, err := runTool(t, bin, nil, "verify-tag", "--root", repo, "v0.2.0-rc.1"); err == nil || !strings.Contains(out, "remote branch") {
		t.Fatalf("expected unpushed tag rejection, got (%q, %v)", out, err)
	}

	runGit(t, repo, "push", "origin", "main", "--follow-tags")

	ghEnv := filepath.Join(t.TempDir(), "gh.env")
	ghOut := filepath.Join(t.TempDir(), "gh.out")
	if out, err := runTool(t, bin, []string{"GITHUB_ENV=" + ghEnv, "GITHUB_OUTPUT=" + ghOut}, "verify-tag", "--root", repo, "v0.2.0-rc.1"); err != nil {
		t.Fatalf("verify-tag failed after push: %v\n%s", err, out)
	}
	envBytes, _ := os.ReadFile(ghEnv)
	outBytes, _ := os.ReadFile(ghOut)
	if !strings.Contains(string(envBytes), "APP_VERSION=0.2.0-rc.1") {
		t.Fatalf("unexpected GITHUB_ENV: %q", string(envBytes))
	}
	if !strings.Contains(string(outBytes), "version=0.2.0-rc.1") || !strings.Contains(string(outBytes), "prerelease=true") {
		t.Fatalf("unexpected GITHUB_OUTPUT: %q", string(outBytes))
	}

	// Add a fix commit, release v0.2.0, and verify grouped fallback notes.
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("# MidBox\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repo, "add", "README.md")
	runGit(t, repo, "commit", "-m", "fix(redis): prevent nil dereference")
	if out, err := runTool(t, bin, nil, "release", "--root", repo); err != nil {
		t.Fatalf("release v0.2.0 failed: %v\n%s", err, out)
	}

	notesFile := filepath.Join(t.TempDir(), "notes.md")
	if out, err := runTool(t, bin, nil, "notes", "--root", repo, "--tag", "v0.2.0", "--out", notesFile); err != nil {
		t.Fatalf("notes generation failed: %v\n%s", err, out)
	}
	notesBytes, err := os.ReadFile(notesFile)
	if err != nil {
		t.Fatal(err)
	}
	notes := string(notesBytes)
	if !strings.Contains(notes, "### 修复") || !strings.Contains(notes, "fix(redis): prevent nil dereference") {
		t.Fatalf("expected grouped fix note, got:\n%s", notes)
	}
	if strings.Contains(notes, "chore: release v0.2.0") {
		t.Fatalf("release commit should be omitted from notes:\n%s", notes)
	}
}

func TestReleaseTool_PackageSingleFileBinaries(t *testing.T) {
	bin := buildReleaseBin(t)
	repo := t.TempDir()

	writeFile := func(rel, content string) {
		full := filepath.Join(repo, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", full, err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", full, err)
		}
	}

	writeFile("go.mod", "module example.com/fake-midbox\n\ngo 1.22\n")
	writeFile("VERSION", "0.2.0\n")
	writeFile("cmd/midbox/main.go", "package main\n\nimport \"fmt\"\n\nvar version = \"0.0.0\"\nvar commit = \"\"\nvar buildTime = \"\"\n\nfunc main() { fmt.Printf(\"%s|%s|%s\\n\", version, commit, buildTime) }\n")

	runGit(t, repo, "init", "-b", "main")
	runGit(t, repo, "config", "user.name", "Test Bot")
	runGit(t, repo, "config", "user.email", "bot@example.com")
	runGit(t, repo, "add", ".")
	runGit(t, repo, "commit", "-m", "feat: initial commit")
	wantCommit := runGit(t, repo, "rev-parse", "--short", "HEAD")

	outDir := filepath.Join(t.TempDir(), "release-assets")
	if out, err := runTool(t, bin, nil, "package", "--root", repo, "--version", "0.2.0", "--out", outDir); err != nil {
		t.Fatalf("package failed: %v\n%s", err, out)
	}

	wantAssets := []string{
		"midbox-v0.2.0-darwin-amd64",
		"midbox-v0.2.0-darwin-arm64",
		"midbox-v0.2.0-linux-amd64",
		"midbox-v0.2.0-linux-arm64",
		"midbox-v0.2.0-windows-amd64.exe",
	}

	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(wantAssets)+1 {
		t.Fatalf("expected %d files in outDir, got %d", len(wantAssets)+1, len(entries))
	}
	for _, e := range entries {
		name := e.Name()
		if strings.HasSuffix(name, ".tar.gz") || strings.HasSuffix(name, ".zip") {
			t.Fatalf("unexpected archive asset %q", name)
		}
	}

	sumRaw, err := os.ReadFile(filepath.Join(outDir, "SHA256SUMS.txt"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(sumRaw)), "\n")
	if len(lines) != len(wantAssets) {
		t.Fatalf("expected %d checksum lines, got %d:\n%s", len(wantAssets), len(lines), string(sumRaw))
	}
	for i, want := range wantAssets {
		parts := strings.Split(lines[i], "  ")
		if len(parts) != 2 || parts[1] != want {
			t.Fatalf("checksum line %d = %q, want asset %q", i, lines[i], want)
		}
		data, err := os.ReadFile(filepath.Join(outDir, want))
		if err != nil {
			t.Fatalf("read asset %s: %v", want, err)
		}
		sum := sha256.Sum256(data)
		if got := hex.EncodeToString(sum[:]); got != parts[0] {
			t.Fatalf("checksum mismatch for %s: file=%s sums=%s", want, got, parts[0])
		}
	}

	hostAsset := "midbox-v0.2.0-" + runtime.GOOS + "-" + runtime.GOARCH
	if runtime.GOOS == "windows" {
		hostAsset += ".exe"
	}
	hostPath := filepath.Join(outDir, hostAsset)
	if _, err := os.Stat(hostPath); err == nil {
		out, err := exec.Command(hostPath).CombinedOutput()
		if err != nil {
			t.Fatalf("exec %s: %v\n%s", hostAsset, err, out)
		}
		parts := strings.Split(strings.TrimSpace(string(out)), "|")
		if len(parts) != 3 || parts[0] != "0.2.0" || parts[1] != wantCommit || !strings.HasSuffix(parts[2], "Z") {
			t.Fatalf("host binary printed %q, want 0.2.0|%s|<RFC3339-UTC>", strings.TrimSpace(string(out)), wantCommit)
		}
	}
}

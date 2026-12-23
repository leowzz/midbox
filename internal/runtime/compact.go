package runtime

import (
	"crypto/rand"
	"crypto/sha256"
	"debug/macho"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
)

// CompactStats summarizes disk space reclaimed by compacting cached runtime directories.
type CompactStats struct {
	Directories       int   `json:"directories"`
	FilesDeduplicated int   `json:"files_deduplicated"`
	FilesThinned      int   `json:"files_thinned"`
	BytesSaved        int64 `json:"bytes_saved"`
}

// Add merges another CompactStats into s.
func (s *CompactStats) Add(other CompactStats) {
	s.Directories += other.Directories
	s.FilesDeduplicated += other.FilesDeduplicated
	s.FilesThinned += other.FilesThinned
	s.BytesSaved += other.BytesSaved
}

// Compact deduplicates identical sibling files and strips unused architectures
// from cached runtimes for engine (or all cached engines when engine is empty).
func (m *Manager) Compact(engine string) (CompactStats, error) {
	installed, err := m.ListInstalled(engine)
	if err != nil {
		return CompactStats{}, err
	}

	var total CompactStats
	for _, res := range installed {
		installDir := filepath.Dir(res.BinDir)
		major, _ := resolveRequestedMajor(res.Engine, res.Version)
		if major == "" {
			major = filepath.Base(filepath.Dir(installDir))
		}

		lockKey := fmt.Sprintf("%s|%s|%s|%s", m.cacheDir, res.Engine, major, m.platformDirName())
		lk := m.targetLock(lockKey)
		lk.Lock()
		stats := compactRuntimeDir(installDir, m.goos, m.goarch)
		lk.Unlock()

		stats.Directories = 1
		total.Add(stats)
	}
	return total, nil
}

// compactRuntimeDir performs best-effort, atomic disk compaction on an extracted runtime tree:
//  1. Replaces identical regular files within the same directory (e.g. flattened dylib version
//     aliases such as libicudata.dylib / libicudata.68.dylib / libicudata.68.2.dylib) with
//     relative symlinks pointing to the most specific filename.
//  2. On macOS, extracts only the host architecture slice from Mach-O universal (fat) binaries
//     using Go's standard debug/macho package, preserving embedded per-slice code signatures.
//
// Run deduplication before thinning so identical fat dylibs are thinned once and all symlinks
// automatically resolve to the thinned canonical file after atomic rename.
func compactRuntimeDir(rootDir, goos, goarch string) CompactStats {
	var stats CompactStats
	if rootDir == "" {
		return stats
	}

	deduped, dedupeSaved := dedupeSiblingFiles(rootDir, goos)
	stats.FilesDeduplicated = deduped
	stats.BytesSaved += dedupeSaved

	thinned, thinSaved := thinMachOBinaries(rootDir, goos, goarch)
	stats.FilesThinned = thinned
	stats.BytesSaved += thinSaved
	return stats
}

type regularFileEntry struct {
	name string
	path string
	size int64
	info fs.FileInfo
}

func dedupeSiblingFiles(rootDir, goos string) (deduped int, saved int64) {
	// Skip symlink replacement on Windows where creating symlinks may require elevated privileges.
	if goos == "windows" {
		return 0, 0
	}

	binRoot := filepath.Join(filepath.Clean(rootDir), "bin")
	dirs := make(map[string][]regularFileEntry)

	_ = filepath.WalkDir(rootDir, func(current string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.IsDir() {
			// Keep bin/ untouched so executable symlink resolution (e.g. PostgreSQL find_my_exec)
			// never changes behavior.
			if filepath.Clean(current) == binRoot {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		name := d.Name()
		if name == metaFileName {
			return nil
		}
		info, err := d.Info()
		if err != nil || info.Size() <= 0 {
			return nil
		}
		dir := filepath.Dir(current)
		dirs[dir] = append(dirs[dir], regularFileEntry{
			name: name,
			path: current,
			size: info.Size(),
			info: info,
		})
		return nil
	})

	for dir, entries := range dirs {
		if len(entries) < 2 {
			continue
		}
		bySize := make(map[int64][]regularFileEntry)
		for _, e := range entries {
			bySize[e.size] = append(bySize[e.size], e)
		}

		for _, sameSize := range bySize {
			if len(sameSize) < 2 {
				continue
			}
			byHash := make(map[[sha256.Size]byte][]regularFileEntry)
			for _, e := range sameSize {
				sum, err := hashFileSHA256(e.path)
				if err != nil {
					continue
				}
				byHash[sum] = append(byHash[sum], e)
			}

			for _, group := range byHash {
				if len(group) < 2 {
					continue
				}
				// Prefer the longest (most specific versioned) name as the canonical file,
				// e.g. libicudata.68.2.dylib <- libicudata.68.dylib, libicudata.dylib.
				sort.Slice(group, func(i, j int) bool {
					if len(group[i].name) != len(group[j].name) {
						return len(group[i].name) > len(group[j].name)
					}
					return group[i].name < group[j].name
				})

				canonical := group[0]
				for _, dup := range group[1:] {
					if os.SameFile(canonical.info, dup.info) {
						continue
					}
					if err := atomicReplaceWithSymlink(dir, dup.path, canonical.name); err != nil {
						continue
					}
					deduped++
					saved += dup.size
				}
			}
		}
	}

	return deduped, saved
}

func atomicReplaceWithSymlink(dir, targetPath, linkTarget string) error {
	var randBuf [8]byte
	if _, err := rand.Read(randBuf[:]); err != nil {
		return err
	}
	tmpLink := filepath.Join(dir, ".compact-link-"+hex.EncodeToString(randBuf[:]))
	if err := os.Symlink(linkTarget, tmpLink); err != nil {
		return err
	}
	if err := os.Rename(tmpLink, targetPath); err != nil {
		_ = os.Remove(tmpLink)
		return err
	}
	return nil
}

func hashFileSHA256(path string) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	f, err := os.Open(path)
	if err != nil {
		return zero, err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return zero, err
	}
	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	return sum, nil
}

func thinMachOBinaries(rootDir, goos, goarch string) (thinned int, saved int64) {
	if goos != "darwin" {
		return 0, 0
	}
	targetCPU, ok := machOCPUForArch(goarch)
	if !ok {
		return 0, 0
	}

	_ = filepath.WalkDir(rootDir, func(current string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || !d.Type().IsRegular() {
			return nil
		}
		if d.Name() == metaFileName {
			return nil
		}
		info, err := d.Info()
		if err != nil || info.Size() < 28 {
			return nil
		}
		delta, didThin := thinMachOFile(current, info, targetCPU)
		if didThin {
			thinned++
			saved += delta
		}
		return nil
	})

	return thinned, saved
}

func machOCPUForArch(goarch string) (macho.Cpu, bool) {
	switch goarch {
	case "arm64":
		return macho.CpuArm64, true
	case "amd64":
		return macho.CpuAmd64, true
	default:
		return 0, false
	}
}

func thinMachOFile(path string, info fs.FileInfo, targetCPU macho.Cpu) (saved int64, ok bool) {
	if !hasMachOFatMagic(path) {
		return 0, false
	}

	fat, err := macho.OpenFat(path)
	if err != nil {
		return 0, false
	}
	defer fat.Close()

	if len(fat.Arches) < 2 {
		return 0, false
	}

	var matched *macho.FatArch
	for i := range fat.Arches {
		if fat.Arches[i].Cpu == targetCPU {
			matched = &fat.Arches[i]
			break
		}
	}
	if matched == nil || matched.Size == 0 {
		return 0, false
	}

	origSize := info.Size()
	sliceOffset := int64(matched.Offset)
	sliceSize := int64(matched.Size)
	if sliceOffset < 0 || sliceSize <= 0 || sliceOffset+sliceSize > origSize || sliceSize >= origSize {
		return 0, false
	}

	src, err := os.Open(path)
	if err != nil {
		return 0, false
	}
	defer src.Close()

	if _, err := src.Seek(sliceOffset, io.SeekStart); err != nil {
		return 0, false
	}

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".compact-thin-*")
	if err != nil {
		return 0, false
	}
	tmpPath := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := io.CopyN(tmp, src, sliceSize); err != nil {
		_ = tmp.Close()
		return 0, false
	}
	if err := tmp.Chmod(info.Mode().Perm()); err != nil {
		_ = tmp.Close()
		return 0, false
	}
	if err := tmp.Close(); err != nil {
		return 0, false
	}
	// Close source before renaming for cross-platform safety.
	_ = src.Close()
	_ = fat.Close()

	if err := os.Rename(tmpPath, path); err != nil {
		return 0, false
	}
	cleanupTmp = false
	return origSize - sliceSize, true
}

func hasMachOFatMagic(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()

	var magic [4]byte
	if _, err := io.ReadFull(f, magic[:]); err != nil {
		return false
	}
	return binary.BigEndian.Uint32(magic[:]) == macho.MagicFat ||
		binary.LittleEndian.Uint32(magic[:]) == macho.MagicFat
}

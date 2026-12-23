//go:build windows

package mysql

import (
	"math"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

var (
	modKernel32Win        = syscall.NewLazyDLL("kernel32.dll")
	procK32GetProcMemInfo = modKernel32Win.NewProc("K32GetProcessMemoryInfo")
	winCPUTrackerMu       sync.Mutex
	winCPUPrevByRoot      = make(map[int]winCPUSample)
)

type winCPUSample struct {
	at      time.Time
	totalNS int64
}

type winProcessMemoryCounters struct {
	CB                         uint32
	PageFaultCount             uint32
	PeakWorkingSetSize         uintptr
	WorkingSetSize             uintptr
	QuotaPeakPagedPoolUsage    uintptr
	QuotaPagedPoolUsage        uintptr
	QuotaPeakNonPagedPoolUsage uintptr
	QuotaNonPagedPoolUsage     uintptr
	PagefileUsage              uintptr
	PeakPagefileUsage          uintptr
}

func sampleProcessTreeUsage(rootPID int) mysqlProcessUsage {
	if rootPID <= 0 {
		return mysqlProcessUsage{}
	}
	pids := collectWindowsProcessTree(rootPID)
	if len(pids) == 0 {
		return mysqlProcessUsage{}
	}

	var totalMem int64
	var totalCPUNs int64
	for _, pid := range pids {
		mem, cpuNS := queryWindowsProcessUsage(pid)
		totalMem += mem
		totalCPUNs += cpuNS
	}

	now := time.Now()
	var cpuPct float64
	winCPUTrackerMu.Lock()
	if prev, ok := winCPUPrevByRoot[rootPID]; ok && now.After(prev.at) && totalCPUNs >= prev.totalNS {
		dtNS := float64(now.Sub(prev.at).Nanoseconds())
		if dtNS > 0 {
			cpuPct = (float64(totalCPUNs-prev.totalNS) / dtNS) * 100
		}
	}
	winCPUPrevByRoot[rootPID] = winCPUSample{at: now, totalNS: totalCPUNs}
	winCPUTrackerMu.Unlock()

	return mysqlProcessUsage{
		MemoryBytes:  totalMem,
		CPUPercent:   math.Round(cpuPct*10) / 10,
		ProcessCount: len(pids),
	}
}

func collectWindowsProcessTree(rootPID int) []int {
	snap, err := syscall.CreateToolhelp32Snapshot(syscall.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return nil
	}
	defer syscall.CloseHandle(snap)

	var entry syscall.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	if err := syscall.Process32First(snap, &entry); err != nil {
		return nil
	}

	children := make(map[int][]int)
	exists := false
	for {
		pid := int(entry.ProcessID)
		ppid := int(entry.ParentProcessID)
		if pid == rootPID {
			exists = true
		}
		children[ppid] = append(children[ppid], pid)
		if err := syscall.Process32Next(snap, &entry); err != nil {
			break
		}
	}
	if !exists {
		return nil
	}

	seen := map[int]struct{}{rootPID: {}}
	out := []int{rootPID}
	for i := 0; i < len(out); i++ {
		for _, ch := range children[out[i]] {
			if _, ok := seen[ch]; !ok {
				seen[ch] = struct{}{}
				out = append(out, ch)
			}
		}
	}
	return out
}

func queryWindowsProcessUsage(pid int) (memBytes int64, cpuNS int64) {
	handle, err := syscall.OpenProcess(winProcessQueryLimitedInfo, false, uint32(pid))
	if err != nil {
		return 0, 0
	}
	defer syscall.CloseHandle(handle)

	var mem winProcessMemoryCounters
	mem.CB = uint32(unsafe.Sizeof(mem))
	if r1, _, _ := procK32GetProcMemInfo.Call(
		uintptr(handle),
		uintptr(unsafe.Pointer(&mem)),
		uintptr(mem.CB),
	); r1 != 0 {
		memBytes = int64(mem.WorkingSetSize)
	}

	var creation, exit, kernel, user syscall.Filetime
	if err := syscall.GetProcessTimes(handle, &creation, &exit, &kernel, &user); err == nil {
		cpuNS = filetimeToNS(kernel) + filetimeToNS(user)
	}
	return memBytes, cpuNS
}

func filetimeToNS(ft syscall.Filetime) int64 {
	ticks := (int64(ft.HighDateTime) << 32) | int64(ft.LowDateTime)
	return ticks * 100
}

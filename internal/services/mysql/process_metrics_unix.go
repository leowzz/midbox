//go:build !windows

package mysql

import (
	"context"
	"math"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

type psProcRow struct {
	pid    int
	ppid   int
	pgid   int
	rssKB  int64
	cpuPct float64
}

func sampleProcessTreeUsage(rootPID int) mysqlProcessUsage {
	if rootPID <= 0 {
		return mysqlProcessUsage{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	out, err := exec.CommandContext(ctx, "ps", "-eo", "pid=,ppid=,pgid=,rss=,%cpu=").Output()
	if err != nil {
		return mysqlProcessUsage{}
	}
	return parseProcessTreePS(string(out), rootPID)
}

func parseProcessTreePS(raw string, rootPID int) mysqlProcessUsage {
	if rootPID <= 0 || strings.TrimSpace(raw) == "" {
		return mysqlProcessUsage{}
	}

	lines := strings.Split(raw, "\n")
	rows := make([]psProcRow, 0, len(lines))
	childrenByPPID := make(map[int][]int)
	byPID := make(map[int]psProcRow)

	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) < 5 {
			continue
		}
		pid, err1 := strconv.Atoi(fields[0])
		ppid, err2 := strconv.Atoi(fields[1])
		pgid, err3 := strconv.Atoi(fields[2])
		rssKB, err4 := strconv.ParseInt(fields[3], 10, 64)
		cpuPct, err5 := strconv.ParseFloat(strings.ReplaceAll(fields[4], ",", "."), 64)
		if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil || pid <= 0 {
			continue
		}
		row := psProcRow{
			pid:    pid,
			ppid:   ppid,
			pgid:   pgid,
			rssKB:  rssKB,
			cpuPct: cpuPct,
		}
		rows = append(rows, row)
		byPID[pid] = row
		childrenByPPID[ppid] = append(childrenByPPID[ppid], pid)
	}

	matched := make(map[int]struct{})
	queue := make([]int, 0, 16)
	for _, r := range rows {
		if r.pid == rootPID || r.pgid == rootPID {
			if _, seen := matched[r.pid]; !seen {
				matched[r.pid] = struct{}{}
				queue = append(queue, r.pid)
			}
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, child := range childrenByPPID[cur] {
			if _, seen := matched[child]; !seen {
				matched[child] = struct{}{}
				queue = append(queue, child)
			}
		}
	}

	var usage mysqlProcessUsage
	for pid := range matched {
		row := byPID[pid]
		if row.rssKB > 0 {
			usage.MemoryBytes += row.rssKB * 1024
		}
		if row.cpuPct > 0 {
			usage.CPUPercent += row.cpuPct
		}
		usage.ProcessCount++
	}
	usage.CPUPercent = math.Round(usage.CPUPercent*10) / 10
	return usage
}

package postgres

import "math"

type pgProcessUsage struct {
	MemoryBytes  int64
	CPUPercent   float64
	ProcessCount int
}

func (s *Service) refreshProcessResources() {
	s.mu.RLock()
	proc := s.proc
	quiesced := s.quiesced
	s.mu.RUnlock()

	if proc == nil || proc.pid <= 0 || quiesced || !s.running.Load() {
		return
	}
	usage := sampleProcessTreeUsage(proc.pid)
	if usage.ProcessCount <= 0 {
		return
	}
	s.memoryBytes.Store(usage.MemoryBytes)
	s.cpuHundredths.Store(int64(math.Round(usage.CPUPercent * 100)))
	s.procCount.Store(int32(usage.ProcessCount))
}

func (s *Service) clearProcessResources() {
	s.memoryBytes.Store(0)
	s.cpuHundredths.Store(0)
	s.procCount.Store(0)
}

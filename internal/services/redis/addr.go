package redis

// Addr returns the bound address, including the port chosen by the OS when
// started on port zero. It is empty before the listener starts.
func (s *Service) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

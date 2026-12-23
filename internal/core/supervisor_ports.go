package core

import (
	"fmt"
	"net"
	"sort"
	"strconv"

	"github.com/leo/midbox/internal/config"
)

const maxPortScanAttempts = 1000

// isTCPPortAvailable probes whether host:port can currently be bound on TCP.
func isTCPPortAvailable(host string, port int) bool {
	if port < 1 || port > 65535 {
		return false
	}
	probeHost := host
	if probeHost == "" {
		probeHost = "127.0.0.1"
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(probeHost, strconv.Itoa(port)))
	if err != nil {
		return false
	}
	_ = ln.Close()
	return true
}

// collectUsedPorts gathers all ports reserved across configured projects (including implicit
// default ports) and currently active/starting managed instances, optionally excluding one key.
func (s *Supervisor) collectUsedPorts(c *config.Config, metas []ServiceMeta, exclude *instanceKey) map[int]bool {
	used := make(map[int]bool)
	for projName, p := range c.Projects {
		for _, m := range metas {
			if exclude != nil && exclude.project == projName && exclude.service == m.Type {
				continue
			}
			if sc, ok := p.Services[m.Type]; ok && sc.Port > 0 {
				used[sc.Port] = true
			} else if m.DefaultPort > 0 {
				used[m.DefaultPort] = true
			}
		}
		for svcType, sc := range p.Services {
			if exclude != nil && exclude.project == projName && exclude.service == svcType {
				continue
			}
			if sc.Port > 0 {
				used[sc.Port] = true
			}
		}
	}

	s.mu.RLock()
	for k, inst := range s.instances {
		if exclude != nil && k == *exclude {
			continue
		}
		if (inst.state == StateRunning || inst.state == StateStarting) && inst.port > 0 {
			used[inst.port] = true
		}
	}
	s.mu.RUnlock()
	return used
}

// allocateAvailablePort returns the first port >= preferred that is neither reserved in used
// nor currently occupied on the host OS.
func allocateAvailablePort(used map[int]bool, host string, preferred int) (int, error) {
	if preferred < 1 {
		preferred = 1024
	}
	port := preferred
	for attempt := 0; attempt < maxPortScanAttempts && port <= 65535; attempt++ {
		if !used[port] && isTCPPortAvailable(host, port) {
			return port, nil
		}
		port++
	}
	// Fallback: ignore OS probe if all probed ports failed (e.g. restricted sandbox)
	// and pick the first port not reserved inside MidBox.
	port = preferred
	for attempt := 0; attempt < maxPortScanAttempts && port <= 65535; attempt++ {
		if !used[port] {
			return port, nil
		}
		port++
	}
	return 0, fmt.Errorf("no available port found starting from %d", preferred)
}

// reconcileNamespacePorts ensures non-default namespaces do not hold conflicting default
// ports for newly added or disabled services (e.g. namespaces created before postgres landed).
func (s *Supervisor) reconcileNamespacePorts() {
	metas := s.registry.List()
	if len(metas) == 0 {
		return
	}

	_ = s.cfgMgr.Update(func(c *config.Config) error {
		if len(c.Projects) <= 1 {
			return nil
		}

		// Reserve all ports belonging to "default" first.
		used := make(map[int]bool)
		if defProj, ok := c.Projects["default"]; ok {
			for _, m := range metas {
				if sc, has := defProj.Services[m.Type]; has && sc.Port > 0 {
					used[sc.Port] = true
				} else if m.DefaultPort > 0 {
					used[m.DefaultPort] = true
				}
			}
			for _, sc := range defProj.Services {
				if sc.Port > 0 {
					used[sc.Port] = true
				}
			}
		}

		names := make([]string, 0, len(c.Projects))
		for name := range c.Projects {
			if name != "default" {
				names = append(names, name)
			}
		}
		sort.Strings(names)

		// Also record explicitly customized/enabled ports from non-default namespaces
		// so reassigned ports never collide with them.
		for _, name := range names {
			p := c.Projects[name]
			for _, m := range metas {
				sc, exists := p.Services[m.Type]
				if exists && sc.Port > 0 && (sc.Enabled || sc.Port != m.DefaultPort) {
					used[sc.Port] = true
				}
			}
		}

		changed := false
		for _, name := range names {
			p := c.Projects[name]
			if p.Services == nil {
				p.Services = make(map[string]config.ServiceConfig, len(metas))
			}
			for _, m := range metas {
				sc, exists := p.Services[m.Type]
				needsAssign := !exists || sc.Port <= 0 || (!sc.Enabled && sc.Port == m.DefaultPort && used[sc.Port])
				if !needsAssign {
					used[sc.Port] = true
					continue
				}
				host := sc.Host
				if host == "" {
					host = m.DefaultHost
				}
				port, err := allocateAvailablePort(used, host, m.DefaultPort)
				if err != nil {
					continue
				}
				used[port] = true
				if !exists {
					sc = defaultServiceConfig(m)
				}
				sc.Host = host
				sc.Port = port
				p.Services[m.Type] = sc
				changed = true
			}
			c.Projects[name] = p
		}
		if !changed {
			return errNoConfigChange
		}
		return nil
	})
}

var errNoConfigChange = fmt.Errorf("no config change")

// AllocateAvailablePorts assigns non-conflicting available TCP ports for every
// registered service in project (used by ephemeral workspaces so all services
// cleanly avoid ports occupied by host processes or other MidBox instances).
func (s *Supervisor) AllocateAvailablePorts(project string, extraReservedPorts ...int) error {
	metas := s.registry.List()
	if len(metas) == 0 {
		return nil
	}
	return s.cfgMgr.Update(func(c *config.Config) error {
		if project == "" {
			project = c.ActiveProject
		}
		proj, ok := c.Projects[project]
		if !ok {
			return fmt.Errorf("project %q does not exist", project)
		}
		used := make(map[int]bool)
		for _, p := range extraReservedPorts {
			if p > 0 {
				used[p] = true
			}
		}
		for otherName, otherProj := range c.Projects {
			if otherName == project {
				continue
			}
			for _, m := range metas {
				if sc, has := otherProj.Services[m.Type]; has && sc.Port > 0 {
					used[sc.Port] = true
				} else if m.DefaultPort > 0 {
					used[m.DefaultPort] = true
				}
			}
			for _, sc := range otherProj.Services {
				if sc.Port > 0 {
					used[sc.Port] = true
				}
			}
		}
		s.mu.RLock()
		for k, inst := range s.instances {
			if k.project == project {
				continue
			}
			if (inst.state == StateRunning || inst.state == StateStarting) && inst.port > 0 {
				used[inst.port] = true
			}
		}
		s.mu.RUnlock()

		if proj.Services == nil {
			proj.Services = make(map[string]config.ServiceConfig, len(metas))
		}
		for _, m := range metas {
			sc, exists := proj.Services[m.Type]
			if !exists {
				sc = defaultServiceConfig(m)
			}
			host := sc.Host
			if host == "" {
				host = m.DefaultHost
			}
			preferred := sc.Port
			if preferred <= 0 {
				preferred = m.DefaultPort
			}
			port, err := allocateAvailablePort(used, host, preferred)
			if err != nil {
				return err
			}
			used[port] = true
			sc.Host = host
			sc.Port = port
			proj.Services[m.Type] = sc
		}
		c.Projects[project] = proj
		return nil
	})
}

// shouldAutoIncrementOnStart reports whether a service should automatically increment
// its port when its target port is unavailable at StartService time.
// Any service without explicit config, still on its default port, or explicitly opting
// into AutoIncrementPortOnConflict will step forward to the next free port automatically,
// while user-customized non-default ports preserve strict collision reporting.
func shouldAutoIncrementOnStart(meta ServiceMeta, hasExplicitCfg bool, configuredPort int) bool {
	return !hasExplicitCfg || configuredPort <= 0 || configuredPort == meta.DefaultPort || meta.AutoIncrementPortOnConflict
}

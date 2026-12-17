package core

import (
	"fmt"
	"sort"
	"sync"
)

// Registry manages all compiled-in optional middleware plugins.
type Registry struct {
	mu        sync.RWMutex
	factories map[string]Factory
	metas     map[string]ServiceMeta
}

// NewRegistry creates an empty middleware plugin registry.
func NewRegistry() *Registry {
	return &Registry{
		factories: make(map[string]Factory),
		metas:     make(map[string]ServiceMeta),
	}
}

// Register adds a middleware plugin factory to the registry.
func (r *Registry) Register(factory Factory) error {
	if factory == nil {
		return fmt.Errorf("nil service factory")
	}
	probe := factory()
	meta := probe.Meta()
	if meta.Type == "" {
		return fmt.Errorf("service meta type cannot be empty")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.factories[meta.Type]; exists {
		return fmt.Errorf("service %q already registered", meta.Type)
	}
	r.factories[meta.Type] = factory
	r.metas[meta.Type] = meta
	return nil
}

// MustRegister panics if plugin registration fails.
func (r *Registry) MustRegister(factory Factory) {
	if err := r.Register(factory); err != nil {
		panic(err)
	}
}

// New instantiates a registered middleware service by type.
func (r *Registry) New(serviceType string) (Service, error) {
	r.mu.RLock()
	factory, ok := r.factories[serviceType]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown middleware %q", serviceType)
	}
	return factory(), nil
}

// Meta returns metadata for a registered middleware type.
func (r *Registry) Meta(serviceType string) (ServiceMeta, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	m, ok := r.metas[serviceType]
	return m, ok
}

// List returns metadata for all registered middlewares sorted by type name.
func (r *Registry) List() []ServiceMeta {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]ServiceMeta, 0, len(r.metas))
	for _, m := range r.metas {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Type < out[j].Type
	})
	return out
}

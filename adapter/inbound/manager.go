package inbound

import (
	"context"
	"sync"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	E "github.com/sagernet/sing/common/exceptions"
)

var _ adapter.InboundManager = (*Manager)(nil)

type Manager struct {
	registry     adapter.InboundRegistry
	endpoint     adapter.EndpointManager
	access       sync.Mutex
	inbounds     []adapter.Inbound
	inboundByTag map[string]adapter.Inbound
	// scope is the child scope the manager was started in. It is retained so
	// dynamically created inbounds (hot reload) can be started, and removed
	// inbounds can be closed, through the same scope that owns their lifecycle.
	scope   *adapter.Scope
	started bool
}

func NewManager(registry adapter.InboundRegistry, endpoint adapter.EndpointManager) *Manager {
	return &Manager{
		registry:     registry,
		endpoint:     endpoint,
		inboundByTag: make(map[string]adapter.Inbound),
	}
}

func (m *Manager) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	m.access.Lock()
	m.scope = scope
	m.started = true
	inbounds := m.inbounds
	m.access.Unlock()
	for _, inbound := range inbounds {
		name := "inbound/" + inbound.Type() + "[" + inbound.Tag() + "]"
		err := scope.Start(name, inbound, stage)
		if err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) Inbounds() []adapter.Inbound {
	m.access.Lock()
	defer m.access.Unlock()
	return m.inbounds
}

func (m *Manager) Get(tag string) (adapter.Inbound, bool) {
	m.access.Lock()
	inbound, found := m.inboundByTag[tag]
	m.access.Unlock()
	if found {
		return inbound, true
	}
	return m.endpoint.Get(tag)
}

func (m *Manager) Create(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, outboundType string, options any) error {
	inbound, err := m.registry.Create(ctx, router, logger, tag, outboundType, options)
	if err != nil {
		return err
	}
	m.access.Lock()
	_, loaded := m.inboundByTag[tag]
	if loaded {
		m.access.Unlock()
		return E.New("duplicate inbound tag: ", tag)
	}
	m.inbounds = append(m.inbounds, inbound)
	m.inboundByTag[tag] = inbound
	scope := m.scope
	started := m.started
	m.access.Unlock()
	// Inbounds added after the box is running (hot reload) must be started here,
	// since the box's one-time startComponents pass has already completed.
	if started && scope != nil {
		name := "inbound/" + inbound.Type() + "[" + inbound.Tag() + "]"
		for _, stage := range adapter.ListStartStages {
			err = E.Append(err, scope.Start(name, inbound, stage), func(err error) error {
				return E.Cause(err, "start ", name)
			})
		}
		if err != nil {
			// Roll back registration so a retry can recreate the inbound.
			m.access.Lock()
			delete(m.inboundByTag, tag)
			for i, it := range m.inbounds {
				if it == inbound {
					m.inbounds = append(m.inbounds[:i], m.inbounds[i+1:]...)
					break
				}
			}
			m.access.Unlock()
			_ = scope.CloseComponent(inbound)
			return err
		}
	}
	return nil
}

// Close stops and unregisters every inbound without touching the shared
// router/outbounds, enabling a graceful drain before the enclosing box closes.
func (m *Manager) Close() error {
	m.access.Lock()
	inbounds := m.inbounds
	scope := m.scope
	m.inbounds = nil
	m.inboundByTag = make(map[string]adapter.Inbound)
	m.started = false
	m.access.Unlock()
	var err error
	if scope != nil {
		for _, inbound := range inbounds {
			err = E.Append(err, scope.CloseComponent(inbound), func(err error) error {
				return E.Cause(err, "close inbound/", inbound.Type(), "[", inbound.Tag(), "]")
			})
		}
	}
	return err
}

// Remove stops and unregisters a single inbound by tag, freeing its listen
// port so Create() can bind the same port during a hot reload.
func (m *Manager) Remove(tag string) error {
	m.access.Lock()
	inbound, found := m.inboundByTag[tag]
	if !found {
		m.access.Unlock()
		return E.New("inbound not found: ", tag)
	}
	delete(m.inboundByTag, tag)
	for i, it := range m.inbounds {
		if it == inbound {
			m.inbounds = append(m.inbounds[:i], m.inbounds[i+1:]...)
			break
		}
	}
	scope := m.scope
	m.access.Unlock()
	if scope != nil {
		return scope.CloseComponent(inbound)
	}
	return nil
}

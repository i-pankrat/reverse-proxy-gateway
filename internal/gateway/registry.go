package gateway

import (
	"sync/atomic"

	"github.com/hashicorp/yamux"
)

// agentRegistry stores the single active yamux session lock-free.
type agentRegistry struct {
	session atomic.Pointer[yamux.Session]
}

// Replace registers next as the active session and closes any previous session.
func (r *agentRegistry) Replace(next *yamux.Session) {
	prev := r.session.Swap(next)
	if prev != nil && prev != next {
		_ = prev.Close()
	}
}

// Get returns the active session if connected and open, otherwise nil.
func (r *agentRegistry) Get() *yamux.Session {
	sess := r.session.Load()
	if sess == nil || sess.IsClosed() {
		return nil
	}
	return sess
}

// ClearIfMatches removes sess from the registry if it is still the active one.
func (r *agentRegistry) ClearIfMatches(sess *yamux.Session) {
	r.session.CompareAndSwap(sess, nil)
}

// Close clears and closes the currently active session.
func (r *agentRegistry) Close() {
	if prev := r.session.Swap(nil); prev != nil {
		_ = prev.Close()
	}
}

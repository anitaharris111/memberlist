package memberlist

import (
	"time"
)

// handleAlive is called when we receive an alive message.
// It returns true if the message was processed, false if it was ignored.
func (m *Memberlist) handleAlive(alive *alive) bool {
	// If we've got an alive message about ourselves, we need to refute it
	if alive.Node == m.config.Name {
		m.nodeLock.Lock()
		state, exists := m.nodeMap[alive.Node]
		var incarnation uint32
		if exists {
			incarnation = state.Incarnation
		}
		m.nodeLock.Unlock()

		if alive.Incarnation >= incarnation {
			m.refute(state, alive.Incarnation)
		}
		return false
	}

	m.nodeLock.Lock()
	defer m.nodeLock.Unlock()

	state, exists := m.nodeMap[alive.Node]

	// If we've already got a record of this node, we need to check if the
	// alive message is newer.
	if exists {
		if alive.Incarnation <= state.Incarnation {
			return false
		}
	}

	// If we don't know about this node, we need to add it.
	if !exists {
		state = &nodeState{
			Node: Node{
				Name: alive.Node,
				Addr: alive.Addr,
				Port: alive.Port,
				Meta: alive.Meta,
			},
			State:       StateAlive,
			Incarnation: alive.Incarnation,
		}
		m.nodeMap[alive.Node] = state
		m.nodes = append(m.nodes, state)
	} else {
		// Update the state
		state.Incarnation = alive.Incarnation
		state.State = StateAlive
		state.Addr = alive.Addr
		state.Port = alive.Port
		state.Meta = alive.Meta
	}

	state.LastStateChange = time.Now()

	// Notify any listeners
	m.notifyAlive(state)

	return true
}

func (m *Memberlist) handleSuspect(suspect *suspect) {
	// If we've got a suspect message about ourselves, we need to refute it
	if suspect.Node == m.config.Name {
		m.nodeLock.Lock()
		state, exists := m.nodeMap[suspect.Node]
		var incarnation uint32
		if exists {
			incarnation = state.Incarnation
		}
		m.nodeLock.Unlock()

		if suspect.Incarnation >= incarnation {
			m.refute(state, suspect.Incarnation)
		}
		return
	}

	m.nodeLock.Lock()
	defer m.nodeLock.Unlock()

	state, exists := m.nodeMap[suspect.Node]

	// If we've already got a record of this node, we need to check if the
	// suspect message is newer.
	if exists {
		if state.State == StateDead {
			return
		}

		if suspect.Incarnation < state.Incarnation {
			return
		}

		// If the node is already suspect, we don't need to do anything.
		if state.State == StateSuspect {
			return
		}
	}

	// If we don't know about this node, we can't suspect it.
	if !exists {
		return
	}

	// Update the state
	state.State = StateSuspect
	state.LastStateChange = time.Now()

	// Start a timer to transition to dead if we don't hear an alive message
	// soon.
	m.suspectNode(state)
}

func (m *Memberlist) handleDead(dead *dead) {
	m.nodeLock.Lock()
	defer m.nodeLock.Unlock()

	state, exists := m.nodeMap[dead.Node]

	// If we don't know about this node, we don't care.
	if !exists {
		return
	}

	// If the node is already dead, we don't need to do anything.
	if state.State == StateDead {
		return
	}

	// If the dead message is older than the current state, ignore it.
	if dead.Incarnation < state.Incarnation {
		return
	}

	// Update the state
	state.State = StateDead
	state.LastStateChange = time.Now()

	// If this is us, we need to refute it!
	if dead.Node == m.config.Name {
		m.refute(state, dead.Incarnation)
		return
	}

	// Notify any listeners
	m.notifyDead(state)

	// Start a timer to reap the node
	m.reapNode(state)
}

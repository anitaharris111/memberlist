package memberlist

import (
	"net"
	"testing"
)

func TestMemberlist_SuspectDeadRace(t *testing.T) {
	c := DefaultLocalConfig()
	c.Name = "local"
	c.BindAddr = "127.0.0.1"
	c.BindPort = 0

	m, err := Create(c)
	if err != nil {
		t.Fatalf("err: %s", err)
	}
	defer m.Shutdown()

	// Add a mock node to nodeMap and nodes list
	m.nodeLock.Lock()
	nodeName := "mock-node"
	state := &nodeState{
		Node: Node{
			Name: nodeName,
			Addr: net.ParseIP("127.0.0.2"),
			Port: 9999,
		},
		State:       StateDead,
		Incarnation: 10,
	}
	m.nodeMap[nodeName] = state
	m.nodes = append(m.nodes, state)
	m.nodeLock.Unlock()

	// Now send a suspect message for the mock node with a higher incarnation
	m.handleSuspect(&suspect{
		Incarnation: 11,
		Node:        nodeName,
		From:        "some-other-node",
	})

	// Verify that the node state remains StateDead
	m.nodeLock.Lock()
	defer m.nodeLock.Unlock()
	if state.State != StateDead {
		t.Fatalf("expected state to remain StateDead, got %v", state.State)
	}
}

func TestMemberlist_SuspectDeadRace_Concurrent(t *testing.T) {
	c := DefaultLocalConfig()
	c.Name = "local"
	c.BindAddr = "127.0.0.1"
	c.BindPort = 0

	m, err := Create(c)
	if err != nil {
		t.Fatalf("err: %s", err)
	}
	defer m.Shutdown()

	nodeName := "mock-node"

	// Add the node as Alive first
	m.nodeLock.Lock()
	state := &nodeState{
		Node: Node{
			Name: nodeName,
			Addr: net.ParseIP("127.0.0.2"),
			Port: 9999,
		},
		State:       StateAlive,
		Incarnation: 10,
	}
	m.nodeMap[nodeName] = state
	m.nodes = append(m.nodes, state)
	m.nodeLock.Unlock()

	// Concurrently send suspect and dead messages
	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			m.handleSuspect(&suspect{
				Incarnation: uint32(10 + i),
				Node:        nodeName,
				From:        "some-other-node",
			})
		}
		close(done)
	}()

	m.handleDead(&dead{
		Incarnation: 10,
		Node:        nodeName,
		From:        "some-other-node",
	})

	<-done

	// Verify that the node state is StateDead
	m.nodeLock.Lock()
	defer m.nodeLock.Unlock()
	if state.State != StateDead {
		t.Fatalf("expected state to be StateDead, got %v", state.State)
	}
}

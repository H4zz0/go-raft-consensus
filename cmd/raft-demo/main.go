package main

import (
	"context"
	"sync"
	"time"

	"github.com/H4zz0/go-raft-consensus/internal/raft"
)

func main() {
	const numNodes = 3

	// Shared transport
	tr := raft.NewLocalTransport(numNodes)

	// Create nodes
	nodes := make([]*raft.Node, 0, numNodes)
	for id := 0; id < numNodes; id++ {
		var peers []int
		for j := 0; j < numNodes; j++ {
			if j != id {
				peers = append(peers, j)
			}
		}
		nodes = append(nodes, raft.NewNode(id, peers, tr))
	}

	// Context to stop all nodes
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(numNodes)
	for _, n := range nodes {
		go n.Run(ctx, &wg)
	}

	// Let the cluster run for 10 seconds
	time.Sleep(10 * time.Second)

	// Stop the cluster
	cancel()
	wg.Wait()
}

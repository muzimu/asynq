// Copyright 2026. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

package aredis

// Z represents a member-score pair for sorted set operations.
type Z struct {
	Score  float64
	Member interface{}
}

// Message is a pub/sub message delivered on a subscribed channel.
type Message struct {
	Channel string
	Payload string
}

// ClusterNode describes a Redis Cluster node endpoint.
type ClusterNode struct {
	ID   string
	Addr string
}

// ClusterSlot describes a Redis Cluster hash slot range.
type ClusterSlot struct {
	Start int
	End   int
	Nodes []ClusterNode
}

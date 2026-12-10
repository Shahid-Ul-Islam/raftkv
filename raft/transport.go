package raft

// Transport moves Messages between nodes. Raft assumes nothing about
// delivery: messages may be lost, duplicated, delayed or reordered. That
// makes it possible to put a fault-injecting proxy or wrapper between nodes
// without changing Raft code.
type Transport interface {
	// Send queues m for delivery to m.To. It must not block: if the message
	// cannot be queued (peer unreachable, queue full) it is dropped.
	Send(m Message)
	// Receive returns the channel on which incoming messages arrive.
	Receive() <-chan Message
	// Close stops the transport and releases its resources.
	Close() error
}

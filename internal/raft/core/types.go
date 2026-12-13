package core

import raftpb "github.com/IvanObreshkov/raft-lease-guard/internal/raft/proto"

// ServerID is the ID of a server in the cluster
type ServerID uint64

// ServerSet is a set of servers. It is a map with empty values, which is how we define a set in Go.
type ServerSet map[ServerID]struct{}

// NewServerSet returns a set holding ids.
func NewServerSet(ids ...ServerID) ServerSet {
	set := make(ServerSet, len(ids))
	for _, id := range ids {
		set.Add(id)
	}
	return set
}

// Add puts id in the set. Adding a server that is already present changes nothing.
func (s ServerSet) Add(id ServerID) {
	s[id] = struct{}{}
}

// Remove deletes id from the set. Removing a server that is not present changes nothing.
func (s ServerSet) Remove(id ServerID) {
	delete(s, id)
}

// Contains checks if an ID is in the set
func (s ServerSet) Contains(id ServerID) bool {
	_, ok := s[id]
	return ok
}

// RaftState is the complete state of a Raft server at any given point: *Follower, *Candidate, or *Leader, as per
// Section 5.1 and Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf). The set of variants is closed to
// this package, and the marker method has a pointer receiver, so only *Follower, *Candidate, and *Leader satisfy it.
//
//sumtype:decl
type RaftState interface {
	isRaftState()
}

// raftVolatileStateLeader is the non-persisted state of a Leader Raft server, it is reinitialized after an election
type raftVolatileStateLeader struct {
	// NextIndex is, for each server, index of the next log entry to send to that server (initialized to leader last
	// log index + 1) as per Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf)
	NextIndex map[ServerID]uint64
	// MatchIndex is, for each server, index of highest log entry known to be replicated on server (initialized to 0,
	// increases monotonically) as per Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf)
	MatchIndex map[ServerID]uint64
}

// Leader is the server that handles client requests and replicates the log, as per Section 5.1 from the
// [Raft paper](https://raft.github.io/raft.pdf).
type Leader struct {
	RaftPersistedState
	RaftVolatileState
	raftVolatileStateLeader
}

func (*Leader) isRaftState() {}

// Event is one input to the state machine: a message that arrived from another server, or one tick of the clock. The
// set of variants is closed to this package, so a type switch in Transition covers every input there is.
//
// TODO: add the remaining variants, such as a command from a client.
//
//sumtype:decl
type Event interface {
	isEvent()
}

// MessageReceived is a RaftMessage that arrived from another server.
type MessageReceived struct {
	Message *raftpb.RaftMessage
}

func (MessageReceived) isEvent() {}

// ElectionTimeout reports that the election timer elapsed without hearing from a leader or granting a vote.
type ElectionTimeout struct{}

func (ElectionTimeout) isEvent() {}

// HeartbeatTimeout reports that the leader's heartbeat timer elapsed and it is time to send heartbeats.
type HeartbeatTimeout struct{}

func (HeartbeatTimeout) isEvent() {}

// IOOp is a side effect requested by the state machine. The caller must execute ops in order
// (in particular, PersistState before any SendRPC that follows it).
//
//sumtype:decl
type IOOp interface {
	isIOOp()
}

// SendRPC instructs the caller to send Message to the peer identified by Message.To.
type SendRPC struct {
	Message *raftpb.RaftMessage
}

func (SendRPC) isIOOp() {}

// PersistState instructs the caller to write State to durable storage before sending subsequent RPCs.
type PersistState struct {
	State RaftPersistedState
}

func (PersistState) isIOOp() {}

// ResetElectionTimer instructs the caller to (re)start the election timer with a fresh randomized timeout.
type ResetElectionTimer struct{}

func (ResetElectionTimer) isIOOp() {}

// StopElectionTimer instructs the caller to stop the election timer (emitted when becoming Leader).
type StopElectionTimer struct{}

func (StopElectionTimer) isIOOp() {}

// ResetHeartbeatTimer instructs the caller to (re)start the heartbeat timer for the next heartbeat interval.
type ResetHeartbeatTimer struct{}

func (ResetHeartbeatTimer) isIOOp() {}

// StopHeartbeatTimer instructs the caller to stop the heartbeat timer (emitted when stepping down from Leader).
type StopHeartbeatTimer struct{}

func (StopHeartbeatTimer) isIOOp() {}

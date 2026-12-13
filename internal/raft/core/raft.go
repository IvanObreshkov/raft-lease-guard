// Package core is the Raft state machine without any I/O: it consumes Events and mutates its state in place.
package core

// RaftPersistedState is the state of a Raft server persisted on stable storage before responding to RPCs
// See: Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf)
type RaftPersistedState struct {
	// CurrentTerm is the latest term the server has seen, initialized to 0 on first boot of the cluster and increasing
	// monotonically, as per Figure 2 and Section 5.1 from the [Raft paper](https://raft.github.io/raft.pdf). It serves
	// as a [logical clock](https://dl.acm.org/doi/pdf/10.1145/359545.359563) that lets servers detect obsolete
	// information, such as a stale leader.
	CurrentTerm uint64
	// VotedFor is the candidateId (ServerID) that received this server's vote in the current term, or nil if it has not
	// voted, as per Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf). Votes are per term, so it is reset
	// to nil whenever CurrentTerm changes.
	VotedFor *ServerID
	// Log holds the replicated log entries; each entry contains a command for the replicated state machine and the term
	// when the entry was received by the leader. The first index is 1, as per Figure 2 and Section 5.3 from the
	// [Raft paper](https://raft.github.io/raft.pdf).
	Log Log
}

func (p RaftPersistedState) persistedState() RaftPersistedState { return p }

// RaftVolatileState is the non-persisted state of a Raft server, regardless of its current RaftState.
type RaftVolatileState struct {
	// CommitIndex is the index of highest log entry known to be committed (initialized to 0, increases monotonically)
	// as per Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf)
	CommitIndex uint64
	// LastApplied is the index of highest log entry applied to state machine (initialized to 0, increases monotonically)
	// as per Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf)
	LastApplied uint64
}

func (v RaftVolatileState) volatileState() RaftVolatileState { return v }

// Raft is the consensus core. It performs no I/O and owns no timers: Transition applies an event and returns the
// IOOps for the Server to execute.
type Raft struct {
	SelfID ServerID
	Peers  ServerSet
	// State is the current state of the server: Follower, Candidate, or Leader, as per Section 5.1 from the
	// [Raft paper](https://raft.github.io/raft.pdf). It is never nil: a server starts as a Follower, as per Section 5.2.
	State RaftState
}

// NewRaft returns a server that starts as a Follower, as per Section 5.2 from the
// [Raft paper](https://raft.github.io/raft.pdf).
func NewRaft(selfID ServerID, peers ServerSet) Raft {
	return Raft{
		SelfID: selfID,
		Peers:  peers,
		State: Follower{
			RaftPersistedState: RaftPersistedState{Log: NewLog()},
		},
	}
}

// Transition applies event to this server, as per the Rules for Servers in Figure 2 from the
// [Raft paper](https://raft.github.io/raft.pdf). It mutates the state in place and performs no I/O, so the only caller
// may be the single goroutine that owns this Raft.
func (r *Raft) Transition(event Event) []IOOp {
	var ioOps []IOOp

	// All Servers (§5.1): if RPC request or response contains term T > currentTerm,
	// set currentTerm = T and immediately convert to follower before handling the message.
	if ev, ok := event.(MessageReceived); ok && ev.Message.Term > r.State.persistedState().CurrentTerm {
		var stepDownOps []IOOp
		r.State, stepDownOps = convertToFollower(r.State, ev.Message.Term)
		ioOps = append(ioOps, stepDownOps...)
	}

	var stepOps []IOOp
	switch st := r.State.(type) {
	case Follower:
		r.State, stepOps = st.transition(*r, event)

	case Candidate:
		r.State, stepOps = st.transition(*r, event)

	case Leader:
		// TODO: r.State, stepOps = st.transition(*r, event), once leader.go defines it.
	}

	return append(ioOps, stepOps...)
}

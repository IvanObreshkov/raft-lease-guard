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

// RaftState is a server's current state: Follower, Candidate, or Leader (§5.1).
//
//sumtype:decl
type RaftState interface {
	isRaftState()
	persistedState() RaftPersistedState
	volatileState() RaftVolatileState
}

// Raft is the sans-I/O Raft state machine.
type Raft struct {
	selfID ServerID
	peers  ServerSet // excludes selfID
	state  RaftState
}

// NewRaft returns a Raft server starting as a Follower (§5.2).
func NewRaft(selfID ServerID, peers ServerSet) Raft {
	otherPeers := NewServerSet()
	for id := range peers {
		if id != selfID {
			otherPeers.Add(id)
		}
	}

	return Raft{
		selfID: selfID,
		peers:  otherPeers,
		state: Follower{
			RaftPersistedState: RaftPersistedState{Log: NewLog()},
		},
	}
}

func (r *Raft) majority() int {
	total := len(r.peers) + 1

	return total/2 + 1
}

// Transition applies event per Figure 2 (Rules for Servers) and returns the IOOps to execute in order.
// Must be called from a single goroutine (e.g. Server's main loop).
func (r *Raft) Transition(event Event) []IOOp {
	// All Servers (§5.1): if RPC request or response contains term T > currentTerm,
	// set currentTerm = T and immediately convert to follower before handling the message.
	var stepDownOps []IOOp
	switch ev := event.(type) {
	case MessageReceived:
		if ev.Message.Term > r.state.persistedState().CurrentTerm {
			r.state, stepDownOps = convertToFollower(r.state, ev.Message.Term)
		}

	case ElectionTimeout, HeartbeatTimeout:
		// no-op
	}

	var stepOps []IOOp
	switch st := r.state.(type) {
	case Follower:
		r.state, stepOps = r.transitionFromFollower(st, event)

	case Candidate:
		r.state, stepOps = r.transitionFromCandidate(st, event)

	case Leader:
		// TODO: r.state, stepOps = r.transitionFromLeader(st, event), once leader.go defines it.
	}

	return append(stepDownOps, stepOps...)
}

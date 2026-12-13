package core

// Candidate is a server running an election for CurrentTerm, as per Section 5.2 from the
// [Raft paper](https://raft.github.io/raft.pdf).
type Candidate struct {
	RaftPersistedState
	RaftVolatileState
	// VotesReceived is the set of servers that granted this candidate their vote in CurrentTerm, itself included, as per
	// the Candidates rules in Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf). Being a set, a server that
	// replies twice, because a RequestVote was retried, still counts as one vote.
	VotesReceived ServerSet
}

func (*Candidate) isRaftState() {}

// TODO: Add CandidateNextState here similar ot follower.go

// transition is the Candidates box of Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf).
func (c *Candidate) transition(r *Raft, event Event) (RaftState, []IOOp) {
	return c, nil
}

// newCandidate returns the state a server enters when it starts an election: it has already voted for itself, as per
// the Candidates rules in Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf).
func newCandidate(persisted RaftPersistedState, volatile RaftVolatileState, self ServerID) *Candidate {
	return &Candidate{
		RaftPersistedState: persisted,
		RaftVolatileState:  volatile,
		VotesReceived:      NewServerSet(self),
	}
}

package core

// Candidate is a server running an election for CurrentTerm, as per Section 5.2 from the
// [Raft paper](https://raft.github.io/raft.pdf).
type Candidate struct {
	// VotesReceived is the set of servers that granted this candidate their vote in CurrentTerm, itself included, as per
	// the Candidates rules in Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf). Being a set, a server that
	// replies twice, because a RequestVote was retried, still counts as one vote.
	VotesReceived ServerSet
	// TicksUntilElection counts down on every Tick. At zero the candidate starts a new election, as per the Candidates
	// rules in Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf).
	TicksUntilElection int
}

func (*Candidate) isServerState() {}

// transition is the Candidates box of Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf).
func (c *Candidate) transition(r *Raft, event Event) {}

// newCandidate returns the state a server enters when it starts an election: it has already voted for itself, and its
// election timer is running, as per the Candidates rules in Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf).
func newCandidate(self ServerID, ticksUntilElection int) *Candidate {
	return &Candidate{
		VotesReceived:      NewServerSet(self),
		TicksUntilElection: ticksUntilElection,
	}
}

// becomeCandidate performs "On conversion to candidate, start election" from the Candidates rules in Figure 2 of the
// [Raft paper](https://raft.github.io/raft.pdf). It replaces r.ServerState, so a caller must not touch its old state
// value afterwards.
func (r *Raft) becomeCandidate() {
	// TODO: Return a transtiion result, the mutation should happen in the Raft, not here

	// TODO: increment CurrentTerm, record the vote for self in VotedFor, set r.ServerState to
	// newCandidate(r.ID, r.drawElectionTicks()), and send RequestVote to every other server.
	r.CurrentTerm++

}

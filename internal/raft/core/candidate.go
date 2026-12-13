package core

import raftpb "github.com/IvanObreshkov/raft-lease-guard/internal/raft/proto"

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

func (Candidate) isRaftState() {}

// CandidateNextState is the set of RaftStates a Candidate may transition into: Follower, Candidate, or Leader,
// as per Figure 4 from the [Raft paper](https://raft.github.io/raft.pdf).
//
//sumtype:decl
type CandidateNextState interface {
	RaftState
	isCandidateNextState()
}

func (Follower) isCandidateNextState()  {}
func (Candidate) isCandidateNextState() {}
func (Leader) isCandidateNextState()    {}

// transition is the Candidates box of Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf).
func (c Candidate) transition(r Raft, event Event) (CandidateNextState, []IOOp) {
	switch event.(type) {
	case ElectionTimeout:
		return startElection(r, c.RaftPersistedState, c.RaftVolatileState)
	}

	return c, nil
}

// startElection implements "On conversion to candidate, start election" from Figure 2 of the Raft paper.
func startElection(r Raft, persisted RaftPersistedState, volatile RaftVolatileState) (Candidate, []IOOp) {
	nextPersisted := RaftPersistedState{
		CurrentTerm: persisted.CurrentTerm + 1,
		VotedFor:    &r.SelfID,
		Log:         persisted.Log,
	}

	ioOps := []IOOp{PersistState{State: nextPersisted}, ResetElectionTimer{}}

	for peer := range r.Peers {
		if peer == r.SelfID {
			continue
		}

		ioOps = append(ioOps, SendRPC{
			Message: &raftpb.RaftMessage{
				From: uint64(r.SelfID),
				To:   uint64(peer),
				Term: nextPersisted.CurrentTerm,
				Payload: &raftpb.RaftMessage_RequestVote{
					RequestVote: &raftpb.RequestVoteRequest{
						LastLogIndex: nextPersisted.Log.LastIndex(),
						LastLogTerm:  nextPersisted.Log.LastTerm(),
					},
				},
			},
		})
	}

	return Candidate{
		RaftPersistedState: nextPersisted,
		RaftVolatileState:  volatile,
		VotesReceived:      NewServerSet(r.SelfID),
	}, ioOps
}

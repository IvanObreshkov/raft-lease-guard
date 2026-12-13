package core

import raftpb "github.com/IvanObreshkov/raft-lease-guard/internal/raft/proto"

// Follower is the passive state: it issues no requests of its own and only responds to leaders and candidates, as per
// Section 5.2 from the [Raft paper](https://raft.github.io/raft.pdf).
type Follower struct {
	RaftPersistedState
	RaftVolatileState
}

func (Follower) isRaftState() {}

// FollowerNextState is the subset of RaftState a Follower may transition into: it either stays a Follower or becomes
// a Candidate (never a Leader), as per Figure 4 from the [Raft paper](https://raft.github.io/raft.pdf).
//
//sumtype:decl
type FollowerNextState interface {
	RaftState
	isFollowerNextState()
}

func (Follower) isFollowerNextState()  {}
func (Candidate) isFollowerNextState() {}

// transitionFromFollower is the Followers box of Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf).
func (r *Raft) transitionFromFollower(st Follower, event Event) (FollowerNextState, []IOOp) {
	switch ev := event.(type) {
	case ElectionTimeout:
		return r.startElection(st.RaftPersistedState, st.RaftVolatileState)

	case MessageReceived:
		switch payload := ev.Message.Payload.(type) {
		case *raftpb.RaftMessage_RequestVote:
			// 1. Reply false if term < currentTerm (§5.1).
			if ev.Message.Term < st.CurrentTerm {
				return st, []IOOp{requestVoteResponse(r.selfID, ev.Message.From, st.CurrentTerm, false)}
			}

			// 2. If votedFor is null or candidateId, and candidate's log is at least as up-to-date as receiver's log,
			// grant vote (§5.2, §5.4).
			candidateID := ServerID(ev.Message.From)
			if (st.VotedFor == nil || *st.VotedFor == candidateID) &&
				st.Log.isUpToDate(payload.RequestVote.LastLogIndex, payload.RequestVote.LastLogTerm) {
				persisted := RaftPersistedState{
					CurrentTerm: st.CurrentTerm,
					VotedFor:    &candidateID,
					Log:         st.Log,
				}

				return Follower{
					RaftPersistedState: persisted,
					RaftVolatileState:  st.RaftVolatileState,
				}, []IOOp{
					PersistState{State: persisted},
					ResetElectionTimer{},
					requestVoteResponse(r.selfID, ev.Message.From, st.CurrentTerm, true),
				}
			}

			return st, []IOOp{requestVoteResponse(r.selfID, ev.Message.From, st.CurrentTerm, false)}

		case *raftpb.RaftMessage_AppendEntries:
			// TODO: Impl when we get to Log Replication
			_ = payload.AppendEntries

		case *raftpb.RaftMessage_RequestVoteResponse, *raftpb.RaftMessage_AppendEntriesResponse:
			// Ignore late responses delayed by the network after this server stepped down from Candidate or Leader.
		}
	}

	return st, nil
}

// convertToFollower transitions any server state to a Follower at newTerm with VotedFor cleared (Figure 2, All Servers).
func convertToFollower(state RaftState, newTerm uint64) (Follower, []IOOp) {
	persisted := RaftPersistedState{
		CurrentTerm: newTerm,
		VotedFor:    nil,
		Log:         state.persistedState().Log,
	}

	ioOps := []IOOp{PersistState{State: persisted}}

	switch state.(type) {
	case Follower:
		// Already a follower; only updates term and clears VotedFor.

	case Candidate:
		// No timer change (only Leader stops the election timer and runs a heartbeat timer).

	case Leader:
		ioOps = append(ioOps, StopHeartbeatTimer{}, ResetElectionTimer{})
	}

	return Follower{
		RaftPersistedState: persisted,
		RaftVolatileState:  state.volatileState(),
	}, ioOps
}

func requestVoteResponse(from ServerID, to uint64, term uint64, granted bool) SendRPC {
	return SendRPC{Message: &raftpb.RaftMessage{
		From: uint64(from),
		To:   to,
		Term: term,
		Payload: &raftpb.RaftMessage_RequestVoteResponse{
			RequestVoteResponse: &raftpb.RequestVoteResponse{VoteGranted: granted},
		},
	}}
}

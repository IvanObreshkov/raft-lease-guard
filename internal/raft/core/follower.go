package core

import raftpb "github.com/IvanObreshkov/raft-lease-guard/internal/raft/proto"

// Follower is the passive state: it issues no requests of its own and only responds to leaders and candidates, as per
// Section 5.2 from the [Raft paper](https://raft.github.io/raft.pdf).
type Follower struct {
	RaftPersistedState
	RaftVolatileState
}

func (*Follower) isRaftState() {}

// FollowerNextState is the subset of RaftState a Follower may transition into: it either stays a *Follower or becomes
// a *Candidate (never a *Leader), as per Figure 4 from the [Raft paper](https://raft.github.io/raft.pdf).
//
//sumtype:decl
type FollowerNextState interface {
	RaftState
	isFollowerNextState()
}

func (*Follower) isFollowerNextState()  {}
func (*Candidate) isFollowerNextState() {}

// transition is the Followers box of Figure 2 from the [Raft paper](https://raft.github.io/raft.pdf).
func (st *Follower) transition(r *Raft, event Event) (FollowerNextState, []IOOp) {
	switch event.(type) {
	case ElectionTimeout:
		persisted := RaftPersistedState{
			CurrentTerm: st.CurrentTerm + 1,
			VotedFor:    &r.SelfID,
			Log:         st.Log,
		}

		ioOps := []IOOp{PersistState{State: persisted}, ResetElectionTimer{}}

		for peer := range r.Peers {
			if peer == r.SelfID {
				continue
			}

			ioOps = append(ioOps, SendRPC{
				Message: &raftpb.RaftMessage{
					From: uint64(r.SelfID),
					To:   uint64(peer),
					Term: persisted.CurrentTerm,
					Payload: &raftpb.RaftMessage_RequestVote{
						RequestVote: &raftpb.RequestVoteRequest{
							LastLogIndex: persisted.Log.LastIndex(),
							LastLogTerm:  persisted.Log.LastTerm(),
						},
					},
				},
			})
		}

		return newCandidate(persisted, st.RaftVolatileState, r.SelfID), ioOps
	case HeartbeatTimeout:
		// Ignore stale heartbeat timeouts that may have fired while stepping down.
	case MessageReceived:
		// TODO(human): "Respond to RPCs from candidates and leaders". Apply the receiver rules for RequestVote and
		// AppendEntries from Figure 2 to this server's state, and emit ResetElectionTimer{} when the message is from
		// the current leader or when this server grants its vote.
	}
	return st, nil
}

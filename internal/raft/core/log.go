package core

import raftpb "github.com/IvanObreshkov/raft-lease-guard/internal/raft/proto"

// Log is the 1-indexed replicated log from Figure 2 and Section 5.3 of the [Raft paper](https://raft.github.io/raft.pdf).
// entries[0] is always the sentinel {Index: 0, Term: 0} (or later, the snapshot boundary), so real entries start at
// index 1 and entries is never empty.
type Log struct {
	entries []*raftpb.LogEntry
}

// NewLog returns an empty Log containing only the sentinel entry at index 0.
func NewLog() Log {
	return Log{
		entries: []*raftpb.LogEntry{{Index: 0, Term: 0}},
	}
}

// LastIndex returns the index of the last entry in the log, or 0 if the log has no entries.
func (l Log) LastIndex() uint64 {
	return l.entries[len(l.entries)-1].Index
}

// LastTerm returns the term of the last entry in the log, or 0 if the log has no entries.
func (l Log) LastTerm() uint64 {
	return l.entries[len(l.entries)-1].Term
}

// isUpToDate reports whether a candidate's log (ending at lastIndex, lastTerm) is at least as up-to-date as this log (§5.4.1).
func (l Log) isUpToDate(lastIndex, lastTerm uint64) bool {
	if lastTerm != l.LastTerm() {
		return lastTerm > l.LastTerm()
	}

	return lastIndex >= l.LastIndex()
}

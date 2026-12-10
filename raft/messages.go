package raft

import "fmt"

// MsgType is the kind of a Message.
type MsgType uint8

const (
	MsgVote       MsgType = iota + 1 // RequestVote RPC
	MsgVoteResp                      // RequestVote reply
	MsgAppend                        // AppendEntries RPC
	MsgAppendResp                    // AppendEntries reply
)

func (t MsgType) String() string {
	switch t {
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgAppend:
		return "Append"
	case MsgAppendResp:
		return "AppendResp"
	}
	return fmt.Sprintf("MsgType(%d)", uint8(t))
}

// Message is a Raft RPC or RPC reply. The network is treated as asynchronous
// message passing: replies are separate messages, may be lost, duplicated
// or reordered, and carry enough information to be handled on their own.
//
// Only the fields relevant to Type are set.
type Message struct {
	Type MsgType
	From NodeID
	To   NodeID
	Term uint64

	// MsgVote: the candidate's last log entry.
	LastLogIndex uint64
	LastLogTerm  uint64

	// MsgAppend: the entry preceding Entries, the entries, the leader's
	// commit index. MsgAppendResp echoes PrevLogIndex so the leader can
	// recognise stale rejections.
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64

	// MsgVoteResp: vote granted. MsgAppendResp: log matched and entries
	// were appended.
	Success bool

	// MsgAppendResp with Success: the follower's log matches the leader's
	// up to and including MatchIndex.
	MatchIndex uint64

	// MsgAppendResp without Success: hints for fast backtracking (§5.3).
	// ConflictTerm is the term of the follower's entry at PrevLogIndex
	// (0 if the follower's log is too short) and ConflictIndex is the first
	// index the follower holds for that term (or its LastIndex+1).
	ConflictTerm  uint64
	ConflictIndex uint64
}

func (m Message) String() string {
	return fmt.Sprintf("%s %s->%s t%d", m.Type, m.From, m.To, m.Term)
}

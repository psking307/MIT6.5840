package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"
)

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 2D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

// server roles
const (
	Follower  = iota
	Candidate = iota
	Leader    = iota
)

// timing constants. heartbeats must be far more frequent than
// elections; election timeouts are randomized per server per reset
// (see resetElectionTimerLocked) so that split votes are rare.
const (
	heartbeatInterval  = 100 * time.Millisecond
	electionTimeoutMin = 300 * time.Millisecond
	electionTimeoutMax = 550 * time.Millisecond
	// how often the ticker goroutine wakes up to check timers.
	tickInterval = 10 * time.Millisecond
)

// a single log entry. indices are implicit: the entry at slice
// position i in rf.log corresponds to absolute log index
// rf.lastIncludedIndex + i. rf.log[0] is a dummy entry standing in
// for the last entry covered by the snapshot.
type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// persistent state (Figure 2).
	currentTerm int
	votedFor     int // -1 means none
	log          []LogEntry

	// volatile state (all servers).
	commitIndex int
	lastApplied int

	// volatile state (leaders), re-initialized after each election.
	nextIndex  []int
	matchIndex []int

	// role + election bookkeeping.
	state            int
	electionDeadline time.Time
	lastBroadcast    time.Time
	votes            int

	// snapshot state (2D). log entries in [1, lastIncludedIndex] have
	// been folded into snapshot.
	lastIncludedIndex     int
	lastIncludedIndexTerm int
	snapshot              []byte

	// per-peer replication bookkeeping. replicatingGen[peer] is 0
	// when idle, else the generation of the goroutine currently
	// serving that peer. replicatingSince is refreshed on every RPC
	// sent by that goroutine; if it goes stale for too long (e.g.
	// the peer was disconnected and labrpc is sitting on the send
	// for seconds), the next heartbeat "steals" the peer by
	// spawning a fresh goroutine. concurrent goroutines are safe
	// (all nextIndex/matchIndex updates are monotonic under rf.mu)
	// and this keeps reconnected peers from waiting out the stale
	// RPC's multi-second delay before catching up.
	replicatingGen   []int
	replicatingSince []time.Time

	applyCh   chan ApplyMsg
	applyCond *sync.Cond
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

//
// ---------- log indexing helpers (callers must hold rf.mu) ----------
//

// absolute index of the last entry in the log (snapshot dummy counts).
func (rf *Raft) lastLogIndexLocked() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

// term of the last entry in the log.
func (rf *Raft) lastLogTermLocked() int {
	return rf.log[len(rf.log)-1].Term
}

// slice position of absolute index i; valid only for
// i >= rf.lastIncludedIndex.
func (rf *Raft) logPosLocked(i int) int {
	return i - rf.lastIncludedIndex
}

// term of the entry at absolute index i, or -1 if i is out of range.
func (rf *Raft) termAtLocked(i int) int {
	if i < rf.lastIncludedIndex || i > rf.lastLogIndexLocked() {
		return -1
	}
	return rf.log[rf.logPosLocked(i)].Term
}

//
// ---------- persistence (2C) ----------
//

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// callers must hold rf.mu.
func (rf *Raft) persistLocked() {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	e.Encode(rf.lastIncludedIndex)
	e.Encode(rf.lastIncludedIndexTerm)
	raftstate := w.Bytes()
	rf.persister.Save(raftstate, rf.snapshot)
}

// wrapper for use when the caller may not hold the lock. (currently
// unused, kept for API symmetry.)
func (rf *Raft) persist() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.persistLocked()
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var log []LogEntry
	var lastIncludedIndex int
	var lastIncludedIndexTerm int
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil ||
		d.Decode(&lastIncludedIndex) != nil ||
		d.Decode(&lastIncludedIndexTerm) != nil {
		// corrupt state: start fresh rather than crash.
		return
	} else {
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.lastIncludedIndex = lastIncludedIndex
		rf.lastIncludedIndexTerm = lastIncludedIndexTerm
		if len(log) == 0 {
			// never happens with our own persist format, but don't
			// let a degenerate log break the dummy-entry invariant.
			log = []LogEntry{{Term: lastIncludedIndexTerm}}
		}
		rf.log = log
	}
}

//
// ---------- snapshot (2D) ----------
//

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// reject stale or nonsensical requests: we never discard entries
	// that have not been committed, and entries already discarded.
	if index <= rf.lastIncludedIndex || index > rf.commitIndex {
		return
	}

	// term of the new boundary entry (the future dummy).
	snapTerm := rf.termAtLocked(index)

	// keep the entries after index, prefixed by a new dummy.
	newLog := make([]LogEntry, 0, len(rf.log)-rf.logPosLocked(index))
	newLog = append(newLog, LogEntry{Term: snapTerm})
	newLog = append(newLog, rf.log[rf.logPosLocked(index)+1:]...)
	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.lastIncludedIndexTerm = snapTerm
	rf.snapshot = snapshot
	rf.persistLocked()
}

//
// ---------- RequestVote RPC (2A/2B) ----------
//

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	Term         int // candidate's term
	CandidateId  int // candidate requesting vote
	LastLogIndex int // index of candidate's last log entry
	LastLogTerm  int // term of candidate's last log entry
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	Term        int  // currentTerm, for candidate to update itself
	VoteGranted bool // true means candidate received vote
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		reply.VoteGranted = false
		return
	}

	if args.Term > rf.currentTerm {
		// rule for servers: any RPC with a bigger term converts us to
		// follower of that term.
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
		rf.persistLocked()
		reply.Term = rf.currentTerm
	}

	// candidate's log must be at least as up-to-date as ours
	// (last term, then last index).
	upToDate := args.LastLogTerm > rf.lastLogTermLocked() ||
		(args.LastLogTerm == rf.lastLogTermLocked() && args.LastLogIndex >= rf.lastLogIndexLocked())

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		reply.VoteGranted = true
		rf.votedFor = args.CandidateId
		rf.resetElectionTimerLocked()
		rf.persistLocked()
	}
}

// example code to send a RequestVote RPC to a server.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

//
// ---------- AppendEntries RPC (2B) ----------
//

type AppendEntriesArgs struct {
	Term         int        // leader's term
	LeaderId     int        // so follower can redirect clients
	PrevLogIndex int        // index of log entry immediately preceding new ones
	PrevLogTerm  int        // term of PrevLogIndex entry
	Entries      []LogEntry // log entries to store (empty for heartbeat)
	LeaderCommit int        // leader's commitIndex
}

type AppendEntriesReply struct {
	Term    int  // currentTerm, for leader to update itself
	Success bool // true if follower contained entry matching PrevLogIndex and PrevLogTerm

	// fast log backtracking (optimization for 2B):
	ConflictIndex int // first index of the conflicting term, or where to retry
	ConflictTerm  int // term of the conflicting entry, 0 if none
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		reply.Success = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.persistLocked()
		reply.Term = rf.currentTerm
	}

	// a valid leader has spoken: we are a follower in this term.
	rf.state = Follower
	rf.resetElectionTimerLocked()

	// our log has been compacted past PrevLogIndex: the leader must
	// fall back to InstallSnapshot.
	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.Success = false
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		reply.ConflictTerm = 0
		return
	}

	// we don't have PrevLogIndex yet.
	if args.PrevLogIndex > rf.lastLogIndexLocked() {
		reply.Success = false
		reply.ConflictIndex = rf.lastLogIndexLocked() + 1
		reply.ConflictTerm = 0
		return
	}

	// term mismatch at PrevLogIndex: tell the leader which term
	// conflicted and where that run of terms starts in our log.
	if rf.termAtLocked(args.PrevLogIndex) != args.PrevLogTerm {
		reply.Success = false
		reply.ConflictTerm = rf.termAtLocked(args.PrevLogIndex)
		idx := args.PrevLogIndex
		for idx > rf.lastIncludedIndex+1 && rf.termAtLocked(idx-1) == reply.ConflictTerm {
			idx--
		}
		reply.ConflictIndex = idx
		return
	}

	// entries match up to PrevLogIndex: truncate any conflicting
	// suffix and append whatever we are missing. a heartbeat (no
	// entries) must never touch the log: its PrevLogIndex may be
	// stale relative to entries a concurrent replication RPC just
	// appended.
	if len(args.Entries) > 0 {
		insert := rf.logPosLocked(args.PrevLogIndex) + 1
		merged := make([]LogEntry, 0, insert+len(args.Entries))
		merged = append(merged, rf.log[:insert]...)
		merged = append(merged, args.Entries...)

		changed := len(merged) != len(rf.log)
		if !changed {
			for i := insert; i < len(rf.log); i++ {
				if merged[i].Term != rf.log[i].Term {
					changed = true
					break
				}
			}
		}
		if changed {
			rf.log = merged
			rf.persistLocked()
		}
	}

	reply.Success = true

	if args.LeaderCommit > rf.commitIndex {
		ci := args.LeaderCommit
		if last := args.PrevLogIndex + len(args.Entries); ci > last {
			ci = last
		}
		if ci > rf.commitIndex {
			rf.commitIndex = ci
			rf.applyCond.Broadcast()
		}
	}
}

//
// ---------- InstallSnapshot RPC (2D) ----------
//

type InstallSnapshotArgs struct {
	Term              int    // leader's term
	LeaderId          int    // so follower can redirect clients
	LastIncludedIndex int    // the snapshot replaces all entries up through this index
	LastIncludedTerm  int    // term of LastIncludedIndex
	Data              []byte // raw snapshot bytes
}

type InstallSnapshotReply struct {
	Term int // currentTerm, for leader to update itself
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.persistLocked()
		reply.Term = rf.currentTerm
	}

	// a valid leader has spoken.
	rf.state = Follower
	rf.resetElectionTimerLocked()

	// stale snapshot: we already have everything it covers.
	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		return
	}

	// build the new log: a dummy for the snapshot boundary plus any
	// existing entries beyond the boundary.
	var newLog []LogEntry
	if args.LastIncludedIndex < rf.lastLogIndexLocked() {
		newLog = make([]LogEntry, 0, len(rf.log)-rf.logPosLocked(args.LastIncludedIndex))
		newLog = append(newLog, LogEntry{Term: args.LastIncludedTerm})
		newLog = append(newLog, rf.log[rf.logPosLocked(args.LastIncludedIndex)+1:]...)
	} else {
		newLog = []LogEntry{{Term: args.LastIncludedTerm}}
	}
	rf.log = newLog
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedIndexTerm = args.LastIncludedTerm
	rf.snapshot = args.Data

	if rf.commitIndex < args.LastIncludedIndex {
		rf.commitIndex = args.LastIncludedIndex
	}

	// lastApplied is deliberately NOT advanced here: the applier
	// goroutine sees lastIncludedIndex > lastApplied and delivers the
	// snapshot to the service on applyCh first, keeping the apply
	// stream strictly in order.
	rf.persistLocked()
	rf.applyCond.Broadcast()
}

//
// ---------- leader state machine (2A/2B/2D) ----------
//

// step down to follower for the given (higher) term.
// callers must hold rf.mu.
func (rf *Raft) stepDownLocked(term int) {
	rf.currentTerm = term
	rf.votedFor = -1
	rf.state = Follower
	rf.resetElectionTimerLocked()
	rf.persistLocked()
}

// reset the election timer with a fresh random timeout.
// callers must hold rf.mu.
func (rf *Raft) resetElectionTimerLocked() {
	timeout := electionTimeoutMin + time.Duration(rand.Int63n(int64(electionTimeoutMax-electionTimeoutMin)))
	rf.electionDeadline = time.Now().Add(timeout)
}

// become leader and immediately start replicating.
// callers must hold rf.mu.
func (rf *Raft) becomeLeaderLocked() {
	rf.state = Leader
	rf.votes = 0
	last := rf.lastLogIndexLocked()
	for i := range rf.peers {
		rf.nextIndex[i] = last + 1
		rf.matchIndex[i] = 0
	}
	// broadcast immediately: the zero value is always in the past.
	rf.lastBroadcast = time.Time{}
}

// begin an election. callers must hold rf.mu.
func (rf *Raft) startElectionLocked() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.votes = 1
	rf.resetElectionTimerLocked()
	rf.persistLocked()

	args := RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateId:  rf.me,
		LastLogIndex: rf.lastLogIndexLocked(),
		LastLogTerm:  rf.lastLogTermLocked(),
	}

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go func(peer int) {
			reply := RequestVoteReply{}
			ok := rf.sendRequestVote(peer, &args, &reply)
			if !ok {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.state != Candidate || rf.currentTerm != args.Term {
				return // stale reply
			}
			if reply.Term > rf.currentTerm {
				rf.stepDownLocked(reply.Term)
				return
			}
			if reply.VoteGranted {
				rf.votes++
				if rf.votes > len(rf.peers)/2 {
					rf.becomeLeaderLocked()
				}
			}
		}(peer)
	}
}

// how long a replication goroutine may sit inside a single RPC
// before the ticker considers it stuck and starts a replacement.
// comfortably above a normal round trip on a reliable net (so
// TestRPCBytes2B never sees duplicate entry sends) but far below
// labrpc's multi-second delay on disabled connections.
const stuckRPCInterval = 250 * time.Millisecond

// launch replication goroutines for any peer that is not already
// being served. peers whose replication goroutine is busy but
// progressing get a bare heartbeat so that they don't needlessly
// time out and trigger elections; peers whose goroutine looks
// stuck get a replacement goroutine. callers must hold rf.mu.
func (rf *Raft) broadcastLocked() {
	rf.lastBroadcast = time.Now()
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		if rf.replicatingGen[peer] > 0 {
			if time.Since(rf.replicatingSince[peer]) < stuckRPCInterval {
				go rf.sendHeartbeat(peer)
				continue
			}
			// stuck: steal the peer with a fresh goroutine.
		}
		rf.replicatingGen[peer]++
		gen := rf.replicatingGen[peer]
		rf.replicatingSince[peer] = time.Now()
		go func(peer, gen int) {
			rf.replicateToPeer(peer, gen)
			rf.mu.Lock()
			if rf.replicatingGen[peer] == gen {
				rf.replicatingGen[peer] = 0
			}
			rf.mu.Unlock()
		}(peer, gen)
	}
}

// send a single empty AppendEntries to a peer whose replication
// goroutine is otherwise occupied; used purely to keep the peer's
// election timer from expiring. replies carry no nextIndex state.
func (rf *Raft) sendHeartbeat(peer int) {
	rf.mu.Lock()
	if rf.killed() || rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	prev := rf.nextIndex[peer] - 1
	if prev < rf.lastIncludedIndex {
		prev = rf.lastIncludedIndex
	}
	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prev,
		PrevLogTerm:  rf.termAtLocked(prev),
		LeaderCommit: rf.commitIndex,
	}
	term := rf.currentTerm
	rf.mu.Unlock()

	reply := AppendEntriesReply{}
	ok := rf.peers[peer].Call("Raft.AppendEntries", &args, &reply)
	if !ok {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state == Leader && rf.currentTerm == term && reply.Term > rf.currentTerm {
		rf.stepDownLocked(reply.Term)
	}
}

// keep a single follower (or candidate-voter) up to date. runs in its
// own goroutine; loops only while progress is being made, so it never
// busy-spins. exits when superseded by a newer generation (gen > 0).
func (rf *Raft) replicateToPeer(peer int, gen int) {
	for {
		rf.mu.Lock()
		if rf.killed() || rf.state != Leader ||
			(gen > 0 && rf.replicatingGen[peer] != gen) {
			rf.mu.Unlock()
			return
		}
		rf.replicatingSince[peer] = time.Now()

		if rf.nextIndex[peer] <= rf.lastIncludedIndex {
			// follower needs entries we no longer have: send snapshot.
			args := InstallSnapshotArgs{
				Term:              rf.currentTerm,
				LeaderId:          rf.me,
				LastIncludedIndex: rf.lastIncludedIndex,
				LastIncludedTerm:  rf.lastIncludedIndexTerm,
				Data:              append([]byte(nil), rf.snapshot...),
			}
			term := rf.currentTerm
			rf.mu.Unlock()

			reply := InstallSnapshotReply{}
			ok := rf.peers[peer].Call("Raft.InstallSnapshot", &args, &reply)
			if !ok {
				return
			}

			rf.mu.Lock()
			if rf.state == Leader && rf.currentTerm == term {
				if reply.Term > rf.currentTerm {
					rf.stepDownLocked(reply.Term)
				} else if rf.matchIndex[peer] < args.LastIncludedIndex {
					rf.matchIndex[peer] = args.LastIncludedIndex
					rf.nextIndex[peer] = args.LastIncludedIndex + 1
					rf.advanceCommitLocked()
				}
			}
			rf.mu.Unlock()
			// loop: the follower may still be behind our log end.
			continue
		}

		if rf.nextIndex[peer] > rf.lastLogIndexLocked()+1 {
			rf.nextIndex[peer] = rf.lastLogIndexLocked() + 1
		}

		prevIndex := rf.nextIndex[peer] - 1
		prevTerm := rf.termAtLocked(prevIndex)
		from := rf.logPosLocked(prevIndex) + 1
		entries := append([]LogEntry(nil), rf.log[from:]...)
		args := AppendEntriesArgs{
			Term:         rf.currentTerm,
			LeaderId:     rf.me,
			PrevLogIndex: prevIndex,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: rf.commitIndex,
		}
		term := rf.currentTerm
		rf.mu.Unlock()

		reply := AppendEntriesReply{}
		ok := rf.peers[peer].Call("Raft.AppendEntries", &args, &reply)
		if !ok {
			return
		}

		rf.mu.Lock()
		if rf.state != Leader || rf.currentTerm != term {
			rf.mu.Unlock()
			return // stale reply
		}
		if reply.Term > rf.currentTerm {
			rf.stepDownLocked(reply.Term)
			rf.mu.Unlock()
			return
		}

		if reply.Success {
			newMatch := args.PrevLogIndex + len(args.Entries)
			if rf.matchIndex[peer] < newMatch {
				rf.matchIndex[peer] = newMatch
				rf.nextIndex[peer] = newMatch + 1
			}
			rf.advanceCommitLocked()
			more := rf.nextIndex[peer] <= rf.lastLogIndexLocked()
			rf.mu.Unlock()
			if more {
				continue // keep pumping while there is more to send
			}
			return
		}

		// log inconsistency: use the follower's hints to jump
		// nextIndex back in one step instead of one entry at a time.
		next := reply.ConflictIndex
		if reply.ConflictTerm > 0 {
			// do we have entries of that term? if so, retry just past
			// the last of them; otherwise jump to ConflictIndex.
			last := -1
			for i := rf.lastLogIndexLocked(); i > rf.lastIncludedIndex; i-- {
				if rf.termAtLocked(i) == reply.ConflictTerm {
					last = i
					break
				}
			}
			if last > 0 {
				next = last + 1
			}
		}
		if next < 1 {
			next = 1
		}
		if next < rf.nextIndex[peer] {
			rf.nextIndex[peer] = next
		}
		rf.mu.Unlock()
		// loop immediately: retry with the corrected nextIndex.
	}
}

// advance commitIndex to the highest N such that a majority of
// matchIndex[i] >= N and the entry at N is from the current term.
// (the current-term restriction implements Figure 8's safety rule.)
// callers must hold rf.mu.
func (rf *Raft) advanceCommitLocked() {
	for n := rf.commitIndex + 1; n <= rf.lastLogIndexLocked(); n++ {
		if rf.termAtLocked(n) != rf.currentTerm {
			continue
		}
		count := 1
		for i := range rf.peers {
			if i != rf.me && rf.matchIndex[i] >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
		}
	}
	rf.applyCond.Broadcast()
}

//
// ---------- service interface ----------
//

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft's log, since the leader
// may fail or lose an election.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.killed() || rf.state != Leader {
		return -1, rf.currentTerm, false
	}

	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	rf.persistLocked()
	index := rf.lastLogIndexLocked()

	// nudge the ticker into replicating right away.
	rf.lastBroadcast = time.Time{}
	return index, rf.currentTerm, true
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// wake the applier so it can notice and exit.
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// drives elections and heartbeats. timing is only ever a performance
// concern here: correctness rests on terms, votes and log checks.
func (rf *Raft) ticker() {
	for rf.killed() == false {
		rf.mu.Lock()
		if rf.state != Leader && time.Now().After(rf.electionDeadline) {
			rf.startElectionLocked()
		}
		if rf.state == Leader && time.Since(rf.lastBroadcast) >= heartbeatInterval {
			rf.broadcastLocked()
		}
		rf.mu.Unlock()
		time.Sleep(tickInterval)
	}
}

// delivers committed entries (and installed snapshots) to the service
// on applyCh, in log order, one at a time. never holds rf.mu while
// sending, so a slow service can't deadlock Raft.
func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		for rf.commitIndex <= rf.lastApplied && rf.lastIncludedIndex <= rf.lastApplied && !rf.killed() {
			rf.applyCond.Wait()
		}
		if rf.killed() {
			rf.mu.Unlock()
			return
		}

		// a snapshot was installed (or restored) past lastApplied:
		// hand it to the service before any further entries.
		if rf.lastIncludedIndex > rf.lastApplied {
			msg := ApplyMsg{
				SnapshotValid: true,
				Snapshot:      append([]byte(nil), rf.snapshot...),
				SnapshotTerm:  rf.lastIncludedIndexTerm,
				SnapshotIndex: rf.lastIncludedIndex,
			}
			rf.lastApplied = rf.lastIncludedIndex
			rf.mu.Unlock()
			rf.applyCh <- msg
			continue
		}

		end := rf.commitIndex
		if end > rf.lastLogIndexLocked() {
			end = rf.lastLogIndexLocked()
		}
		start := rf.lastApplied + 1
		msgs := make([]ApplyMsg, 0, end-start+1)
		for i := start; i <= end; i++ {
			msgs = append(msgs, ApplyMsg{
				CommandValid: true,
				Command:      rf.log[rf.logPosLocked(i)].Command,
				CommandIndex: i,
			})
		}
		rf.lastApplied = end
		rf.mu.Unlock()
		for _, m := range msgs {
			rf.applyCh <- m
		}
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	// Your initialization code here (2A, 2B, 2C).
	rf.votedFor = -1
	rf.state = Follower
	rf.log = []LogEntry{{Term: 0}} // dummy entry standing in for index 0
	rf.applyCh = applyCh
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	rf.replicatingGen = make([]int, len(peers))
	rf.replicatingSince = make([]time.Time, len(peers))
	rf.resetElectionTimerLocked()

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())
	rf.snapshot = persister.ReadSnapshot()

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.applier()

	return rf
}

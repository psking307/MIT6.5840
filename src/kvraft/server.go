package kvraft

import (
	"bytes"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raft"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

// Op is the state-machine command replicated through the Raft log.
// ClientId+SeqNum together uniquely identify one client call, which
// lets the servers detect duplicates produced by Clerk retries.
type Op struct {
	Op       string // "Get", "Put" or "Append"
	Key      string
	Value    string
	ClientId int64
	SeqNum   int64
}

// notifyResult carries the outcome of applying one log entry back to
// the RPC handler (if any) waiting on that index.
type notifyResult struct {
	op    Op
	value string
}

// SnapshotData is the GOB image of the state machine handed to Raft's
// Snapshot(). besides the database it must contain the duplicate
// detection tables, otherwise dedup would break across snapshots.
// all fields capitalized so that labgob can encode them.
type SnapshotData struct {
	Db      map[string]string
	LastSeq map[int64]int64
	LastVal map[int64]string
}

type KVServer struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    int32 // set by Kill()

	maxraftstate int // snapshot if log grows this big
	persister    *raft.Persister

	// state machine + duplicate-detection tables, guarded by mu.
	// mutated only by the applier goroutine (in log order) and by
	// installSnapshotLocked (which supersedes a whole prefix).
	db              map[string]string         // the key/value database
	lastSeq         map[int64]int64           // client -> seq of its last applied op
	lastVal         map[int64]string          // client -> cached reply for that op
	notifyCh        map[int]chan notifyResult // log index -> waiting handler
	lastApplied     int                       // highest log index folded into db
	lastSnapshotIdx int                       // index of the last snapshot handed to Raft
}

func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	op := Op{Op: "Get", Key: args.Key, ClientId: args.ClientId, SeqNum: args.SeqNum}
	reply.Value, reply.Err = kv.executeOp(op)
}

func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	op := Op{Op: args.Op, Key: args.Key, Value: args.Value,
		ClientId: args.ClientId, SeqNum: args.SeqNum}
	_, reply.Err = kv.executeOp(op)
}

// executeOp submits op to Raft and blocks until the op has been
// applied by this server (returning its result), or until the server
// loses leadership for the term in which the op was submitted
// (returning ErrWrongLeader so the Clerk retries elsewhere).
func (kv *KVServer) executeOp(op Op) (string, Err) {
	// fast path: this op may already have been applied, e.g. a retry
	// that reaches the same server after its earlier reply was lost.
	// the dedup tables hold the reply of the client's last applied op.
	kv.mu.Lock()
	if seq, done := kv.lastSeq[op.ClientId]; done && seq >= op.SeqNum {
		v := kv.lastVal[op.ClientId]
		kv.mu.Unlock()
		return v, OK
	}
	kv.mu.Unlock()

	index, term, isLeader := kv.rf.Start(op)
	if !isLeader {
		return "", ErrWrongLeader
	}

	// register a notification channel for the returned index. a stale
	// handler from an earlier term may still be parked on this index;
	// close its channel so it wakes up and re-checks its own state.
	ch := make(chan notifyResult, 1)
	kv.mu.Lock()
	if old, ok := kv.notifyCh[index]; ok {
		close(old)
	}
	kv.notifyCh[index] = ch
	kv.mu.Unlock()

	for {
		select {
		case res, ok := <-ch:
			if ok && res.op.ClientId == op.ClientId && res.op.SeqNum == op.SeqNum {
				// our entry was applied; result is authoritative.
				return res.value, OK
			}
			// a different op landed at this index: we lost
			// leadership before the entry committed. the periodic
			// check below will notice the term change and bail.
		case <-time.After(100 * time.Millisecond):
			if kv.killed() {
				return "", ErrWrongLeader
			}
			// if we are no longer leader (or moved to a new term),
			// our entry can never commit as-is: tell the Clerk to
			// retry. an entry at our index can only be overwritten
			// by a leader of a strictly higher term, so comparing
			// terms is enough.
			if t, leader := kv.rf.GetState(); !leader || t != term {
				kv.mu.Lock()
				if kv.notifyCh[index] == ch {
					delete(kv.notifyCh, index)
				}
				kv.mu.Unlock()
				return "", ErrWrongLeader
			}
			// the entry may have been applied in the window between
			// Start() and channel registration; poll the dedup table.
			kv.mu.Lock()
			if seq, done := kv.lastSeq[op.ClientId]; done && seq >= op.SeqNum {
				v := kv.lastVal[op.ClientId]
				kv.mu.Unlock()
				return v, OK
			}
			kv.mu.Unlock()
		}
	}
}

// applyOpLocked executes op against the state machine, or (for a
// duplicate) returns the cached reply of its first execution. assumes
// kv.mu is held. at-most-once semantics: the client's next op carries
// a higher SeqNum, so "seq <= lastSeq" means "already executed".
func (kv *KVServer) applyOpLocked(op Op) string {
	if seq, done := kv.lastSeq[op.ClientId]; done && seq >= op.SeqNum {
		// duplicate of an already-executed op: do NOT re-execute
		// (an Append would otherwise corrupt the value).
		return kv.lastVal[op.ClientId]
	}
	var value string
	switch op.Op {
	case "Get":
		value = kv.db[op.Key] // "" if the key does not exist
	case "Put":
		kv.db[op.Key] = op.Value
	case "Append":
		kv.db[op.Key] += op.Value // append to missing key acts like Put
	}
	kv.lastSeq[op.ClientId] = op.SeqNum
	kv.lastVal[op.ClientId] = value
	return value
}

// applier is the single goroutine that consumes Raft's applyCh and
// owns the state machine: every state mutation happens here, in log
// order, under kv.mu. RPC handlers only read state and wait for
// notifications, which keeps kvserver<->raft free of deadlocks
// (Raft's applier never holds rf.mu while sending on applyCh).
func (kv *KVServer) applier() {
	for !kv.killed() {
		msg := <-kv.applyCh
		if msg.CommandValid {
			op, ok := msg.Command.(Op)
			if !ok {
				continue
			}
			kv.mu.Lock()
			value := kv.applyOpLocked(op)
			kv.lastApplied = msg.CommandIndex
			// wake the handler waiting on this index, if any. the
			// channel is buffered and written at most once, so this
			// never blocks while we hold the lock.
			if ch, ok := kv.notifyCh[msg.CommandIndex]; ok {
				delete(kv.notifyCh, msg.CommandIndex)
				ch <- notifyResult{op: op, value: value}
			}
			kv.maybeSnapshotLocked()
			kv.mu.Unlock()
		} else if msg.SnapshotValid {
			// a snapshot arrived (InstallSnapshot RPC, or restored
			// state on restart); it supersedes everything applied so far.
			kv.mu.Lock()
			kv.installSnapshotLocked(msg.Snapshot)
			if msg.SnapshotIndex > kv.lastApplied {
				kv.lastApplied = msg.SnapshotIndex
			}
			kv.lastSnapshotIdx = msg.SnapshotIndex
			kv.mu.Unlock()
		}
	}
}

// snapshotInterval is how many newly applied entries must accumulate
// (on top of the last snapshot) before we are willing to snapshot
// again. without it, a small uncommitted log tail keeps the persisted
// Raft state permanently just above maxraftstate and forces a full
// database re-encode + persist on every single applied command; under
// heavy load (many clients doing Appends to a large database) that
// thrashes the CPU, lets the applied-backlog outgrow 8*maxraftstate
// and intermittently fails the log-trim checks. a handful of entries
// of slack stays far below the test's 8*maxraftstate bound.
const snapshotInterval = 10

// maybeSnapshotLocked hands Raft a snapshot of the current state
// machine when the persisted Raft state has grown past maxraftstate,
// allowing Raft to discard the log prefix up to lastApplied.
// assumes kv.mu is held.
func (kv *KVServer) maybeSnapshotLocked() {
	if kv.maxraftstate == -1 {
		return
	}
	if kv.persister.RaftStateSize() <= kv.maxraftstate {
		return
	}
	if kv.lastApplied < kv.lastSnapshotIdx+snapshotInterval {
		return
	}
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	snap := SnapshotData{Db: kv.db, LastSeq: kv.lastSeq, LastVal: kv.lastVal}
	if e.Encode(snap) != nil {
		return
	}
	// rf.Snapshot() ignores indices that are not committed yet or
	// already discarded, so passing lastApplied is always safe.
	kv.rf.Snapshot(kv.lastApplied, w.Bytes())
	kv.lastSnapshotIdx = kv.lastApplied
}

// installSnapshotLocked replaces the state machine with the contents
// of a Raft snapshot (delivered by InstallSnapshot RPC, or read from
// the persister when the server restarts). assumes kv.mu is held.
func (kv *KVServer) installSnapshotLocked(data []byte) {
	if len(data) == 0 {
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var snap SnapshotData
	if d.Decode(&snap) != nil {
		return
	}
	kv.db = snap.Db
	kv.lastSeq = snap.LastSeq
	kv.lastVal = snap.LastVal
}

// the tester calls Kill() when a KVServer instance won't
// be needed again.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
	// Your code here, if desired.
}

func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
// me is the index of the current server in servers[].
// the k/v server should store snapshots with the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot()
// to atomically save the Raft state along with the snapshot.
// the k/v server should snapshot when Raft's saved state exceeds
// maxraftstate bytes, in order to allow Raft to garbage-collect its
// log. if maxraftstate is -1, you don't need to snapshot.
// StartKVServer() must return quickly, so it should start goroutines
// for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int) *KVServer {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(Op{})

	kv := new(KVServer)
	kv.me = me
	kv.maxraftstate = maxraftstate
	kv.persister = persister

	kv.db = make(map[string]string)
	kv.lastSeq = make(map[int64]int64)
	kv.lastVal = make(map[int64]string)
	kv.notifyCh = make(map[int]chan notifyResult)

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)

	// restore the state machine from the latest snapshot before the
	// applier starts: entries covered by the snapshot are not
	// re-delivered as commands, only the log suffix after it is.
	kv.mu.Lock()
	kv.installSnapshotLocked(persister.ReadSnapshot())
	kv.mu.Unlock()

	go kv.applier()

	return kv
}

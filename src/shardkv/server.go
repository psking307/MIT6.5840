package shardkv

import (
	"bytes"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raft"
	"6.5840/shardctrler"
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

// Op kinds replicated through the Raft log.
const (
	OpGet     = "Get"
	OpPut     = "Put"
	OpAppend  = "Append"
	OpConfig  = "Config"  // adopt a new configuration
	OpInstall = "Install" // install a pulled shard
	OpDelete  = "Delete"  // delete a shard we have handed off
)

// Op is the state-machine command replicated through the Raft log. client
// operations carry Key/Value/ClientId/SeqNum; configuration and migration
// operations carry the remaining fields.
type Op struct {
	Kind     string
	Key      string
	Value    string
	ClientId int64
	SeqNum   int64
	Config   shardctrler.Config
	ShardNum int
	Data     map[string]string
	SeqTable map[int64]int64
	ValTable map[int64]string
}

// notifyResult carries the outcome of applying one log entry back to the RPC
// handler (or internal submitter) waiting on that index.
type notifyResult struct {
	op    Op
	value string
	err   Err
}

// SnapshotData is the GOB image of the state machine handed to Raft's
// Snapshot(). it must contain everything needed to resume reconfiguration
// after a restart: the current and previous configurations, the data, the
// per-shard availability flags, and the duplicate-detection tables.
type SnapshotData struct {
	Config     shardctrler.Config
	LastConfig shardctrler.Config
	Db         map[string]string
	LastSeq    map[int64]int64
	LastVal    map[int64]string
	HoldData   [shardctrler.NShards]bool
	Pending    [shardctrler.NShards]bool
}

type ShardKV struct {
	mu           sync.Mutex
	me           int
	rf           *raft.Raft
	applyCh      chan raft.ApplyMsg
	make_end     func(string) *labrpc.ClientEnd
	gid          int
	ctrlers      []*labrpc.ClientEnd
	maxraftstate int // snapshot if log grows this big
	persister    *raft.Persister
	dead         int32 // set by Kill()

	mck *shardctrler.Clerk

	// state machine (guarded by mu, owned by the applier goroutine).
	//
	// for each shard we track two independent facts:
	//   holdData[s]: we currently hold (possibly stale) data for shard s.
	//       this lets us serve a pull from the group that we handed the shard
	//       off to, even if we have since re-acquired the shard in a later
	//       configuration and are concurrently pulling the latest data back.
	//   pending[s]:  we own shard s in the current config but have not yet
	//       pulled the latest data, so we must not serve client requests.
	config     shardctrler.Config
	lastConfig shardctrler.Config
	db         map[string]string // key/value data for shards we hold
	lastSeq    map[int64]int64   // client -> seq of its last applied op
	lastVal    map[int64]string  // client -> cached reply of that op
	holdData   [shardctrler.NShards]bool
	pending    [shardctrler.NShards]bool

	notifyCh        map[int]chan notifyResult // log index -> waiting handler
	lastApplied     int                       // highest index folded into the state
	lastSnapshotIdx int                       // index of the last snapshot given to Raft
	migIdx          int                       // round-robin cursor for the migration worker
}

// ---------- state helpers (caller holds kv.mu) ----------

func (kv *ShardKV) ownedLocked(shard int) bool {
	return kv.config.Shards[shard] == kv.gid
}

// servableLocked reports whether we may serve a client request for a shard:
// we own it, we hold its data, and we have already pulled the latest data.
func (kv *ShardKV) servableLocked(shard int) bool {
	return kv.ownedLocked(shard) && kv.holdData[shard] && !kv.pending[shard]
}

func (kv *ShardKV) deleteShardDataLocked(shard int) {
	for k := range kv.db {
		if key2shard(k) == shard {
			delete(kv.db, k)
		}
	}
}

func (kv *ShardKV) applyClientOpLocked(op Op) (string, Err) {
	// duplicate of an already-executed op: return its cached result.
	if seq, done := kv.lastSeq[op.ClientId]; done && seq >= op.SeqNum {
		return kv.lastVal[op.ClientId], OK
	}
	shard := key2shard(op.Key)
	// re-check ownership at apply time: a configuration change may have
	// committed between the RPC handler's check and this entry.
	if !kv.servableLocked(shard) {
		return "", ErrWrongGroup
	}
	var value string
	switch op.Kind {
	case OpGet:
		value = kv.db[op.Key]
	case OpPut:
		kv.db[op.Key] = op.Value
	case OpAppend:
		kv.db[op.Key] += op.Value
	}
	kv.lastSeq[op.ClientId] = op.SeqNum
	kv.lastVal[op.ClientId] = value
	return value, OK
}

func (kv *ShardKV) applyConfigLocked(op Op) {
	if op.Config.Num != kv.config.Num+1 {
		return // stale or out-of-order; ignore
	}
	kv.lastConfig = kv.config
	kv.config = op.Config
	for s := 0; s < shardctrler.NShards; s++ {
		now := kv.ownedLocked(s)
		before := kv.lastConfig.Shards[s] == kv.gid
		switch {
		case now && before:
			// still ours; we already hold the latest data.
			kv.pending[s] = false
			kv.holdData[s] = true
		case now && !before:
			// newly ours: must pull the latest data. keep holdData as-is so
			// that, if we are re-acquiring a shard we recently handed off and
			// still hold, we keep serving the old copy to its taker.
			kv.pending[s] = true
		case !now && before:
			// no longer ours: hold the data for the new owner to pull.
			kv.pending[s] = false
			kv.holdData[s] = true
		case !now && !before:
			kv.pending[s] = false
			// holdData unchanged: a shard we handed off earlier keeps being
			// held until its taker acks, even across further config changes.
		}
	}
	DPrintf("[%d-%d] cfg=%d shards=%v holdData=%v pending=%v\n", kv.gid, kv.me, op.Config.Num, op.Config.Shards, kv.holdData, kv.pending)
}

func (kv *ShardKV) applyInstallLocked(op Op) {
	// only install if we still own the shard (guard against a stale install).
	if !kv.ownedLocked(op.ShardNum) {
		return
	}
	kv.deleteShardDataLocked(op.ShardNum)
	for k, v := range op.Data {
		kv.db[k] = v
	}
	// merge the source's duplicate-detection tables (higher seq wins).
	for c, s := range op.SeqTable {
		if cur, ok := kv.lastSeq[c]; !ok || s > cur {
			kv.lastSeq[c] = s
			kv.lastVal[c] = op.ValTable[c]
		}
	}
	kv.holdData[op.ShardNum] = true
	kv.pending[op.ShardNum] = false
}

func (kv *ShardKV) applyDeleteLocked(op Op) {
	// an ack from the group we handed this shard off to. delete our copy, but
	// only if it is not the authoritative copy we are currently serving.
	if kv.ownedLocked(op.ShardNum) && !kv.pending[op.ShardNum] {
		DPrintf("[%d-%d] Delete shard %d SKIPPED (serving latest)\n", kv.gid, kv.me, op.ShardNum)
		return // we are serving the latest data; this ack is stale
	}
	if !kv.holdData[op.ShardNum] {
		return // nothing to delete
	}
	kv.deleteShardDataLocked(op.ShardNum)
	kv.holdData[op.ShardNum] = false
	DPrintf("[%d-%d] Delete shard %d done, dbsize=%d\n", kv.gid, kv.me, op.ShardNum, len(kv.db))
	// pending is left unchanged: if we re-acquired the shard we still need to
	// pull its latest data.
}

// ---------- RPC handlers ----------

func (kv *ShardKV) Get(args *GetArgs, reply *GetReply) {
	op := Op{Kind: OpGet, Key: args.Key, ClientId: args.ClientId, SeqNum: args.SeqNum}
	value, err := kv.executeOp(op)
	reply.Value = value
	reply.Err = err
}

func (kv *ShardKV) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	op := Op{Kind: args.Op, Key: args.Key, Value: args.Value, ClientId: args.ClientId, SeqNum: args.SeqNum}
	_, err := kv.executeOp(op)
	reply.Err = err
}

// ShardTransfer serves a pull request from the new owner of a shard. it only
// responds once this server has adopted the configuration in which it gave up
// the shard (ConfigNum), and only while it holds the data.
func (kv *ShardKV) ShardTransfer(args *ShardTransferArgs, reply *ShardTransferReply) {
	reply.Err = ErrWrongLeader
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if kv.config.Num < args.ConfigNum {
		reply.Err = ErrWrongGroup // not ready; requester will retry
		return
	}
	if !kv.holdData[args.Shard] {
		reply.Err = ErrWrongGroup // we do not hold this shard
		return
	}
	if _, leader := kv.rf.GetState(); !leader {
		reply.Err = ErrWrongLeader
		return
	}
	data := map[string]string{}
	for k, v := range kv.db {
		if key2shard(k) == args.Shard {
			data[k] = v
		}
	}
	seqTable := make(map[int64]int64, len(kv.lastSeq))
	for c, s := range kv.lastSeq {
		seqTable[c] = s
	}
	valTable := make(map[int64]string, len(kv.lastVal))
	for c, s := range kv.lastVal {
		valTable[c] = s
	}
	reply.Err = OK
	reply.ConfigNum = kv.config.Num
	reply.Data = data
	reply.SeqTable = seqTable
	reply.ValTable = valTable
	// note: we do NOT delete here; deletion happens on ShardAck.
}

// ShardAck is the acknowledgement that the new owner has durably installed the
// shard. upon receiving it, the (leader) server deletes its copy via Raft.
func (kv *ShardKV) ShardAck(args *ShardAckArgs, reply *ShardAckReply) {
	reply.Err = ErrWrongLeader
	if _, leader := kv.rf.GetState(); !leader {
		return
	}
	// fire-and-forget; applyDeleteLocked is idempotent and guarded.
	kv.rf.Start(Op{Kind: OpDelete, ShardNum: args.Shard})
	reply.Err = OK
}

// executeOp submits a client op to Raft and blocks until it is applied by this
// server (returning its result), until it is judged unservable at apply time
// (ErrWrongGroup), or until leadership is lost (ErrWrongLeader).
func (kv *ShardKV) executeOp(op Op) (string, Err) {
	kv.mu.Lock()
	if seq, done := kv.lastSeq[op.ClientId]; done && seq >= op.SeqNum {
		v := kv.lastVal[op.ClientId]
		kv.mu.Unlock()
		return v, OK
	}
	shard := key2shard(op.Key)
	if !kv.servableLocked(shard) {
		kv.mu.Unlock()
		return "", ErrWrongGroup
	}
	kv.mu.Unlock()

	index, term, isLeader := kv.rf.Start(op)
	if !isLeader {
		return "", ErrWrongLeader
	}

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
				if res.err == ErrWrongGroup {
					return "", ErrWrongGroup
				}
				return res.value, OK
			}
		case <-time.After(100 * time.Millisecond):
			if kv.killed() {
				return "", ErrWrongLeader
			}
			if t, leader := kv.rf.GetState(); !leader || t != term {
				kv.mu.Lock()
				if kv.notifyCh[index] == ch {
					delete(kv.notifyCh, index)
				}
				kv.mu.Unlock()
				return "", ErrWrongLeader
			}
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

// submitAndWait submits an internal (non-client) op and waits until it is
// applied. used by the migration worker so that it only acks a shard once the
// install has committed.
func (kv *ShardKV) submitAndWait(op Op) bool {
	index, term, isLeader := kv.rf.Start(op)
	if !isLeader {
		return false
	}
	ch := make(chan notifyResult, 1)
	kv.mu.Lock()
	if old, ok := kv.notifyCh[index]; ok {
		close(old)
	}
	kv.notifyCh[index] = ch
	kv.mu.Unlock()

	for {
		select {
		case _, ok := <-ch:
			if ok {
				return true
			}
		case <-time.After(100 * time.Millisecond):
			if kv.killed() {
				return false
			}
			if t, leader := kv.rf.GetState(); !leader || t != term {
				kv.mu.Lock()
				if kv.notifyCh[index] == ch {
					delete(kv.notifyCh, index)
				}
				kv.mu.Unlock()
				return false
			}
		}
	}
}

// ---------- background goroutines ----------

// configWatcher polls the shardctrler and proposes the next configuration as a
// Raft command. it only advances one config at a time, and only once every
// shard we currently own has been migrated in (no pending shards).
func (kv *ShardKV) configWatcher() {
	for !kv.killed() {
		time.Sleep(50 * time.Millisecond)
		if _, leader := kv.rf.GetState(); !leader {
			continue
		}
		kv.mu.Lock()
		curNum := kv.config.Num
		ready := true
		for s := 0; s < shardctrler.NShards; s++ {
			if kv.pending[s] {
				ready = false
				break
			}
		}
		kv.mu.Unlock()
		if !ready {
			continue
		}
		cfg := kv.mck.Query(curNum + 1)
		if cfg.Num != curNum+1 {
			continue
		}
		kv.mu.Lock()
		if kv.config.Num == curNum {
			kv.mu.Unlock()
			kv.rf.Start(Op{Kind: OpConfig, Config: cfg})
		} else {
			kv.mu.Unlock()
		}
	}
}

// migrationWorker pulls shards we own but have not yet pulled (pending) from
// the group that owned them under the previous configuration, installs them
// via Raft, and acks the previous owner so it can delete its copy.
func (kv *ShardKV) migrationWorker() {
	for !kv.killed() {
		time.Sleep(50 * time.Millisecond)
		if _, leader := kv.rf.GetState(); !leader {
			continue
		}
		kv.mu.Lock()
		needShard := -1
		for i := 0; i < shardctrler.NShards; i++ {
			s := (kv.migIdx + i) % shardctrler.NShards
			if kv.pending[s] {
				needShard = s
				kv.migIdx = (s + 1) % shardctrler.NShards
				break
			}
		}
		if needShard == -1 {
			kv.mu.Unlock()
			continue
		}
		sourceGid := kv.lastConfig.Shards[needShard]
		sourceServers, sourceOK := kv.lastConfig.Groups[sourceGid]
		cfgNum := kv.config.Num
		kv.mu.Unlock()

		var data map[string]string
		var seqT map[int64]int64
		var valT map[int64]string

		if sourceGid == 0 || !sourceOK {
			// no previous owner: this is the first assignment of the shard.
			data = map[string]string{}
			seqT = map[int64]int64{}
			valT = map[int64]string{}
		} else {
			args := ShardTransferArgs{ConfigNum: cfgNum, Shard: needShard}
			pulled := false
			for _, name := range sourceServers {
				srv := kv.make_end(name)
				var reply ShardTransferReply
				if srv.Call("ShardKV.ShardTransfer", &args, &reply) && reply.Err == OK {
					data = reply.Data
					seqT = reply.SeqTable
					valT = reply.ValTable
					pulled = true
					break
				}
			}
			if !pulled {
				continue // source not ready yet; retry later
			}
		}

		op := Op{Kind: OpInstall, ShardNum: needShard, Data: data, SeqTable: seqT, ValTable: valT}
		if !kv.submitAndWait(op) {
			continue
		}

		// ack the source so it can delete its copy.
		if sourceGid != 0 && sourceOK {
			ack := ShardAckArgs{ConfigNum: cfgNum, Shard: needShard}
			for _, name := range sourceServers {
				srv := kv.make_end(name)
				var reply ShardAckReply
				if srv.Call("ShardKV.ShardAck", &ack, &reply) && reply.Err == OK {
					break
				}
			}
		}
	}
}

// ---------- applier ----------

func (kv *ShardKV) applier() {
	for !kv.killed() {
		msg := <-kv.applyCh
		if msg.CommandValid {
			op, ok := msg.Command.(Op)
			if !ok {
				continue
			}
			kv.mu.Lock()
			var value string
			var err Err = OK
			switch op.Kind {
			case OpGet, OpPut, OpAppend:
				value, err = kv.applyClientOpLocked(op)
			case OpConfig:
				kv.applyConfigLocked(op)
			case OpInstall:
				kv.applyInstallLocked(op)
			case OpDelete:
				kv.applyDeleteLocked(op)
			}
			kv.lastApplied = msg.CommandIndex
			if ch, ok := kv.notifyCh[msg.CommandIndex]; ok {
				delete(kv.notifyCh, msg.CommandIndex)
				ch <- notifyResult{op: op, value: value, err: err}
			}
			kv.maybeSnapshotLocked()
			kv.mu.Unlock()
		} else if msg.SnapshotValid {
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

// ---------- snapshotting ----------

func (kv *ShardKV) maybeSnapshotLocked() {
	if kv.maxraftstate == -1 {
		return
	}
	if kv.persister.RaftStateSize() <= kv.maxraftstate {
		return
	}
	if kv.lastApplied <= kv.lastSnapshotIdx {
		return
	}
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	snap := SnapshotData{
		Config:     kv.config,
		LastConfig: kv.lastConfig,
		Db:         kv.db,
		LastSeq:    kv.lastSeq,
		LastVal:    kv.lastVal,
		HoldData:   kv.holdData,
		Pending:    kv.pending,
	}
	if e.Encode(snap) != nil {
		return
	}
	kv.rf.Snapshot(kv.lastApplied, w.Bytes())
	kv.lastSnapshotIdx = kv.lastApplied
	DPrintf("[%d-%d] snapshot idx=%d dbsize=%d lastVal=%d bytes=%d\n", kv.gid, kv.me, kv.lastApplied, len(kv.db), len(kv.lastVal), w.Len())
}

func (kv *ShardKV) installSnapshotLocked(data []byte) {
	if len(data) == 0 {
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var snap SnapshotData
	if d.Decode(&snap) != nil {
		return
	}
	kv.config = snap.Config
	kv.lastConfig = snap.LastConfig
	kv.db = snap.Db
	kv.lastSeq = snap.LastSeq
	kv.lastVal = snap.LastVal
	kv.holdData = snap.HoldData
	kv.pending = snap.Pending
}

// ---------- lifecycle ----------

func (kv *ShardKV) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
}

func (kv *ShardKV) killed() bool {
	return atomic.LoadInt32(&kv.dead) == 1
}

// StartServer must return quickly, so it starts goroutines for any long-running
// work.
func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int, gid int, ctrlers []*labrpc.ClientEnd, make_end func(string) *labrpc.ClientEnd) *ShardKV {
	labgob.Register(Op{})

	kv := new(ShardKV)
	kv.me = me
	kv.maxraftstate = maxraftstate
	kv.persister = persister
	kv.make_end = make_end
	kv.gid = gid
	kv.ctrlers = ctrlers

	kv.mck = shardctrler.MakeClerk(kv.ctrlers)

	kv.db = make(map[string]string)
	kv.lastSeq = make(map[int64]int64)
	kv.lastVal = make(map[int64]string)
	kv.notifyCh = make(map[int]chan notifyResult)

	kv.applyCh = make(chan raft.ApplyMsg)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)

	// restore the state machine from the latest snapshot before the applier
	// starts.
	kv.mu.Lock()
	kv.installSnapshotLocked(persister.ReadSnapshot())
	kv.mu.Unlock()

	go kv.applier()
	go kv.configWatcher()
	go kv.migrationWorker()

	return kv
}

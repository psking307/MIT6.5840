package shardctrler

import "6.5840/raft"
import "6.5840/labrpc"
import "sync"
import "6.5840/labgob"
import "sort"
import "sync/atomic"
import "time"

type ShardCtrler struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    int32 // set by Kill()

	// state machine (owned by the applier goroutine, guarded by mu)
	configs []Config // indexed by config num

	// duplicate detection (a clerk retry must not produce a second config)
	lastSeq    map[int64]int64  // client -> seq of its last applied op
	lastConfig map[int64]Config // client -> cached Query result

	// log-index -> waiting RPC handler
	notifyCh map[int]chan notifyResult
}

// Op is the state-machine command replicated through the Raft log.
type Op struct {
	Kind     string // "Join", "Leave", "Move", "Query"
	Servers  map[int][]string
	GIDs     []int
	Shard    int
	GID      int
	Num      int
	ClientId int64
	SeqNum   int64
}

// notifyResult carries the outcome of applying one log entry back to the
// RPC handler waiting on that index.
type notifyResult struct {
	op     Op
	config Config
}

// ---------- rebalancing ----------

// rebalance computes a new shard assignment given the new set of groups.
// it preserves existing shard->group mappings as much as possible (the
// "minimal transfers" property): shards whose owner is still a valid
// group keep their owner unless balancing requires a move, and orphaned
// shards (owner removed, or never assigned) are placed on the least
// loaded group. the greedy loop below only ever moves a shard off an
// over-loaded group onto an under-loaded one, and stops as soon as the
// load spread is at most one.
func rebalance(shards [NShards]int, groups map[int][]string) [NShards]int {
	out := shards

	gids := make([]int, 0, len(groups))
	for g := range groups {
		gids = append(gids, g)
	}
	sort.Ints(gids)

	if len(gids) == 0 {
		for i := range out {
			out[i] = 0
		}
		return out
	}

	counts := func() map[int]int {
		c := make(map[int]int)
		for _, g := range out {
			c[g]++
		}
		return c
	}
	leastLoaded := func() int {
		c := counts()
		best := gids[0]
		for _, g := range gids {
			if c[g] < c[best] {
				best = g
			}
		}
		return best
	}

	// place orphaned shards (owner is not a valid group any more, or the
	// invalid group 0) onto the least loaded group.
	for i := 0; i < NShards; i++ {
		if _, ok := groups[out[i]]; !ok {
			out[i] = leastLoaded()
		}
	}

	// greedy balancing: repeatedly move one shard from a max-loaded group
	// to a min-loaded group while the spread exceeds one.
	for {
		c := counts()
		minG, maxG := gids[0], gids[0]
		minC, maxC := 1<<30, -1
		for _, g := range gids {
			if c[g] < minC {
				minC, minG = c[g], g
			}
			if c[g] > maxC {
				maxC, maxG = c[g], g
			}
		}
		if maxC-minC <= 1 {
			break
		}
		for i := 0; i < NShards; i++ {
			if out[i] == maxG {
				out[i] = minG
				break
			}
		}
	}
	return out
}

// ---------- apply logic (assumes sc.mu held) ----------

func (sc *ShardCtrler) applyOpLocked(op Op) Config {
	// duplicate of an already-applied op: do not produce another config.
	if seq, done := sc.lastSeq[op.ClientId]; done && seq >= op.SeqNum {
		return sc.lastConfig[op.ClientId]
	}
	sc.lastSeq[op.ClientId] = op.SeqNum

	cur := sc.configs[len(sc.configs)-1]
	var result Config

	switch op.Kind {
	case "Query":
		if op.Num < 0 || op.Num >= len(sc.configs) {
			result = sc.configs[len(sc.configs)-1]
		} else {
			result = sc.configs[op.Num]
		}
	case "Join", "Leave", "Move":
		next := Config{}
		next.Num = cur.Num + 1
		next.Groups = make(map[int][]string)
		for g, s := range cur.Groups {
			next.Groups[g] = s
		}
		if op.Kind == "Join" {
			for g, s := range op.Servers {
				next.Groups[g] = s
			}
			next.Shards = rebalance(cur.Shards, next.Groups)
		} else if op.Kind == "Leave" {
			leave := make(map[int]bool)
			for _, g := range op.GIDs {
				leave[g] = true
				delete(next.Groups, g)
			}
			next.Shards = rebalance(cur.Shards, next.Groups)
		} else { // Move
			next.Shards = cur.Shards
			next.Shards[op.Shard] = op.GID
		}
		sc.configs = append(sc.configs, next)
		result = next
	}
	sc.lastConfig[op.ClientId] = result
	return result
}

// ---------- RPC handlers ----------

func (sc *ShardCtrler) Join(args *JoinArgs, reply *JoinReply) {
	op := Op{Kind: "Join", Servers: args.Servers, ClientId: args.ClientId, SeqNum: args.SeqNum}
	_, err := sc.executeOp(op)
	reply.Err = err
	reply.WrongLeader = err != OK
}

func (sc *ShardCtrler) Leave(args *LeaveArgs, reply *LeaveReply) {
	op := Op{Kind: "Leave", GIDs: args.GIDs, ClientId: args.ClientId, SeqNum: args.SeqNum}
	_, err := sc.executeOp(op)
	reply.Err = err
	reply.WrongLeader = err != OK
}

func (sc *ShardCtrler) Move(args *MoveArgs, reply *MoveReply) {
	op := Op{Kind: "Move", Shard: args.Shard, GID: args.GID, ClientId: args.ClientId, SeqNum: args.SeqNum}
	_, err := sc.executeOp(op)
	reply.Err = err
	reply.WrongLeader = err != OK
}

func (sc *ShardCtrler) Query(args *QueryArgs, reply *QueryReply) {
	op := Op{Kind: "Query", Num: args.Num, ClientId: args.ClientId, SeqNum: args.SeqNum}
	cfg, err := sc.executeOp(op)
	reply.Err = err
	reply.WrongLeader = err != OK
	if err == OK {
		reply.Config = cfg
	}
}

// executeOp submits op to Raft and blocks until this server applies it
// (returning the resulting config), or until leadership is lost.
func (sc *ShardCtrler) executeOp(op Op) (Config, Err) {
	// fast path: an already-applied op (a retry) returns its cached result.
	sc.mu.Lock()
	if seq, done := sc.lastSeq[op.ClientId]; done && seq >= op.SeqNum {
		cfg := sc.lastConfig[op.ClientId]
		sc.mu.Unlock()
		return cfg, OK
	}
	sc.mu.Unlock()

	index, term, isLeader := sc.rf.Start(op)
	if !isLeader {
		return Config{}, Err("WrongLeader")
	}

	ch := make(chan notifyResult, 1)
	sc.mu.Lock()
	if old, ok := sc.notifyCh[index]; ok {
		close(old)
	}
	sc.notifyCh[index] = ch
	sc.mu.Unlock()

	for {
		select {
		case res, ok := <-ch:
			if ok && res.op.ClientId == op.ClientId && res.op.SeqNum == op.SeqNum {
				return res.config, OK
			}
		case <-time.After(100 * time.Millisecond):
			if sc.killed() {
				return Config{}, Err("WrongLeader")
			}
			if t, leader := sc.rf.GetState(); !leader || t != term {
				sc.mu.Lock()
				if sc.notifyCh[index] == ch {
					delete(sc.notifyCh, index)
				}
				sc.mu.Unlock()
				return Config{}, Err("WrongLeader")
			}
			// the entry may have committed between Start() and channel
			// registration; poll the dedup table.
			sc.mu.Lock()
			if seq, done := sc.lastSeq[op.ClientId]; done && seq >= op.SeqNum {
				cfg := sc.lastConfig[op.ClientId]
				sc.mu.Unlock()
				return cfg, OK
			}
			sc.mu.Unlock()
		}
	}
}

// applier owns the state machine: it consumes Raft's applyCh and applies
// every command in log order, then wakes the handler (if any) parked on
// the corresponding index.
func (sc *ShardCtrler) applier() {
	for !sc.killed() {
		msg := <-sc.applyCh
		if !msg.CommandValid {
			continue
		}
		op, ok := msg.Command.(Op)
		if !ok {
			continue
		}
		sc.mu.Lock()
		cfg := sc.applyOpLocked(op)
		if ch, ok := sc.notifyCh[msg.CommandIndex]; ok {
			delete(sc.notifyCh, msg.CommandIndex)
			ch <- notifyResult{op: op, config: cfg}
		}
		sc.mu.Unlock()
	}
}

// the tester calls Kill() when a ShardCtrler instance won't
// be needed again. you are not required to do anything
// in Kill(), but it might be convenient to (for example)
// turn off debug output from this instance.
func (sc *ShardCtrler) Kill() {
	atomic.StoreInt32(&sc.dead, 1)
	sc.rf.Kill()
}

func (sc *ShardCtrler) killed() bool {
	return atomic.LoadInt32(&sc.dead) == 1
}

// needed by shardkv tester
func (sc *ShardCtrler) Raft() *raft.Raft {
	return sc.rf
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant shardctrler service.
// me is the index of the current server in servers[].
func StartServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister) *ShardCtrler {
	sc := new(ShardCtrler)
	sc.me = me

	sc.configs = make([]Config, 1)
	sc.configs[0].Groups = map[int][]string{}
	sc.lastSeq = make(map[int64]int64)
	sc.lastConfig = make(map[int64]Config)
	sc.notifyCh = make(map[int]chan notifyResult)

	labgob.Register(Op{})
	sc.applyCh = make(chan raft.ApplyMsg)
	sc.rf = raft.Make(servers, me, persister, sc.applyCh)

	go sc.applier()

	return sc
}

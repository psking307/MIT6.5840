package shardkv

//
// Sharded key/value server.
// Lots of replica groups, each running Raft.
// Shardctrler decides which group serves each shard.
// Shardctrler may change shard assignment from time to time.
//

const (
	OK             = "OK"
	ErrNoKey       = "ErrNoKey"
	ErrWrongGroup  = "ErrWrongGroup"
	ErrWrongLeader = "ErrWrongLeader"
)

type Err string

// Put or Append
type PutAppendArgs struct {
	Key      string
	Value    string
	Op       string // "Put" or "Append"
	ClientId int64  // identifies the client for duplicate detection
	SeqNum   int64  // per-client monotonic sequence number
}

type PutAppendReply struct {
	Err Err
}

type GetArgs struct {
	Key      string
	ClientId int64 // identifies the client for duplicate detection
	SeqNum   int64 // per-client monotonic sequence number
}

type GetReply struct {
	Err   Err
	Value string
}

// ShardTransfer is the RPC by which a group pulls a shard from the group
// that owned it under the previous configuration. ConfigNum is the config
// number under which the requester believes it owns the shard; the sender
// only serves the request once it has itself adopted that config (i.e. it
// knows the shard is no longer its responsibility).
type ShardTransferArgs struct {
	ConfigNum int
	Shard     int
}

type ShardTransferReply struct {
	Err       Err
	ConfigNum int
	Data      map[string]string
	SeqTable  map[int64]int64  // duplicate-detection table of the source
	ValTable  map[int64]string // cached replies of the source
}

// ShardAck is sent by the new owner of a shard back to the previous owner,
// after the shard data has been durably installed (committed via Raft). only
// upon receiving this ack does the previous owner delete its copy.
type ShardAckArgs struct {
	ConfigNum int
	Shard     int
}

type ShardAckReply struct {
	Err Err
}

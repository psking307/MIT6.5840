package kvraft

const (
	OK             = "OK"
	ErrNoKey       = "ErrNoKey"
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

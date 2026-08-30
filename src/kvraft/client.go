package kvraft

import "6.5840/labrpc"
import "crypto/rand"
import "math/big"

// Clerk talks to the KV service on behalf of one client. it retries
// RPCs forever (across leader changes, crashes and network problems),
// always re-using the same (ClientId, SeqNum) for a given Get/Put/Append
// call so that the service can execute each call at most once.
//
// the tester assumes that a client makes only one call into a Clerk
// at a time, so SeqNum needs no locking.
type Clerk struct {
	servers  []*labrpc.ClientEnd
	clientId int64 // unique id of this client (for duplicate detection)
	seqNum   int64 // sequence number of the next operation
	leaderId int   // server that most recently accepted one of our RPCs
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}

func MakeClerk(servers []*labrpc.ClientEnd) *Clerk {
	ck := new(Clerk)
	ck.servers = servers
	ck.clientId = nrand()
	ck.seqNum = 1
	ck.leaderId = 0
	return ck
}

// nextSeq reserves a fresh sequence number for a new operation.
// retries of the *same* operation keep the number already stamped in
// its args, which is what makes duplicates detectable server-side.
func (ck *Clerk) nextSeq() int64 {
	s := ck.seqNum
	ck.seqNum++
	return s
}

// fetch the current value for a key.
// returns "" if the key does not exist.
// keeps trying forever in the face of all other errors.
func (ck *Clerk) Get(key string) string {
	args := GetArgs{
		Key:      key,
		ClientId: ck.clientId,
		SeqNum:   ck.nextSeq(),
	}
	for {
		reply := GetReply{}
		// try the last known leader first, then round-robin; a
		// server that is not the leader (or is unreachable) makes
		// the RPC fail or return ErrWrongLeader, and we move on.
		ok := ck.servers[ck.leaderId].Call("KVServer.Get", &args, &reply)
		if ok && reply.Err == OK {
			return reply.Value
		}
		ck.leaderId = (ck.leaderId + 1) % len(ck.servers)
	}
}

// shared by Put and Append.
func (ck *Clerk) PutAppend(key string, value string, op string) {
	args := PutAppendArgs{
		Key:      key,
		Value:    value,
		Op:       op,
		ClientId: ck.clientId,
		SeqNum:   ck.nextSeq(),
	}
	for {
		reply := PutAppendReply{}
		ok := ck.servers[ck.leaderId].Call("KVServer.PutAppend", &args, &reply)
		if ok && reply.Err == OK {
			return
		}
		ck.leaderId = (ck.leaderId + 1) % len(ck.servers)
	}
}

func (ck *Clerk) Put(key string, value string) {
	ck.PutAppend(key, value, "Put")
}
func (ck *Clerk) Append(key string, value string) {
	ck.PutAppend(key, value, "Append")
}

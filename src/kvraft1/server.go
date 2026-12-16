package kvraft

import (
	"sync"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	tester "6.5840/tester1"
)

// 值结构体：
type KVvalue struct {
	value   string       // 这个是值
	version rpc.Tversion // 这个key被成功写过几次，也就是版本号
}

// 一个server
type KVServer struct {
	me  int
	rsm *rsm.RSM

	mu   sync.Mutex
	data map[string]KVvalue // 键值表
}

/*
写入键值表结果，raft把操作给所有的rsm，所有rsm调用doop，是的最后所有的sever状态都一样
*/
func (kv *KVServer) DoOp(req any) any {
	switch args := req.(type) {
	case rpc.GetArgs:
		kv.mu.Lock()
		defer kv.mu.Unlock()
		v, ok := kv.data[args.Key]
		if !ok {
			return rpc.GetReply{Err: rpc.ErrNoKey}
		}
		return rpc.GetReply{Value: v.value, Version: v.version, Err: rpc.OK}

	case rpc.PutArgs:
		kv.mu.Lock()
		defer kv.mu.Unlock()
		v, ok := kv.data[args.Key]
		if !ok {
			// key 还不存在:只有 version==0 才允许写入
			if args.Version != 0 {
				return rpc.PutReply{Err: rpc.ErrNoKey}
			}
			kv.data[args.Key] = KVvalue{value: args.Value, version: 1}
			return rpc.PutReply{Err: rpc.OK}
		}
		if args.Version != v.version {
			return rpc.PutReply{Err: rpc.ErrVersion}
		}

		//开写：取出来，存进去
		v.value = args.Value
		v.version++
		kv.data[args.Key] = v
		return rpc.PutReply{Err: rpc.OK}
	}
	return nil
}

func (kv *KVServer) Snapshot() []byte {
	// Your code here
	return nil
}

func (kv *KVServer) Restore(data []byte) {
	// Your code here
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a GetReply: rep.(rpc.GetReply)
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a PutReply: rep.(rpc.PutReply)
}

// StartKVServer() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []any {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})

	kv := &KVServer{me: me, data: make(map[string]KVvalue)}

	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	// You may need initialization code here.
	return []any{kv, kv.rsm.Raft()} /*  */
}

func NewServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, grp tester.Tgid, srv int, persister *tester.Persister) []any {
	return StartKVServer(ends, Gid, srv, persister, tester.MaxRaftState)
}

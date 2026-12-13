package rsm

import (
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	raft "6.5840/raft1"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

// 用来保存一个操作
type Op struct {
	Me  int   // 创建的服务器编号
	Id  int64 // opid
	Req any   // 执行的内容
}

// 暂时还没有搞懂这个
type opKey struct {
	me int
	id int64
}

// 等待的档案
type pendingOp struct {
	key   opKey         //这个op的全局编号
	index int           //在raft里面的序号，没有登机是-1
	ch    chan opResult //结果通道，缓冲1
}

// 收到的结果
type opResult struct {
	err rpc.Err //rpc.OK 或者 rpc.ErrWrongLeader错误码
	val any     //返回值，成功的话要带返回值
}

// A server (i.e., ../server.go) that wants to replicate itself calls
// MakeRSM and must implement the StateMachine interface.  This
// interface allows the rsm package to interact with the server for
// server-specific operations: the server must implement DoOp to
// execute an operation (e.g., a Get or Put request), and
// Snapshot/Restore to snapshot and restore the server's state.
type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

type RSM struct {
	mu           sync.Mutex
	me           int
	rf           raftapi.Raft
	applyCh      chan raftapi.ApplyMsg
	maxraftstate int // snapshot if log grows this big
	sm           StateMachine
	// Your definitions here.
	nextId  int64                // 全局自增id
	pending map[opKey]*pendingOp // 看有没有这个操作的submit，有的话把结果给他，这个是按照自己提交的表
	byIndex map[int]*pendingOp   // 我提交的、排在我日志第 i 号上的那条 op 的档案，这个是按照位置的表
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// The RSM should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
//
// MakeRSM() must return quickly, so it should start goroutines for
// any long-running work.
func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister, maxraftstate int, sm StateMachine) *RSM {
	rsm := &RSM{
		me:           me,
		maxraftstate: maxraftstate,
		applyCh:      make(chan raftapi.ApplyMsg),
		sm:           sm,
		nextId:       time.Now().UnixNano(), // 4A:op id 的起点
		pending:      make(map[opKey]*pendingOp),
		byIndex:      make(map[int]*pendingOp),
	}
	if !tester.UseRaftStateMachine {
		rsm.rf = raft.Make(servers, me, persister, rsm.applyCh)
	}
	//启动一个apply的循环
	go rsm.applyLoop()
	return rsm
}

/*
RSM的入口，路由，循环读取信息，进行不同的处理
*/
func (rsm *RSM) applyLoop() {
	for msg := range rsm.applyCh {
		if msg.SnapshotValid {
			rsm.mu.Lock()
			rsm.sm.Restore(msg.Snapshot)
			rsm.mu.Unlock()
			continue
		}
		if !msg.CommandValid {
			continue
		}

		op, ok := msg.Command.(Op)
		if !ok {
			continue
		}

		key := opKey{me: op.Me, id: op.Id}
		rsm.mu.Lock()
		// 检查leader是否一样？
		if old, ok := rsm.byIndex[msg.CommandIndex]; ok && old.key != key {
			// 不一样的话，直接返回
			rsm.failFrom(msg.CommandIndex)
		}
		// 执行
		res := rsm.sm.DoOp(op.Req)
		// 给submit交结果
		if p, ok := rsm.pending[key]; ok {
			delete(rsm.pending, key)
			if p.index >= 0 {
				delete(rsm.byIndex, p.index)
			}
			p.ch <- opResult{err: rpc.OK, val: res}
		}
		rsm.mu.Unlock()
	}
}

/*
所有在index之后的日志全部作废，因为leader改变了
*/
func (rsm *RSM) failFrom(index int) {
	for key, p := range rsm.pending {
		if p.index >= index {
			delete(rsm.pending, key)
			if p.index >= 0 {
				delete(rsm.byIndex, p.index)
			}
			p.ch <- opResult{err: rpc.ErrWrongLeader}
		}
	}
}
func (rsm *RSM) Raft() raftapi.Raft {
	return rsm.rf
}

/*
给raft发送一个请求，并且等待返回的结果
*/
func (rsm *RSM) Submit(req any) (rpc.Err, any) {
	// 造一个op
	rsm.mu.Lock()
	rsm.nextId++ //号
	id := rsm.nextId
	key := opKey{me: rsm.me, id: id}
	p := &pendingOp{key: key, index: -1, ch: make(chan opResult, 1)}
	rsm.pending[key] = p
	rsm.mu.Unlock()

	//交给raft
	op := Op{Me: rsm.me, Id: id, Req: req}
	index, _, isLeader := rsm.rf.Start(op)
	if !isLeader {
		// 我不是 leader,这条命令没进日志 → 撤掉等待者,让客户端换个人
		rsm.mu.Lock()
		delete(rsm.pending, key)
		rsm.mu.Unlock()
		return rpc.ErrWrongLeader, nil
	}
	// 记住这个命令是排在日志第几号
	rsm.mu.Lock()
	if cur, ok := rsm.pending[key]; ok { // ok==false 说明结果已经回来,这条作废
		cur.index = index
		rsm.byIndex[index] = cur
	}
	rsm.mu.Unlock()
	// 等结果
	r := <-p.ch
	return r.err, r.val
}

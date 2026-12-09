package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	"bytes"

	"math/rand"
	"sync"
	"time"

	"6.5840/labgob"

	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

const (
	Follower  = 0
	Candidate = 1
	Leader    = 2
)
const (
	heartbeatInterval  = 100 * time.Millisecond
	electionTimeoutMin = 300 * time.Millisecond
	electionTimeoutMax = 600 * time.Millisecond
)

// 一条日志的条目
type LogEntry struct {
	Term    int         //受到命令是哪一个term
	Command interface{} //要执行的命令
}

// 节点的状态
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // 节点数组,下标就是编号,就是给i号节点发消息的通道,包含自己
	persister *tester.Persister   // 持久化存储:3c
	me        int                 // 自己是几号

	currentTerm      int
	votedFor         int //判断是否投票过?
	role             int
	electionDeadline time.Time
	votes            map[int]bool //记录每一个节点的投票情况

	log         []LogEntry //日志,0是哨兵不存,从1开始
	nextIndex   []int      //下一次要从哪里开始给这个副本发送
	matchIndex  []int
	replSignal  []chan struct{} //每一个副本一个信号channel,唤醒replicator
	applySignal chan struct{}
	commitIndex int

	lastApplied       int                   // 已经交给状态机到哪了
	applyCh           chan raftapi.ApplyMsg // 交给上层状态机的通道
	lastIncludedIndex int                   // 快照的最后一个索引,如果follower有比这个更小的就要发送快照
	lastIncludedTerm  int                   // 最后保存快照的term
	snapshot          []byte

	snapSignal chan struct{} // 状态机收一个快照
}

/*
返回一个current term,用来给测试,看谁是leader
*/
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	return rf.currentTerm, rf.role == Leader
}

/*
获取当前最后一条日志的下标
*/
func (rf *Raft) lastLogIndex() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

/*
最后一条日志的 term。
空日志时哨兵的 Term 是 0,正好表示"我什么都没有"。
调用者必须持有 rf.mu。
*/
func (rf *Raft) lastLogTerm() int {
	return rf.log[len(rf.log)-1].Term
}

/*
引入三个角色转换函数,角色变化就在这里
*/
func (rf *Raft) becomeFollower(term int) {
	rf.currentTerm = term
	rf.votedFor = -1
	rf.role = Follower
	rf.resetElectionDeadline()
	//3c:持久化
	rf.persist()
}

// 对于同期的身份转变,不要修改投票次数
func (rf *Raft) becomeFollowerSameTerm() {
	rf.role = Follower
	rf.resetElectionDeadline()
}
func (rf *Raft) becomeCandidate() {
	rf.currentTerm++
	rf.votedFor = rf.me
	//3c:罗盘保存
	rf.persist()

	rf.role = Candidate
	rf.votes = map[int]bool{rf.me: true}
	rf.resetElectionDeadline()
	DPrintf("me=%d become candidate, term=%d", rf.me, rf.currentTerm)
}
func (rf *Raft) becomeLeader() {
	rf.role = Leader

	// Leader 的复制进度:
	//   nextIndex  = 我的日志长度+1,乐观条件下,默认所有节点都跟上了所有内容
	//   matchIndex = 0(还没确认任何东西)
	last := rf.lastLogIndex()
	for peer := range rf.peers {
		rf.nextIndex[peer] = last + 1
		rf.matchIndex[peer] = 0
	}
	rf.matchIndex[rf.me] = last

	// 开始同步
	term := rf.currentTerm
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go rf.replicator(peer, term)
	}

	DPrintf("me=%d become LEADER, term=%d", rf.me, rf.currentTerm)
}

// 随机报警时间
func (rf *Raft) resetElectionDeadline() {
	timeout := electionTimeoutMin +
		time.Duration(rand.Int63n(int64(electionTimeoutMax-electionTimeoutMin)))
	rf.electionDeadline = time.Now().Add(timeout)
}

// 编码
func (rf *Raft) persist() {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	// 关于快照的边界信息也要存储,要知道快照到哪里了?
	e.Encode(rf.lastIncludedIndex)
	e.Encode(rf.lastIncludedTerm)
	// 第二个参数是快照,nil会把之前的快照清空,所以每一次persist会把上一次的带上
	rf.persister.Save(w.Bytes(), rf.snapshot) // 原子性的把两个都写进去,save是覆盖
}

// 解码
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)

	var currentTerm int
	var votedFor int
	var log []LogEntry
	// 快照的边界信息
	var lastIncludedIndex int
	var lastIncludedTerm int
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil ||
		d.Decode(&lastIncludedIndex) != nil ||
		d.Decode(&lastIncludedTerm) != nil {
		return // 解码失败,一个字段都不写
	}
	if len(log) < 1 {
		return // 没有哨兵,状态不可用
	}

	//写入
	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	rf.log = log

	rf.lastIncludedIndex = lastIncludedIndex
	rf.lastIncludedTerm = lastIncludedTerm
	rf.snapshot = rf.persister.ReadSnapshot()

	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

/*
这个函数是当server说明需要快照的时候,将日志截断,保存成快照+[尾部日志]的形式
*/
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	// 三个判断
	if index > rf.lastApplied { // 要覆盖的大于状态机实际有的,导致空命令
		return
	}
	if index <= rf.lastIncludedIndex {
		return
	}
	if index > rf.lastLogIndex() {
		return
	}
	// 作为哨兵节点需要在同步的时候进行判定
	pos := index - rf.lastIncludedIndex
	rf.lastIncludedTerm = rf.log[pos].Term

	//裁剪
	newLog := make([]LogEntry, 0, len(rf.log)-pos)
	newLog = append(newLog, LogEntry{Term: rf.lastIncludedTerm, Command: nil})
	newLog = append(newLog, rf.log[pos+1:]...)
	rf.log = newLog

	rf.lastIncludedIndex = index
	rf.snapshot = snapshot

	rf.persist()
}

// 投票选举
// 发起选举的人的参数,给其他节点发送
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int //日志的最后一条索引,3bi里面日志更新的才能当选
	LastLogTerm  int //日志的最后一条term
}

// 其他节点的投票结果返回给发起者
type RequestVoteReply struct {
	Term        int  //这个节点当前term
	VoteGranted bool //我是否投票给你
}

// 心跳 部分
// Leader给其他节点的心跳,或者是日志
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int        // follower需要有的日志索引
	PrevLogTerm  int        // 这个索引的term要一致
	Entries      []LogEntry // 我们要同步的日志
	LeaderCommit int        // learder已经提交到那里了?为了同步自己的commit
}

// Leader收到的回复
type AppendEntriesReply struct {
	Term          int  // 接收方term
	Success       bool // 前驱加合并有没有成功
	LastIndex     int  // 成功同步的到的索引
	ConflictIndex int  // 没有成功同步,应该从哪里重新开始
	ConflictTerm  int  // 我从这里是这个term
}

/*
3d:这部分是用来当follower跟不上需要快照的时候,leader发给follower的快照
下一个是当follower受到快照之后,把自己的进度跟上之后,然后给follower的回包
*/
type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int    //快照覆盖到的最后一个索引--在和follower同步的时候是需要使用这个进行对比看pre是否一样的
	LastIncludedTerm  int    //那一项的 term(拿来当哨兵)
	Snapshot          []byte //快照内容(上层状态机的序列化结果)
}
type InstallSnapshotReply struct {
	Term    int
	Success bool //这个快照我已经处理了(装了,或者我本来就不需要)
}

// 收到投票请求的节点进行投票
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	//对方任期比我小 → 直接拒,并告诉它我的任期更高,让它退回去
	if args.Term < rf.currentTerm {
		reply.VoteGranted = false
		reply.Term = rf.currentTerm
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	// 候选人的日志必须至少和我一样新。
	// 否则投给它 → 它可能把已提交的条目覆盖掉(破坏 Leader Completeness)。
	upToDate := args.LastLogTerm > rf.lastLogTerm() ||
		(args.LastLogTerm == rf.lastLogTerm() && args.LastLogIndex >= rf.lastLogIndex())

	grant := false
	if upToDate && (rf.votedFor == -1 || rf.votedFor == args.CandidateId) {
		rf.votedFor = args.CandidateId
		rf.resetElectionDeadline()
		grant = true
	}
	if grant {
		rf.persist()
	}

	if grant {
		reply.VoteGranted = true
	} else {
		reply.VoteGranted = false
	}

	reply.Term = rf.currentTerm
}

// 收到Leader的心跳
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm

	if args.Term < rf.currentTerm {
		reply.Success = false
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	} else if rf.role == Candidate {
		rf.becomeFollowerSameTerm()
	}

	rf.resetElectionDeadline()

	//同步日志
	if !rf.maybeAppend(args.PrevLogIndex, args.PrevLogTerm, args.Entries) {
		reply.Success = false
		rf.fillConflictInfo(args.PrevLogIndex, reply)
		return
	}
	reply.Success = true
	reply.LastIndex = args.PrevLogIndex + len(args.Entries)

	//更新副本的同步索引,之提交副本同步的部分
	rf.setCommitIndex(min(args.LeaderCommit, reply.LastIndex))
}

/*
将follower发来的快照进行处理保存
*/
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false

	//对方任期比我小 → 这是过期 leader 发的快照,拒
	if args.Term < rf.currentTerm {
		return
	}
	//对方任期比我大 → 退位(becomeFollower 内部已经 persist)
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	} else if rf.role == Candidate {
		rf.becomeFollowerSameTerm()
	}

	rf.resetElectionDeadline()
	reply.Term = rf.currentTerm
	// 我已经有这部分的快照
	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		reply.Success = true
		return
	}
	// 安装快照
	pos := args.LastIncludedIndex - rf.lastIncludedIndex //走到这里必然 >= 1
	// 我可能落后很多,pos 会超过我的日志长度 → 尾巴长度要夹一下,不能是负数
	tail := 0
	if pos+1 < len(rf.log) {
		tail = len(rf.log) - (pos + 1)
	}
	newLog := make([]LogEntry, 0, 1+tail)
	newLog = append(newLog, LogEntry{Term: args.LastIncludedTerm, Command: nil}) //新哨兵
	if tail > 0 {
		newLog = append(newLog, rf.log[pos+1:]...) //快照之后的那部分留着,以后可能被 leader 覆盖
	}
	rf.log = newLog
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.snapshot = args.Snapshot

	rf.setCommitIndex(args.LastIncludedIndex)
	rf.persist()
	// 通知状态机---
	select {
	case rf.snapSignal <- struct{}{}:
	default:
	}

	reply.Success = true
}

/*
这个是副本的日志同步函数
*/
func (rf *Raft) maybeAppend(prevIndex int, prevTerm int, entries []LogEntry) bool {
	//前驱检查
	if prevIndex > rf.lastLogIndex() {
		return false
	}
	//3d:前驱落在快照里 → 我们没有那段日志,只能让 leader 发快照
	if prevIndex < rf.lastIncludedIndex {
		return false
	}
	if prevTerm != rf.log[prevIndex-rf.lastIncludedIndex].Term {
		return false
	}
	changed := false
	//开始遍历每一个需要增加的日志
	for i, e := range entries {
		idx := prevIndex + 1 + i
		//说明这个副本有这个日志
		if idx <= rf.lastLogIndex() {
			if rf.log[idx-rf.lastIncludedIndex].Term == e.Term {
				continue //日志相同:之前添加过,那么就不用再次添加了
			}
			rf.log = rf.log[:idx-rf.lastIncludedIndex]
			changed = true
		}
		//追加这个日志
		rf.log = append(rf.log, e)
		changed = true
	}
	if changed {
		rf.persist()
	}
	return true
}

/*
如果出现前驱检查错误的话,向leader返回冲突信息
*/
func (rf *Raft) fillConflictInfo(prevIndex int, reply *AppendEntriesReply) {
	if prevIndex > rf.lastLogIndex() {
		reply.ConflictIndex = rf.lastLogIndex() + 1
		reply.ConflictTerm = 0 //根据这个区别两种情况
		return
	}
	//3d:prevIndex 落在快照里 → 冲突信息从快照边界开始报
	if prevIndex < rf.lastIncludedIndex {
		reply.ConflictIndex = rf.lastIncludedIndex
		reply.ConflictTerm = rf.lastIncludedTerm
		return
	}
	reply.ConflictTerm = rf.log[prevIndex-rf.lastIncludedIndex].Term
	first := prevIndex
	//找到前一个term
	//3d:不能退到快照之前,那儿已经没有日志了
	for first > rf.lastIncludedIndex+1 && rf.log[first-1-rf.lastIncludedIndex].Term == reply.ConflictTerm {
		first--
	}
	reply.ConflictIndex = first
}

/*
有多少个副本同步到index
调用者必须持有 rf.mu。
*/
func (rf *Raft) hasMajority(n int) bool {
	count := 1 // Leader 自己一定有(它的日志最全)
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		if rf.matchIndex[peer] >= n {
			count++
		}
	}
	return count >= len(rf.peers)/2+1
}

/*
通知 applier:有新提交了,可以交付给状态机了。
容量 1 + 非阻塞发送,所以永远不会卡住。
调用者必须持有 rf.mu。
*/
func (rf *Raft) signalApplier() {
	select {
	case rf.applySignal <- struct{}{}:
	default: // 已经有待处理的信号了
	}
}

/*
设置 commitIndex。只能前进,不能后退。
变了就通知 applier。
调用者必须持有 rf.mu。
*/
func (rf *Raft) setCommitIndex(n int) {
	if n <= rf.commitIndex {
		return
	}
	rf.commitIndex = n
	rf.signalApplier()
}

/*
推进 commitIndex。
规则(Figure 8),对每个候选 N:
 1. 多数派的 matchIndex >= N
 2. log[N].Term == currentTerm   ← 命门

从后往前找,找到第一个满足的就停 —— 它前面的老条目搭车被提交。
调用者必须持有 rf.mu。
*/
func (rf *Raft) advanceCommitIndex() {
	for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
		if rf.log[n-rf.lastIncludedIndex].Term != rf.currentTerm {
			continue // 这条是老任期的,不能靠它提交
		}
		if !rf.hasMajority(n) {
			continue // 还没到多数派
		}
		rf.setCommitIndex(n)
		return
	}
}

/*
唯一的 applier goroutine:把已提交的日志按 index 顺序交给状态机。
必须只有一个 —— 多个 goroutine 交付会乱序,上层会报 apply out of order。
*/
func (rf *Raft) applier() {
	for {
		rf.mu.Lock()

		// 检查两个条件:1. 有没有快照大于已经执行的部分,构建信息,要更新到快照部分
		if rf.lastIncludedIndex > rf.lastApplied && len(rf.snapshot) > 0 {
			msg := raftapi.ApplyMsg{
				SnapshotValid: true,
				Snapshot:      rf.snapshot,
				SnapshotIndex: rf.lastIncludedIndex,
				SnapshotTerm:  rf.lastIncludedTerm,
			}
			rf.lastApplied = rf.lastIncludedIndex
			rf.mu.Unlock()
			rf.applyCh <- msg
			continue
		}
		//2. 有没有命令大于状态机还没有执行?
		if rf.lastApplied < rf.commitIndex {
			index := rf.lastApplied + 1
			msg := raftapi.ApplyMsg{
				CommandValid: true,
				Command:      rf.log[index-rf.lastIncludedIndex].Command,
				CommandIndex: index,
			}
			rf.lastApplied = index
			rf.mu.Unlock()
			rf.applyCh <- msg
			continue
		}
		rf.mu.Unlock()

		//之后就是等待信号到来
		select {
		case <-rf.snapSignal:
		case <-rf.applySignal:
		}
	}
}

// tick检测到心跳超时:开始选举,向所有节点发送请求投票
func (rf *Raft) startElection(term int) {
	rf.mu.Lock()
	args := &RequestVoteArgs{
		Term:         term,
		CandidateId:  rf.me,
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.lastLogTerm(),
	}
	rf.mu.Unlock()
	for server := range rf.peers {
		if server == rf.me {
			continue
		}
		go func(server int) {
			reply := &RequestVoteReply{}
			if !rf.peers[server].Call("Raft.RequestVote", args, reply) {
				return // RPC 失败/超时，这一票没拿到
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				return
			}
			if rf.role != Candidate || rf.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				rf.votes[server] = true
				DPrintf("me=%d got vote from %d (votes=%d/%d)", rf.me, server, len(rf.votes), len(rf.peers)/2+1)
			} else {
				DPrintf("me=%d vote DENIED by %d (term %d)", rf.me, server, reply.Term)
			}
			if len(rf.votes) >= len(rf.peers)/2+1 {
				rf.becomeLeader()
			}

		}(server)
	}
}

/*
这个是每一个节点都有的goroutine,用来发送日志和心跳
*/
func (rf *Raft) replicator(peer int, term int) {
	for {
		// ① 等信号(有新日志/要重试) 或者 心跳超时
		select {
		case <-rf.replSignal[peer]:
		case <-time.After(heartbeatInterval):
		}

		// ② 还能继续当 Leader 吗
		rf.mu.Lock()
		if rf.role != Leader || rf.currentTerm != term {
			rf.mu.Unlock()
			return
		}

		// ③ 构造 args
		next := rf.nextIndex[peer]
		// 3d增加判断是否需要发送快照
		if next <= rf.lastIncludedIndex {
			rf.mu.Unlock()
			go rf.sendSnapshot(peer, term)
			continue
		}
		args := &AppendEntriesArgs{
			Term:         term,
			LeaderId:     rf.me,
			PrevLogIndex: next - 1,
			PrevLogTerm:  rf.log[next-1-rf.lastIncludedIndex].Term,
			Entries:      append([]LogEntry(nil), rf.log[next-rf.lastIncludedIndex:]...),
			LeaderCommit: rf.commitIndex,
		}
		rf.mu.Unlock()

		// ④ 发 RPC。派出去,不阻塞自己 ——
		//    断连的 peer,Call() 会卡 0~7 秒,不能把循环卡住。
		go rf.sendAppendEntries(peer, term, args)
	}
}

/*
把 AppendEntries 的回包处理掉。
单独一个 goroutine,因为 Call() 可能卡 0~7 秒。
*/
func (rf *Raft) sendAppendEntries(peer int, term int, args *AppendEntriesArgs) {
	reply := &AppendEntriesReply{}
	if !rf.peers[peer].Call("Raft.AppendEntries", args, reply) {
		return // RPC 失败(超时/断连)。下一次信号或心跳会重试。
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 对方任期更高 → 我退位
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}
	// 过期回包(我已经不是这个任期的 Leader 了)→ 丢掉
	if rf.role != Leader || rf.currentTerm != term {
		return
	}

	if reply.Success {
		// 只前进不后退(可能有多个 RPC 同时在飞,回包乱序到达)
		if reply.LastIndex > rf.matchIndex[peer] {
			rf.matchIndex[peer] = reply.LastIndex
		}
		if reply.LastIndex+1 > rf.nextIndex[peer] {
			rf.nextIndex[peer] = reply.LastIndex + 1
		}
		rf.advanceCommitIndex()
	} else {
		// 失败了,退回去,立刻重试
		rf.backoffNextIndex(peer, reply)
		rf.wakeReplicator(peer)
	}
}

/*
打包快照,使用RPC发给follower
*/
func (rf *Raft) sendSnapshot(peer int, term int) {
	// 首先打包快照
	rf.mu.Lock()
	args := &InstallSnapshotArgs{
		Term:              term,
		LeaderId:          rf.me,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
		Snapshot:          rf.snapshot,
	}
	rf.mu.Unlock() // 然后一定要解锁,发送RPC

	reply := &InstallSnapshotReply{}
	if !rf.peers[peer].Call("Raft.InstallSnapshot", args, reply) {
		return // RPC 失败(超时/断连)。下一轮心跳会重试。
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	//上锁对回包进行处理
	// 对方任期更高 → 我退位
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}
	// 过期回包(我已经不是这个任期的 Leader 了)→ 丢掉
	if rf.role != Leader || rf.currentTerm != term {
		return
	}

	if reply.Success {
		// 只前进不后退(和 sendAppendEntries 同一个规矩)
		if args.LastIncludedIndex > rf.matchIndex[peer] {
			rf.matchIndex[peer] = args.LastIncludedIndex
		}
		if args.LastIncludedIndex+1 > rf.nextIndex[peer] {
			rf.nextIndex[peer] = args.LastIncludedIndex + 1
		}
		// 快照覆盖的那段现在也算匹配上了 → 看看能不能提交
		rf.advanceCommitIndex()
	}
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

/*
客户端请求把一条命令写进日志。
返回:这条命令的索引、当前任期、自己是否还是 Leader。
注意:这里只负责"写进本地日志",还不算提交。
能不能算数要等多数派复制成功,那是 advanceCommitIndex 的事。
*/
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 只有 Leader 能分配索引,其它角色一律拒绝。
	if rf.role != Leader {
		return -1, rf.currentTerm, false
	}

	// 追加日志。Term 记成当前任期 —— 后面 Figure 8 的提交规则要靠它。
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	index := rf.lastLogIndex()

	// 先持久化,然后再同步
	rf.persist()

	// 更新自己的复制进度:Leader 的日志就是最全的
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1
	rf.advanceCommitIndex() // 顺便看一眼能不能提交(3 副本时不会推进,自己不算多数派)

	// 唤醒所有 replicator,让它们去复制这条新日志
	rf.wakeReplicators()

	return index, rf.currentTerm, true
}

/*
为了给所有副本同步状态,唤醒所有replicator
*/
func (rf *Raft) wakeReplicators() {
	for peer := range rf.replSignal {
		if peer == rf.me {
			continue
		}
		rf.wakeReplicator(peer)
	}
}
func (rf *Raft) wakeReplicator(peer int) {
	select {
	case rf.replSignal[peer] <- struct{}{}:
	default: // 已经有待处理的信号了,不用再发
	}
}

/*
找出日志里最后一个 term == t 的索引。
找不到返回 false。
调用者必须持有 rf.mu。
*/
func (rf *Raft) lastIndexOfTerm(t int) (int, bool) {
	//3d:下界是快照边界,不能扫到快照之前去
	for i := rf.lastLogIndex(); i > rf.lastIncludedIndex; i-- {
		if rf.log[i-rf.lastIncludedIndex].Term == t {
			return i, true
		}
	}
	return 0, false
}

/*
同步失败了,把 nextIndex 往回退
用 follower 给的冲突信息一步退到位,而不是一格一格退。
调用者必须持有 rf.mu。
*/
func (rf *Raft) backoffNextIndex(peer int, reply *AppendEntriesReply) {
	next := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		// 我的日志里也有这一段 term → 跳过整段
		if last, ok := rf.lastIndexOfTerm(reply.ConflictTerm); ok {
			next = last + 1
		}
	}
	if next < 1 {
		next = 1
	}
	if next < rf.nextIndex[peer] {
		rf.nextIndex[peer] = next // 只后退,不前进
	}
}

/*
如果是leader:给每一个节点发送心跳和日志
如果不是i并且超时,选举leader,变成ncandidate
*/
func (rf *Raft) ticker() {
	for true {
		rf.mu.Lock()
		//检查超时
		if rf.role != Leader && time.Now().After(rf.electionDeadline) {
			//开始选举
			rf.becomeCandidate()
			term := rf.currentTerm
			rf.mu.Unlock()
			go rf.startElection(term)
		} else {
			rf.mu.Unlock()
		}

		// 随机睡眠50~150ms
		ms := 50 + (rand.Int63() % 100) // 50~150ms
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

/*
构造函数:
1. 初始化状态
2. 磁盘恢复(3c)
3. 启动后台goroutine
*/
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.applyCh = applyCh

	// 1. 初始化状态
	rf.role = Follower
	rf.votedFor = -1 //恢复默认状态,没有投过票
	rf.resetElectionDeadline()

	rf.log = make([]LogEntry, 1) // log[0] 是哨兵,真正的第一条命令在 index 1
	//快照
	rf.lastIncludedIndex = 0
	rf.lastIncludedTerm = 0
	rf.snapshot = nil

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	rf.replSignal = make([]chan struct{}, len(peers))

	for i := range rf.replSignal {
		rf.replSignal[i] = make(chan struct{}, 1) // 容量 1:多余的信号会被合并
	}

	rf.applySignal = make(chan struct{}, 1)
	rf.snapSignal = make(chan struct{}, 1)
	rf.lastApplied = 0
	// 2. 磁盘恢复(3c)
	rf.readPersist(persister.ReadRaftState())

	// 3. 启动后台goroutine
	go rf.ticker()
	go rf.applier()

	return rf
}

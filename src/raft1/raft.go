package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"

	"math/rand"
	"sync"
	"time"

	//	"6.5840/labgob"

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

// 节点的状态
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // 节点数组,下标就是编号,就是给i号节点发消息的通道,包含自己
	persister *tester.Persister   // 持久化存储
	me        int                 // 自己是几号

	currentTerm      int
	votedFor         int //判断是否投票过?
	role             int
	electionDeadline time.Time
	votes            map[int]bool //记录每一个节点的投票情况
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
引入三个角色转换函数,角色变化就在这里
*/
func (rf *Raft) becomeFollower(term int) {
	rf.currentTerm = term
	rf.votedFor = -1
	rf.role = Follower
	rf.resetElectionDeadline()
}
func (rf *Raft) becomeCandidate() {
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.role = Candidate
	rf.votes = map[int]bool{rf.me: true}
	rf.resetElectionDeadline()
	DPrintf("me=%d become candidate, term=%d", rf.me, rf.currentTerm)
}
func (rf *Raft) becomeLeader() {
	rf.role = Leader
	go rf.heartbeatLoop()
	DPrintf("me=%d become LEADER, term=%d", rf.me, rf.currentTerm)
}

// 随机报警时间
func (rf *Raft) resetElectionDeadline() {
	timeout := electionTimeoutMin +
		time.Duration(rand.Int63n(int64(electionTimeoutMax-electionTimeoutMin)))
	rf.electionDeadline = time.Now().Add(timeout)
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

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
	Term     int
	LeaderId int
}

// Leader收到的回复
type AppendEntriesReply struct {
	Term    int  //o接收方term
	Success bool //是否接收
}

// 收到投票请求的节点进行投票
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if args.Term < rf.currentTerm {
		reply.VoteGranted = false
		reply.Term = rf.currentTerm
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	if rf.votedFor == -1 || rf.votedFor == args.CandidateId {
		rf.votedFor = args.CandidateId
		rf.resetElectionDeadline()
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
		rf.becomeFollower(rf.currentTerm)
	}

	rf.resetElectionDeadline()
	reply.Success = true
}

// tick检测到心跳超时:开始选举,向所有节点发送请求投票
func (rf *Raft) startElection(term int) {
	args := &RequestVoteArgs{
		Term:         term,
		CandidateId:  rf.me,
		LastLogIndex: 0,
		LastLogTerm:  0,
	}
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

// 向所有节点发送心跳
func (rf *Raft) heartbeatLoop() {
	for {
		rf.mu.Lock()
		if rf.role != Leader {
			rf.mu.Unlock()
			return
		}
		term := rf.currentTerm
		rf.mu.Unlock()

		for server := range rf.peers {
			if server == rf.me {
				continue
			}
			go func(server int) {
				args := &AppendEntriesArgs{Term: term, LeaderId: rf.me}
				reply := &AppendEntriesReply{}
				if !rf.peers[server].Call("Raft.AppendEntries", args, reply) {
					return
				}
				rf.mu.Lock()
				defer rf.mu.Unlock()
				if reply.Term > rf.currentTerm {
					rf.becomeFollower(reply.Term)
				}
			}(server)
		}
		time.Sleep(heartbeatInterval)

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

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.//在当前term,我是不是leader,如果不是返回false,如果是,命令追加到i日志,立即返回,后台复制
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).
	return index, term, isLeader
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

	// 1. 初始化状态
	rf.role = Follower
	rf.resetElectionDeadline()

	// 2. 磁盘恢复(3c)
	rf.readPersist(persister.ReadRaftState())

	// 3. 启动后台goroutine
	go rf.ticker()

	return rf
}

// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raft

import (
	"errors"
	"math/rand"

	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// None 是一个占位节点 ID，用于表示当前没有 Leader。
const None uint64 = 0

// StateType 表示节点在集群中的角色。
type StateType uint64

const (
	StateFollower  StateType = iota // 跟随者
	StateCandidate                  // 候选人
	StateLeader                     // 领导人
)

var stmap = [...]string{
	"StateFollower",
	"StateCandidate",
	"StateLeader",
}

func (st StateType) String() string {
	return stmap[uint64(st)]
}

// ErrProposalDropped 表示提案在某些情况下被忽略，提案者可以收到通知并快速失败。
var ErrProposalDropped = errors.New("raft proposal dropped")

// Config 包含启动 Raft 节点所需的参数。
type Config struct {
	// ID 是本节点的唯一标识，不能为 0。
	ID uint64

	// peers 包含集群中所有节点（包括自己）的 ID 列表。
	// 仅在启动全新 Raft 集群时设置。从旧配置重启时如果设置了 peers 会 panic。
	// peers 是私有字段，目前仅用于测试。
	peers []uint64

	// ElectionTick 是两次选举之间必须经过的 Tick 调用次数。
	// 即：若 Follower 在 ElectionTick 次 Tick 内没有收到当前任期 Leader 的任何消息，
	// 它将变为 Candidate 并发起选举。
	// ElectionTick 必须大于 HeartbeatTick，建议设为 HeartbeatTick 的 10 倍以避免不必要的 Leader 切换。
	ElectionTick int
	// HeartbeatTick 是两次心跳之间必须经过的 Tick 调用次数。
	// Leader 每隔 HeartbeatTick 次 Tick 发送一次心跳消息以维持其领导地位。
	HeartbeatTick int

	// Storage 是 Raft 的存储接口。Raft 将生成的日志条目和状态写入 Storage，
	// 在需要时从 Storage 读取已持久化的条目和状态。重启时从 Storage 恢复之前的状态和配置。
	Storage Storage
	// Applied 是最后已应用的日志索引。仅在重启 Raft 时设置。
	// Raft 不会向应用层返回索引小于等于 Applied 的条目。
	// 若重启时未设置 Applied，Raft 可能返回之前已应用过的条目。
	Applied uint64
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("cannot use none as id")
	}

	if c.HeartbeatTick <= 0 {
		return errors.New("heartbeat tick must be greater than 0")
	}

	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("election tick must be greater than heartbeat tick")
	}

	if c.Storage == nil {
		return errors.New("storage cannot be nil")
	}

	return nil
}

// Progress 表示 Leader 视角下某个 Follower 的复制进度。
// Leader 维护所有 Follower 的进度信息，并根据其进度向各 Follower 发送日志条目。
type Progress struct {
	Match, Next uint64 // Match: 已知已复制到该 Follower 的最高日志索引; Next: 下一个要发送给该 Follower 的日志索引
}

type Raft struct {
	id uint64

	Term uint64 // 当前任期号（持久化状态）
	Vote uint64 // 当前任期内投票给了谁（持久化状态）

	// 日志管理器
	RaftLog *RaftLog

	// 各 Peer 的日志复制进度（仅 Leader 使用）
	Prs map[uint64]*Progress

	// 当前节点的角色：Follower / Candidate / Leader
	State StateType

	// 本轮选举中收到的投票记录
	votes map[uint64]bool

	// 本轮选举中已响应的节点（包括投赞成和反对的）
	voteResps map[uint64]bool

	// 待发送的消息队列
	msgs []pb.Message

	// 当前 Leader 的 ID
	Lead uint64

	// 心跳间隔（Tick 次数）
	heartbeatTimeout int
	// 选举超时基准（Tick 次数）
	electionTimeout int
	// 随机化后的选举超时（Tick 次数），范围 [electionTimeout, 2*electionTimeout)
	randomizedElectionTimeout int
	// 自上次心跳超时以来经过的 Tick 数（仅 Leader 维护）
	heartbeatElapsed int
	// 当节点为 Leader 或 Candidate 时：自上次选举超时以来经过的 Tick 数
	// 当节点为 Follower 时：自上次选举超时或收到当前 Leader 有效消息以来经过的 Tick 数
	electionElapsed int

	// leadTransferee 是 Leader 转移的目标节点 ID（非零时表示正在进行 Leader 转移）。
	// 遵循 Raft 博士论文第 3.10 节定义的流程。
	// (https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)
	// (在 3A 中实现 Leader 转移时使用)
	leadTransferee uint64

	// 同一时间最多只能有一个配置变更处于 pending 状态（在日志中但尚未应用）。
	// PendingConfIndex 用于强制执行此限制，其值 >= 最新待处理配置变更的日志索引。
	// 只有当 Leader 的 applied index 大于此值时，才允许提议新的配置变更。
	// (在 3A 中实现 Conf Change 时使用)
	PendingConfIndex uint64
}

// newRaft 根据给定配置创建一个 Raft 节点。
func newRaft(c *Config) *Raft {
	if err := c.validate(); err != nil {
		panic(err.Error())
	}
	// Your Code Here (2A).
	raftlog := newLog(c.Storage)
	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		panic(err)
	}

	r := &Raft{
		id:               c.ID,
		RaftLog:          raftlog,
		heartbeatTimeout: c.HeartbeatTick,
		electionTimeout:  c.ElectionTick,
		votes:            make(map[uint64]bool),
		Prs:              make(map[uint64]*Progress),
		msgs:             nil,
		Lead:             None,
	}

	var peers []uint64
	if len(c.peers) > 0 {
		peers = c.peers
	} else {
		peers = cs.Nodes
	}
	for _, p := range peers {
		r.Prs[p] = &Progress{}
	}

	r.Term = hs.Term
	r.Vote = hs.Vote
	if c.Applied > 0 {
		r.RaftLog.applied = c.Applied
	}

	r.State = StateFollower
	r.resetElectionTimeout()

	return r
}

// resetElectionTimeout 重置选举计时器并随机化选举超时。
// 每次调用都重新随机化，范围 [electionTimeout, 2*electionTimeout)，
// 防止多个节点同时超时导致选票瓜分。
func (r *Raft) resetElectionTimeout() {
	r.electionElapsed = 0
	r.randomizedElectionTimeout = r.electionTimeout + rand.Intn(r.electionTimeout)
}

// sendAppend 向指定 Peer 发送追加日志 RPC，包含新条目（如果有）和当前 commit index。
// 返回 true 表示实际发送了消息。
func (r *Raft) sendAppend(to uint64) bool {
	// Your Code Here (2A).
	pr := r.Prs[to]
	prevLogIndex := pr.Next - 1
	prevLogTerm, _ := r.RaftLog.Term(prevLogIndex)
	lastIdx := r.RaftLog.LastIndex()
	firstIdx := r.RaftLog.entries[0].Index

	entries := make([]*pb.Entry, 0)
	for idx := pr.Next; idx <= lastIdx; idx++ {
		offset := idx - firstIdx
		e := &r.RaftLog.entries[offset]
		entries = append(entries, &pb.Entry{
			EntryType: e.EntryType,
			Term:      e.Term,
			Index:     e.Index,
			Data:      e.Data,
		})
	}

	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgAppend,
		To:      to,
		From:    r.id,
		Term:    r.Term,
		LogTerm: prevLogTerm,
		Index:   prevLogIndex,
		Entries: entries,
		Commit:  r.RaftLog.committed,
	})

	return len(entries) > 0
}

// sendHeartbeat 向指定 Peer 发送心跳 RPC。
func (r *Raft) sendHeartbeat(to uint64) {
	// Your Code Here (2A).
	pr := r.Prs[to]
	prevLogIndex := pr.Next - 1
	prevLogTerm, _ := r.RaftLog.Term(prevLogIndex)
	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgHeartbeat,
		To:      to,
		From:    r.id,
		Term:    r.Term,
		LogTerm: prevLogTerm,
		Index:   prevLogIndex,
		Commit:  r.RaftLog.committed,
	})
}

// tick 将内部逻辑时钟推进一个 Tick。
func (r *Raft) tick() {
	// Your Code Here (2A).
	switch r.State {
	case StateFollower, StateCandidate:
		r.electionElapsed++
		if r.electionElapsed >= r.randomizedElectionTimeout {
			r.electionElapsed = 0
			r.Step(pb.Message{MsgType: pb.MessageType_MsgHup})
		}
	case StateLeader:
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTimeout {
			r.heartbeatElapsed = 0
			r.Step(pb.Message{MsgType: pb.MessageType_MsgBeat})
		}
	}
}

// becomeFollower 将本节点状态切换为 Follower。
func (r *Raft) becomeFollower(term uint64, lead uint64) {
	// Your Code Here (2A).
	r.State = StateFollower
	r.Term = term
	r.Lead = lead
	r.Vote = None
	r.resetElectionTimeout()
}

// becomeCandidate 将本节点状态切换为 Candidate。
func (r *Raft) becomeCandidate() {
	// Your Code Here (2A).
	r.State = StateCandidate
	r.Term++
	r.Vote = r.id
	r.votes = map[uint64]bool{r.id: true}
	r.voteResps = map[uint64]bool{}
	r.Lead = None
	r.resetElectionTimeout()
}

// campaign 发起选举：调用 becomeCandidate 转变状态并立即向所有其他节点发送投票请求。
func (r *Raft) campaign() {
	r.becomeCandidate()
	r.msgs = nil
	lastIdx := r.RaftLog.LastIndex()
	lastTerm, _ := r.RaftLog.Term(lastIdx)
	for peer := range r.Prs {
		if peer == r.id {
			continue
		}
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgRequestVote,
			To:      peer,
			From:    r.id,
			Term:    r.Term,
			LogTerm: lastTerm,
			Index:   lastIdx,
		})
	}

	if len(r.Prs) == 1 {
		r.becomeLeader()
	}
}

// becomeLeader 将本节点状态切换为 Leader。
func (r *Raft) becomeLeader() {
	// Your Code Here (2A).
	// 注意：Leader 应在自己的任期上追加一条 noop 条目
	r.State = StateLeader
	r.Lead = r.id
	r.heartbeatElapsed = 0

	lastIdx := r.RaftLog.LastIndex()
	for peer := range r.Prs {
		r.Prs[peer].Next = lastIdx + 1
		r.Prs[peer].Match = 0
	}

	noop := pb.Entry{
		EntryType: pb.EntryType_EntryNormal,
		Term:      r.Term,
		Index:     lastIdx + 1,
	}
	r.RaftLog.entries = append(r.RaftLog.entries, noop)
	r.Prs[r.id].Next = noop.Index + 1
	r.Prs[r.id].Match = noop.Index

	for peer := range r.Prs {
		if peer == r.id {
			continue
		}
		r.sendAppend(peer)
	}

	if len(r.Prs) == 1 {
		r.RaftLog.committed = noop.Index
	}
}

// Step 是消息处理的入口函数。参见 `eraftpb.proto` 中的 `MessageType`
// 了解需要处理哪些类型的消息。
func (r *Raft) Step(m pb.Message) error {
	// Your Code Here (2A).
	if m.Term > r.Term {
		r.becomeFollower(m.Term, None)
	}

	switch r.State {
	case StateFollower:
		switch m.MsgType {
		case pb.MessageType_MsgHup:
			r.campaign()
		case pb.MessageType_MsgAppend:
			r.handleAppendEntries(m)
		case pb.MessageType_MsgHeartbeat:
			r.handleHeartbeat(m)
		case pb.MessageType_MsgRequestVote:
			r.handleRequestVote(m)
		case pb.MessageType_MsgSnapshot:
			r.handleSnapshot(m)
		}
	case StateCandidate:
		switch m.MsgType {
		case pb.MessageType_MsgHup:
			r.campaign()
		case pb.MessageType_MsgAppend:
			r.handleAppendEntries(m)
		case pb.MessageType_MsgHeartbeat:
			r.handleHeartbeat(m)
		case pb.MessageType_MsgRequestVote:
			r.handleRequestVote(m)
		case pb.MessageType_MsgRequestVoteResponse:
			r.voteResps[m.From] = true
			if !m.Reject {
				r.votes[m.From] = true
			}
			granted := 0
			for _, v := range r.votes {
				if v {
					granted++
				}
			}
			if granted > len(r.Prs)/2 {
				r.becomeLeader()
				break
			}
			// 收到所有 peer 的响应且票数不过半 → 选举失败，退为 Follower
			if len(r.voteResps) >= len(r.Prs)-1 {
				r.becomeFollower(r.Term, None)
			}
		case pb.MessageType_MsgSnapshot:
			r.handleSnapshot(m)
		}
	case StateLeader:
		switch m.MsgType {
		case pb.MessageType_MsgBeat:
			for peer := range r.Prs {
				if peer == r.id {
					continue
				}
				r.sendHeartbeat(peer)
			}
		case pb.MessageType_MsgPropose:
			lastIdx := r.RaftLog.LastIndex()
			for _, ent := range m.Entries {
				lastIdx++
				r.RaftLog.entries = append(r.RaftLog.entries, pb.Entry{
					EntryType: ent.EntryType,
					Term:      r.Term,
					Index:     lastIdx,
					Data:      ent.Data,
				})
			}
			r.Prs[r.id].Match = lastIdx
			r.Prs[r.id].Next = lastIdx + 1
			for peer := range r.Prs {
				if peer == r.id {
					continue
				}
				r.sendAppend(peer)
			}
			if len(r.Prs) == 1 {
				r.RaftLog.committed = lastIdx
			}
		case pb.MessageType_MsgAppendResponse:
			if m.Reject {
				r.Prs[m.From].Next--
				r.sendAppend(m.From)
			} else {
				if m.Index > r.Prs[m.From].Match {
					r.Prs[m.From].Match = m.Index
				}
				r.Prs[m.From].Next = m.Index + 1
				oldCommitted := r.RaftLog.committed
				for n := r.RaftLog.committed + 1; n <= r.RaftLog.LastIndex(); n++ {
					term, _ := r.RaftLog.Term(n)
					if term != r.Term {
						continue
					}
					count := 1
					for peer := range r.Prs {
						if peer == r.id {
							continue
						}
						if r.Prs[peer].Match >= n {
							count++
						}
					}
					if count > len(r.Prs)/2 {
						r.RaftLog.committed = n
					}
				}
				if r.RaftLog.committed > oldCommitted {
					for peer := range r.Prs {
						if peer == r.id {
							continue
						}
						r.sendAppend(peer)
					}
				}
			}
		case pb.MessageType_MsgHeartbeatResponse:
				// 如果 Follower 落后，发送 AppendEntries 补上
				if pr := r.Prs[m.From]; pr != nil && pr.Match < r.RaftLog.LastIndex() {
					r.sendAppend(m.From)
				}
		case pb.MessageType_MsgRequestVote:
			r.handleRequestVote(m)
		case pb.MessageType_MsgSnapshot:
			r.handleSnapshot(m)
		}
	}
	return nil
}

// handleRequestVote 处理投票请求。
func (r *Raft) handleRequestVote(m pb.Message) {
	if m.Term < r.Term {
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgRequestVoteResponse,
			To:      m.From,
			From:    r.id,
			Term:    r.Term,
			Reject:  true,
		})
		return
	}
	if r.Vote != None && r.Vote != m.From {
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgRequestVoteResponse,
			To:      m.From,
			From:    r.id,
			Term:    r.Term,
			Reject:  true,
		})
		return
	}
	lastIdx := r.RaftLog.LastIndex()
	lastTerm, _ := r.RaftLog.Term(lastIdx)
	if m.LogTerm < lastTerm || (m.LogTerm == lastTerm && m.Index < lastIdx) {
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgRequestVoteResponse,
			To:      m.From,
			From:    r.id,
			Term:    r.Term,
			Reject:  true,
		})
		return
	}
	r.Vote = m.From
	r.electionElapsed = 0
	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgRequestVoteResponse,
		To:      m.From,
		From:    r.id,
		Term:    r.Term,
		Reject:  false,
	})
}

// handleAppendEntries 处理追加日志 RPC 请求。
func (r *Raft) handleAppendEntries(m pb.Message) {
	// Your Code Here (2A).
	if m.Term < r.Term {
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgAppendResponse,
			To:      m.From,
			From:    r.id,
			Term:    r.Term,
			Reject:  true,
		})
		return
	}

	if r.State == StateCandidate {
		r.becomeFollower(m.Term, m.From)
	}

	r.electionElapsed = 0
	r.Lead = m.From

	lastIdx := r.RaftLog.LastIndex()
	if m.Index > lastIdx {
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgAppendResponse,
			To:      m.From,
			From:    r.id,
			Term:    r.Term,
			Reject:  true,
			Index:   lastIdx,
		})
		return
	}

	prevTerm, err := r.RaftLog.Term(m.Index)
	if err != nil || prevTerm != m.LogTerm {
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgAppendResponse,
			To:      m.From,
			From:    r.id,
			Term:    r.Term,
			Reject:  true,
		})
		return
	}

	firstIdx := r.RaftLog.entries[0].Index
	lastMatched := m.Index
	for i, ent := range m.Entries {
		if ent.Index > r.RaftLog.LastIndex() {
			for _, e := range m.Entries[i:] {
				r.RaftLog.entries = append(r.RaftLog.entries, pb.Entry{
					EntryType: e.EntryType,
					Term:      e.Term,
					Index:     e.Index,
					Data:      e.Data,
				})
			}
			lastMatched = m.Entries[len(m.Entries)-1].Index
			break
		}
		existingTerm, err := r.RaftLog.Term(ent.Index)
		if err != nil || existingTerm != ent.Term {
			keepIdx := ent.Index - firstIdx
			r.RaftLog.entries = r.RaftLog.entries[:keepIdx]
			if ent.Index-1 < r.RaftLog.stabled {
				r.RaftLog.stabled = ent.Index - 1
			}
			for _, e := range m.Entries[i:] {
				r.RaftLog.entries = append(r.RaftLog.entries, pb.Entry{
					EntryType: e.EntryType,
					Term:      e.Term,
					Index:     e.Index,
					Data:      e.Data,
				})
			}
			lastMatched = m.Entries[len(m.Entries)-1].Index
			break
		}
		lastMatched = ent.Index
	}

	if m.Commit > r.RaftLog.committed {
		r.RaftLog.committed = min(m.Commit, lastMatched)
	}

	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgAppendResponse,
		To:      m.From,
		From:    r.id,
		Term:    r.Term,
		Index:   r.RaftLog.LastIndex(),
		Reject:  false,
	})
}

// handleHeartbeat 处理心跳 RPC 请求。
func (r *Raft) handleHeartbeat(m pb.Message) {
	// Your Code Here (2A).
	if m.Term < r.Term {
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgHeartbeatResponse,
			To:      m.From,
			From:    r.id,
			Term:    r.Term,
			Reject:  true,
		})
		return
	}

	if r.State == StateCandidate {
		r.becomeFollower(m.Term, m.From)
	}

	r.electionElapsed = 0
	r.Lead = m.From

	if m.Index <= r.RaftLog.LastIndex() {
		prevTerm, err := r.RaftLog.Term(m.Index)
		if err == nil && prevTerm == m.LogTerm {
			if m.Commit > r.RaftLog.committed {
				r.RaftLog.committed = min(m.Commit, m.Index+uint64(len(m.Entries)))
			}
		}
	}

	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgHeartbeatResponse,
		To:      m.From,
		From:    r.id,
		Term:    r.Term,
	})
}

// handleSnapshot handle Snapshot RPC request
func (r *Raft) handleSnapshot(m pb.Message) {
	// Your Code Here (2C).
}

// addNode add a new node to raft group
func (r *Raft) addNode(id uint64) {
	// Your Code Here (3A).
}

// removeNode remove a node from raft group
func (r *Raft) removeNode(id uint64) {
	// Your Code Here (3A).
}

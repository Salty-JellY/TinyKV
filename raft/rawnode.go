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

	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

// ErrStepLocalMsg 在尝试处理本地 Raft 消息时返回
var ErrStepLocalMsg = errors.New("raft: cannot step raft local message")

// ErrStepPeerNotFound 在尝试处理响应消息但 raft.Prs 中找不到对应节点时返回
var ErrStepPeerNotFound = errors.New("raft: cannot step as peer not found")

// SoftState 提供易失性状态，不需要持久化到 WAL
type SoftState struct {
	Lead      uint64   // 当前 Leader 的 ID
	RaftState StateType // 当前节点的角色
}

// Ready 封装了可以读取、持久化到稳定存储、提交或发送给其他节点的条目和消息。
// Ready 中的所有字段都是只读的。
type Ready struct {
	// 当前节点的易失性状态
	// 如果没有更新，SoftState 为 nil
	// SoftState 不是必须消费或存储的
	*SoftState

	// 当前节点的状态，需要在发送消息之前保存到稳定存储
	// 如果没有更新，HardState 等于空状态
	pb.HardState

	// Entries 指定需要在发送消息之前保存到稳定存储的日志条目
	Entries []pb.Entry

	// Snapshot 指定需要保存到稳定存储的快照
	Snapshot pb.Snapshot

	// CommittedEntries 指定需要提交到状态机的条目
	// 这些条目此前已经被提交到稳定存储
	CommittedEntries []pb.Entry

	// Messages 指定在 Entries 提交到稳定存储之后需要发送的消息
	// 如果其中包含 MessageType_MsgSnapshot 消息，上层应用必须在快照接收完成或失败后
	// 通过调用 ReportSnapshot 通知 Raft
	Messages []pb.Message
}

// RawNode 是 Raft 的包装层
type RawNode struct {
	Raft *Raft
	// Your Data Here (2A).
	prevSoftState *SoftState    // 上一次的软状态，用于检测变化
	prevHardState pb.HardState  // 上一次的硬状态，用于检测变化
}

// NewRawNode 根据给定配置和 Raft 节点列表创建一个新的 RawNode
func NewRawNode(config *Config) (*RawNode, error) {
	// Your Code Here (2A).
	r := newRaft(config)
	rn := &RawNode{
		Raft:          r,
		prevSoftState: &SoftState{Lead: r.Lead, RaftState: r.State},
		prevHardState: pb.HardState{Term: r.Term, Vote: r.Vote, Commit: r.RaftLog.committed},
	}
	return rn, nil
}

// Tick 将内部逻辑时钟推进一个 Tick
func (rn *RawNode) Tick() {
	rn.Raft.tick()
}

// Campaign 使此 RawNode 转换为候选人状态
func (rn *RawNode) Campaign() error {
	return rn.Raft.Step(pb.Message{
		MsgType: pb.MessageType_MsgHup,
	})
}

// Propose 提议将数据追加到 Raft 日志中
func (rn *RawNode) Propose(data []byte) error {
	ent := pb.Entry{Data: data}
	return rn.Raft.Step(pb.Message{
		MsgType: pb.MessageType_MsgPropose,
		From:    rn.Raft.id,
		Entries: []*pb.Entry{&ent}})
}

// ProposeConfChange 提议一个配置变更
func (rn *RawNode) ProposeConfChange(cc pb.ConfChange) error {
	data, err := cc.Marshal()
	if err != nil {
		return err
	}
	ent := pb.Entry{EntryType: pb.EntryType_EntryConfChange, Data: data}
	return rn.Raft.Step(pb.Message{
		MsgType: pb.MessageType_MsgPropose,
		Entries: []*pb.Entry{&ent},
	})
}

// ApplyConfChange 将配置变更应用到本地节点
func (rn *RawNode) ApplyConfChange(cc pb.ConfChange) *pb.ConfState {
	if cc.NodeId == None {
		return &pb.ConfState{Nodes: nodes(rn.Raft)}
	}
	switch cc.ChangeType {
	case pb.ConfChangeType_AddNode:
		rn.Raft.addNode(cc.NodeId)
	case pb.ConfChangeType_RemoveNode:
		rn.Raft.removeNode(cc.NodeId)
	default:
		panic("unexpected conf type")
	}
	return &pb.ConfState{Nodes: nodes(rn.Raft)}
}

// Step 使用给定消息推进状态机
func (rn *RawNode) Step(m pb.Message) error {
	// 忽略通过网络接收的意外本地消息
	if IsLocalMsg(m.MsgType) {
		return ErrStepLocalMsg
	}
	if pr := rn.Raft.Prs[m.From]; pr != nil || !IsResponseMsg(m.MsgType) {
		return rn.Raft.Step(m)
	}
	return ErrStepPeerNotFound
}

// Ready 返回此 RawNode 当前时间点的状态
func (rn *RawNode) Ready() Ready {
	// Your Code Here (2A).
	rd := Ready{
		Entries:          rn.Raft.RaftLog.unstableEntries(),
		CommittedEntries: rn.Raft.RaftLog.nextEnts(),
		Messages:         rn.Raft.msgs,
	}

	// 检查软状态是否发生变化（Leader 或角色改变）
	ss := &SoftState{Lead: rn.Raft.Lead, RaftState: rn.Raft.State}
	if rn.prevSoftState == nil || ss.Lead != rn.prevSoftState.Lead || ss.RaftState != rn.prevSoftState.RaftState {
		rd.SoftState = ss
	}

	// 检查硬状态是否发生变化（Term、Vote、Commit 改变）
	hs := pb.HardState{Term: rn.Raft.Term, Vote: rn.Raft.Vote, Commit: rn.Raft.RaftLog.committed}
	if !isHardStateEqual(hs, rn.prevHardState) {
		rd.HardState = hs
	}

	// 检查是否有待应用的快照
	if rn.Raft.RaftLog.pendingSnapshot != nil {
		rd.Snapshot = *rn.Raft.RaftLog.pendingSnapshot
	}

	return rd
}

// HasReady 用于 RawNode 的使用者检查是否有待处理的 Ready
func (rn *RawNode) HasReady() bool {
	// Your Code Here (2A).
	ss := &SoftState{Lead: rn.Raft.Lead, RaftState: rn.Raft.State}
	if rn.prevSoftState == nil || ss.Lead != rn.prevSoftState.Lead || ss.RaftState != rn.prevSoftState.RaftState {
		return true
	}
	hs := pb.HardState{Term: rn.Raft.Term, Vote: rn.Raft.Vote, Commit: rn.Raft.RaftLog.committed}
	if !isHardStateEqual(hs, rn.prevHardState) {
		return true
	}
	if len(rn.Raft.RaftLog.unstableEntries()) > 0 {
		return true
	}
	if len(rn.Raft.RaftLog.nextEnts()) > 0 {
		return true
	}
	if rn.Raft.RaftLog.pendingSnapshot != nil {
		return true
	}
	if len(rn.Raft.msgs) > 0 {
		return true
	}
	return false
}

// Advance 通知 RawNode 上层应用已经应用并保存了上一次 Ready 结果的进度
func (rn *RawNode) Advance(rd Ready) {
	// Your Code Here (2A).
	// 更新已持久化的日志索引
	if len(rd.Entries) > 0 {
		lastIdx := rd.Entries[len(rd.Entries)-1].Index
		rn.Raft.RaftLog.stabled = lastIdx
	}
	// 更新已应用到状态机的日志索引
	if len(rd.CommittedEntries) > 0 {
		lastIdx := rd.CommittedEntries[len(rd.CommittedEntries)-1].Index
		rn.Raft.RaftLog.applied = lastIdx
	}
	// 记录本次的软状态和硬状态，用于下次 Ready 时判断变化
	if rd.SoftState != nil {
		rn.prevSoftState = rd.SoftState
	}
	if !IsEmptyHardState(rd.HardState) {
		rn.prevHardState = rd.HardState
	}
	// 清理已处理的快照
	if !IsEmptySnap(&rd.Snapshot) {
		rn.Raft.RaftLog.pendingSnapshot = nil
	}
	// 清空已发送的消息
	rn.Raft.msgs = nil
}

// GetProgress 如果本节点是 Leader，返回本节点及其各节点的复制进度
func (rn *RawNode) GetProgress() map[uint64]Progress {
	prs := make(map[uint64]Progress)
	if rn.Raft.State == StateLeader {
		for id, p := range rn.Raft.Prs {
			prs[id] = *p
		}
	}
	return prs
}

// TransferLeader 尝试将领导权转移给指定的接收方
func (rn *RawNode) TransferLeader(transferee uint64) {
	_ = rn.Raft.Step(pb.Message{MsgType: pb.MessageType_MsgTransferLeader, From: transferee})
}

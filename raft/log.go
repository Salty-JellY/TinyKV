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

import pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"

// RaftLog 管理日志条目，结构如下：
//
//  snapshot/first.....applied....committed....stabled.....last
//  --------|------------------------------------------------|
//                            日志条目
//
// 为简化实现，RaftLog 管理所有未被压缩的日志条目
type RaftLog struct {
	// storage 包含自上次快照以来的所有持久化条目
	storage Storage

	// committed 是已知在多数节点上已持久化的最高日志位置
	committed uint64

	// applied 是已被指示应用到状态机的最高日志位置
	// 不变式：applied <= committed
	applied uint64

	// 索引 <= stabled 的日志条目已持久化到 storage
	// 用于记录尚未被 storage 持久化的日志
	// 每次处理 Ready 时，未持久化的日志会被包含在内
	stabled uint64

	// 所有尚未被压缩的条目
	entries []pb.Entry

	// 待处理的非稳定快照（如果有）
	// (在 2C 中使用)
	pendingSnapshot *pb.Snapshot

	// Your Data Here (2A).
}

// newLog 使用给定的 storage 创建日志。
// 将日志恢复到刚刚提交并应用了最新快照的状态。
func newLog(storage Storage) *RaftLog {
	// Your Code Here (2A).
	firstIndex, err := storage.FirstIndex()
	if err != nil {
		panic(err)
	}
	lastIndex, err := storage.LastIndex()
	if err != nil {
		panic(err)
	}
	hs, _, err := storage.InitialState()
	if err != nil {
		panic(err)
	}

	log := &RaftLog{
		storage:   storage,
		committed: hs.Commit,
		applied:   firstIndex - 1,
		stabled:   lastIndex,
	}

	if lastIndex >= firstIndex {
		entries, err := storage.Entries(firstIndex, lastIndex+1)
		if err != nil {
			panic(err)
		}
		log.entries = entries
	}

	// 确保 entries[0] 始终是哨兵条目（索引为 firstIndex-1）
	sentinelIndex := firstIndex - 1
	sentinelTerm, err := storage.Term(sentinelIndex)
	if err != nil {
		sentinelTerm = 0
	}
	if len(log.entries) == 0 || log.entries[0].Index != sentinelIndex {
		log.entries = append([]pb.Entry{{Index: sentinelIndex, Term: sentinelTerm}}, log.entries...)
	}

	return log
}

// maybeCompact 在适当的时候压缩日志条目，
// 防止日志条目在内存中无限增长
func (l *RaftLog) maybeCompact() {
	// Your Code Here (2C).
}

// allEntries 返回所有未被压缩的条目
// 注意：不包含哨兵条目
// 注意：这是你需要实现的测试桩函数之一
func (l *RaftLog) allEntries() []pb.Entry {
	// Your Code Here (2A).
	if len(l.entries) <= 1 {
		return []pb.Entry{}
	}
	return l.entries[1:]
}

// unstableEntries 返回所有尚未持久化的条目
func (l *RaftLog) unstableEntries() []pb.Entry {
	// Your Code Here (2A).
	if len(l.entries) <= 1 {
		return []pb.Entry{}
	}
	firstIdx := l.entries[0].Index
	offset := l.stabled + 1 - firstIdx
	if offset >= uint64(len(l.entries)) {
		return []pb.Entry{}
	}
	return l.entries[offset:]
}

// nextEnts 返回所有已提交但尚未应用的条目
func (l *RaftLog) nextEnts() (ents []pb.Entry) {
	// Your Code Here (2A).
	if len(l.entries) <= 1 {
		return []pb.Entry{}
	}
	firstIdx := l.entries[0].Index
	offset := l.applied + 1 - firstIdx
	limit := l.committed + 1 - firstIdx
	if offset >= uint64(len(l.entries)) {
		return []pb.Entry{}
	}
	if limit > uint64(len(l.entries)) {
		limit = uint64(len(l.entries))
	}
		if offset > limit {
			return []pb.Entry{}
		}
	return l.entries[offset:limit]
}

// LastIndex 返回日志条目的最后索引
func (l *RaftLog) LastIndex() uint64 {
	// Your Code Here (2A).
	return l.entries[len(l.entries)-1].Index
}

// Term 返回给定索引处日志条目的任期号
func (l *RaftLog) Term(i uint64) (uint64, error) {
	// Your Code Here (2A).
	dummyIndex := l.entries[0].Index
	if i < dummyIndex {
		return 0, ErrCompacted
	}
	offset := i - dummyIndex
	if offset >= uint64(len(l.entries)) {
		return 0, ErrUnavailable
	}
	return l.entries[offset].Term, nil
}

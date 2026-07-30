package raft

import (
	"testing"
	pb "github.com/pingcap-incubator/tinykv/proto/pkg/eraftpb"
)

func TestDebugDueling(t *testing.T) {
	a := newTestRaft(1, []uint64{1, 2, 3}, 10, 1, NewMemoryStorage())
	b := newTestRaft(2, []uint64{1, 2, 3}, 10, 1, NewMemoryStorage())
	c := newTestRaft(3, []uint64{1, 2, 3}, 10, 1, NewMemoryStorage())

	nt := newNetwork(a, b, c)
	nt.cut(1, 3)
	nt.send(pb.Message{From: 1, To: 1, MsgType: pb.MessageType_MsgHup})
	nt.send(pb.Message{From: 3, To: 3, MsgType: pb.MessageType_MsgHup})
	nt.recover()

	// Manually step through c's re-campaign
	t.Logf("Before: c.state=%v term=%d lead=%d prs=%v", c.State, c.Term, c.Lead, len(c.Prs))
	
	c.Step(pb.Message{From: 3, To: 3, MsgType: pb.MessageType_MsgHup})
	t.Logf("After Step(MsgHup): c.state=%v term=%d", c.State, c.Term)
	msgs := c.readMessages()
	t.Logf("  generated %d msgs", len(msgs))
	for _, m := range msgs {
		t.Logf("  msg: type=%v to=%d term=%d logTerm=%d index=%d", m.MsgType, m.To, m.Term, m.LogTerm, m.Index)
	}

	// Send to a and b
	for _, m := range msgs {
		target := nt.peers[m.To].(*Raft)
		target.Step(m)
		resps := target.readMessages()
		for _, r := range resps {
			t.Logf("  response from %d: type=%v reject=%v term=%d", m.To, r.MsgType, r.Reject, r.Term)
			c.Step(r)
		}
	}
	t.Logf("Final: c.state=%v term=%d", c.State, c.Term)
}

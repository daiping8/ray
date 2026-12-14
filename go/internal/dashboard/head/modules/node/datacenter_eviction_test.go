// Copyright 2025 The Ray Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package node

import (
	"encoding/hex"
	"testing"

	"github.com/ray-project/ray/go/proto"
)

func TestDeadNodeEviction(t *testing.T) {
	ds := NewDataSource(nil, nil, nil, nil)
	ds.maxDeadNodes = 2

	mk := func(b byte, st proto.GcsNodeInfo_GcsNodeState) (string, *proto.GcsNodeInfo) {
		id := []byte{b}
		return hex.EncodeToString(id), &proto.GcsNodeInfo{NodeId: id, State: st}
	}
	alive, aliveNode := mk(0xff, proto.GcsNodeInfo_ALIVE)
	ds.recordNodeLocked(alive, aliveNode)
	var ids []string
	for b := byte(1); b <= 3; b++ {
		id, n := mk(b, proto.GcsNodeInfo_ALIVE)
		ds.recordNodeLocked(id, n)
		ds.stats[id] = map[string]interface{}{}
		_, dead := mk(b, proto.GcsNodeInfo_DEAD)
		ds.recordNodeLocked(id, dead)
		// A repeated DEAD update must not enqueue the node twice.
		ds.recordNodeLocked(id, dead)
		ids = append(ids, id)
	}
	if _, ok := ds.nodes[ids[0]]; ok {
		t.Fatalf("oldest dead node %s should have been evicted", ids[0])
	}
	if _, ok := ds.stats[ids[0]]; ok {
		t.Fatalf("stats of evicted node should be dropped")
	}
	for _, id := range ids[1:] {
		if _, ok := ds.nodes[id]; !ok {
			t.Fatalf("dead node %s should still be cached", id)
		}
	}
	if _, ok := ds.nodes[alive]; !ok {
		t.Fatal("alive node must never be evicted")
	}
}

func TestDestroyedActorEviction(t *testing.T) {
	ds := NewDataSource(nil, nil, nil, nil)
	ds.maxDestroyedActors = 2

	live := &proto.ActorTableData{ActorId: []byte{0xff}, State: proto.ActorTableData_ALIVE}
	ds.applyActorUpdate(live)
	for b := byte(1); b <= 4; b++ {
		id := []byte{b}
		ds.applyActorUpdate(&proto.ActorTableData{ActorId: id, State: proto.ActorTableData_ALIVE})
		ds.applyActorUpdate(&proto.ActorTableData{ActorId: id, State: proto.ActorTableData_DEAD})
		ds.applyActorUpdate(&proto.ActorTableData{ActorId: id, State: proto.ActorTableData_DEAD})
	}
	if got := len(ds.actors); got != 3 {
		t.Fatalf("cached actors = %d, want 3 (1 alive + 2 newest destroyed)", got)
	}
	for _, b := range []byte{1, 2} {
		if _, ok := ds.actors[hex.EncodeToString([]byte{b})]; ok {
			t.Fatalf("destroyed actor %d should have been evicted", b)
		}
	}
	if _, ok := ds.actors[hex.EncodeToString(live.ActorId)]; !ok {
		t.Fatal("alive actor must never be evicted")
	}
}

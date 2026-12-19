package kcp

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"
)

func fecTestGroup(t testing.TB, enc *fecEncoder) []fecPacket {
	t.Helper()
	enc.tsLatestPacket = time.Now().UnixMilli()
	packets := make([]fecPacket, 0, enc.shardSize)
	for i := 0; i < enc.dataShards; i++ {
		p := bytes.Repeat([]byte{byte(i + 1)}, 95+i%13*108)
		parity := enc.encode(p, ^uint32(0))
		packets = append(packets, p)
		for _, q := range parity {
			packets = append(packets, bytes.Clone(q))
		}
	}
	if len(packets) != enc.shardSize {
		t.Fatalf("got %d shards, want %d", len(packets), enc.shardSize)
	}
	return packets
}

func TestFECCompletedGroupIsNotDecodedAgain(t *testing.T) {
	for _, pair := range [][2]int{{1, 1}, {2, 2}, {2, 4}, {10, 3}, {1, 255}} {
		ds, ps := pair[0], pair[1]
		packets := fecTestGroup(t, newFECEncoder(ds, ps, 0))
		dec := newFECDecoder(ds, ps)
		before := DefaultSnmp.Copy()
		n := 0
		for _, p := range packets {
			for _, r := range dec.decode(p) {
				n++
				defaultBufferPool.Put(r)
			}
		}
		after := DefaultSnmp.Copy()
		if n != 0 || after.FECRecovered != before.FECRecovered || after.FECParityShards-before.FECParityShards != uint64(ps) {
			t.Errorf("%d+%d: intact group caused %d extra recoveries, parity count %d", ds, ps, n, after.FECParityShards-before.FECParityShards)
		}
		for _, p := range packets {
			for _, r := range dec.decode(p) {
				n++
				defaultBufferPool.Put(r)
			}
		}
		after = DefaultSnmp.Copy()
		if n != 0 || after.FECFullShardSet-before.FECFullShardSet != 1 || after.FECParityShards-before.FECParityShards != uint64(ps) {
			t.Errorf("%d+%d: duplicate group reprocessed, recovered=%d full=%d parity=%d", ds, ps, n, after.FECFullShardSet-before.FECFullShardSet, after.FECParityShards-before.FECParityShards)
		}
	}
}

func TestFECReorderAndLateOriginal(t *testing.T) {
	for _, pair := range [][2]int{{2, 2}, {10, 3}, {31, 5}, {250, 6}} {
		ds, ps := pair[0], pair[1]
		enc := newFECEncoder(ds, ps, 0)
		dec := newFECDecoder(ds, ps)
		packets := fecTestGroup(t, enc)
		next := fecTestGroup(t, enc)
		// Two missing shards. Interleave a new block, a duplicated data or
		// parity shard, then the original data after successful recovery.
		feed := []fecPacket{next[0], packets[ds], packets[ds]}
		for i := ds - 1; i >= 2; i-- {
			feed = append(feed, packets[i])
		}
		feed = append(feed, packets[ds+1])
		feed = append(feed, packets...)
		feed = append(feed, next[1:]...)
		recovered := 0
		for _, p := range feed {
			for _, r := range dec.decode(p) {
				if recovered >= 2 {
					t.Fatalf("%d+%d: repeated recovery", ds, ps)
				}
				n := int(binary.LittleEndian.Uint16(r))
				if n > len(r) || !bytes.Equal(r[:n], packets[recovered].data()) {
					t.Fatal("recovered data mismatch")
				}
				recovered++
				defaultBufferPool.Put(r)
			}
		}
		if recovered != 2 {
			t.Fatalf("got %d recovered data shards", recovered)
		}
	}
}

func TestFECWindowAcrossWrap(t *testing.T) {
	for _, pair := range [][2]int{{2, 2}, {10, 3}, {63, 1}, {128, 128}} {
		ds, ps := pair[0], pair[1]
		enc, dec := newFECEncoder(ds, ps, 0), newFECDecoder(ds, ps)
		enc.next = enc.paws - uint32(enc.shardSize)
		last := fecTestGroup(t, enc)
		for _, p := range last[1:ds] {
			dec.decode(p)
		}
		for i := 0; i < maxShardSets; i++ {
			packets := fecTestGroup(t, enc)
			if packets[0].seqid() != uint32(i*enc.shardSize) {
				t.Fatal("unexpected FEC wrap")
			}
			dec.decode(packets[0])
		}
		// The last pre-wrap group is still in the receive window.
		got := dec.decode(last[ds])
		if len(got) != 1 || !bytes.HasPrefix(got[0], last[0].data()) {
			t.Fatalf("%d+%d: failed to recover across wrap", ds, ps)
		}
		defaultBufferPool.Put(got[0])
		dec.decode(fecTestGroup(t, enc)[0])
		for _, p := range last {
			if len(dec.decode(p)) != 0 {
				t.Fatal("recovered an expired group")
			}
		}
		if len(dec.shardSet) != maxShardSets+1 || dec.newestShardId != maxShardSets {
			t.Fatal("late packets moved the receive window")
		}
	}
}

func TestFECAutoTuneToMaximumGroup(t *testing.T) {
	enc := newFECEncoder(2, 254, 0)
	dec := newFECDecoder(10, 3)
	for i := 0; i < 3; i++ {
		for _, p := range fecTestGroup(t, enc) {
			for _, r := range dec.decode(p) {
				defaultBufferPool.Put(r)
			}
		}
	}
	if dec.shouldTune || dec.dataShards != 2 || dec.parityShards != 254 {
		t.Fatalf("auto-tune stuck at %d+%d", dec.dataShards, dec.parityShards)
	}
	packets := fecTestGroup(t, enc)
	dec.decode(packets[1])
	got := dec.decode(packets[255])
	if len(got) != 1 || !bytes.HasPrefix(got[0], packets[0].data()) {
		t.Fatal("last parity shard did not restore first data shard")
	}
	defaultBufferPool.Put(got[0])
}

func BenchmarkFECReceive10x3(b *testing.B) {
	for _, loss := range []bool{false, true} {
		name := "intact"
		if loss {
			name = "one_loss"
		}
		b.Run(name, func(b *testing.B) {
			enc, dec := newFECEncoder(10, 3, 0), newFECDecoder(10, 3)
			packets := fecTestGroup(b, enc)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j, p := range packets {
					if loss && j == 2 {
						continue
					}
					binary.LittleEndian.PutUint32(p, uint32(13*i+j))
					for _, r := range dec.decode(p) {
						defaultBufferPool.Put(r)
					}
				}
			}
		})
	}
}

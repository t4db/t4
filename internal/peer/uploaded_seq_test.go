package peer

import "testing"

// UploadedSeq rides after the value, where older peers stop reading, and
// only when set: entries keep their size, and either side can be older.
func TestUploadedSeqWire(t *testing.T) {
	hb := &WalEntryMsg{Heartbeat: true, Term: 7, UploadedSeq: 12345}
	b, err := marshalWalEntryMsg(hb)
	if err != nil {
		t.Fatal(err)
	}
	var got WalEntryMsg
	if err := unmarshalWalEntryMsg(b, &got); err != nil {
		t.Fatal(err)
	}
	if !got.Heartbeat || got.Term != 7 || got.UploadedSeq != 12345 {
		t.Errorf("heartbeat round trip: %+v", got)
	}
	// What an older peer sends: no trailing field.
	var old WalEntryMsg
	if err := unmarshalWalEntryMsg(b[:walEntryMsgFixedSize], &old); err != nil || old.UploadedSeq != 0 || !old.Heartbeat {
		t.Errorf("message without the field: %+v %v", old, err)
	}
	e := &WalEntryMsg{Revision: 3, Key: "k", Value: []byte("v")}
	if b, _ := marshalWalEntryMsg(e); len(b) != walEntryMsgFixedSize+2 {
		t.Errorf("entry without UploadedSeq is %d bytes, want %d", len(b), walEntryMsgFixedSize+2)
	}
}

// Sent and AckMsg.Promise are trailing too: an older peer reads what it
// knows and ignores the rest.
func TestPromiseWire(t *testing.T) {
	hb := &WalEntryMsg{Heartbeat: true, Term: 7, Sent: 999}
	b, err := marshalWalEntryMsg(hb)
	if err != nil {
		t.Fatal(err)
	}
	var got WalEntryMsg
	if err := unmarshalWalEntryMsg(b, &got); err != nil || got.Sent != 999 || got.UploadedSeq != 0 {
		t.Errorf("stamped heartbeat round trip: %+v %v", got, err)
	}
	var old WalEntryMsg // a peer that knows UploadedSeq but not Sent
	if err := unmarshalWalEntryMsg(b[:len(b)-8], &old); err != nil || old.Sent != 0 || !old.Heartbeat {
		t.Errorf("message without Sent: %+v %v", old, err)
	}

	var c Codec
	ab, err := c.Marshal(&AckMsg{Revision: 5, Promise: 999})
	if err != nil {
		t.Fatal(err)
	}
	var ack AckMsg
	if err := c.Unmarshal(ab, &ack); err != nil || ack.Revision != 5 || ack.Promise != 999 {
		t.Errorf("ack round trip: %+v %v", ack, err)
	}
	if err := c.Unmarshal(ab[:8], &ack); err != nil || ack.Revision != 5 {
		t.Errorf("ack read as an older leader would: %+v %v", ack, err)
	}
	if b, _ := c.Marshal(&AckMsg{Revision: 5}); len(b) != 8 {
		t.Errorf("ack without a promise is %d bytes, want 8", len(b))
	}
}

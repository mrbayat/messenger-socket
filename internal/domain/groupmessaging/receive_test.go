package groupmessaging

import (
	"encoding/base64"
	"testing"
)

func TestFanoutTargets_EmptyOrBlank(t *testing.T) {
	t.Parallel()
	cases := [][]string{nil, {}, {""}, {"", ""}}
	for _, in := range cases {
		if got := FanoutTargets(in); got != nil {
			t.Fatalf("FanoutTargets(%#v) = %#v, want nil", in, got)
		}
	}
}

func TestFanoutTargets_KeepsOrderDropsBlank(t *testing.T) {
	t.Parallel()
	got := FanoutTargets([]string{"a", "", "b", "", "c"})
	want := []string{"a", "b", "c"}
	if len(got) != len(want) {
		t.Fatalf("len=%d want %d (%#v)", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %#v want %#v", got, want)
		}
	}
}

func TestToReceiveData(t *testing.T) {
	t.Parallel()
	ct := []byte{0x01, 0x02, 0xff}
	ack := SendResponse{
		MessageID: "msg-1",
		SentAtMs:  42,
		Epoch:     7,
		UserIDs:   []string{"should-not-appear"},
		Revision:  0,
	}
	got := ToReceiveData("g1", "u1", "d1", ct, MessageTypeBody, ack)
	if got.GroupID != "g1" || got.MessageID != "msg-1" || got.SentAtMs != 42 || got.Epoch != 7 || got.Revision != 0 {
		t.Fatalf("ack fields: %#v", got)
	}
	if got.SenderUserID != "u1" || got.SenderDeviceID != "d1" {
		t.Fatalf("sender: %#v", got)
	}
	if got.MessageType != MessageTypeBody {
		t.Fatalf("messageType=%d", got.MessageType)
	}
	if got.TargetMessageID != "" {
		t.Fatalf("targetMessageId=%q", got.TargetMessageID)
	}
	wantCT := base64.StdEncoding.EncodeToString(ct)
	if got.Ciphertext != wantCT {
		t.Fatalf("ciphertext=%q want %q", got.Ciphertext, wantCT)
	}
	nilCT := ToReceiveData("g1", "u1", "d1", nil, 0, ack)
	if nilCT.Ciphertext != "" {
		t.Fatalf("nil ciphertext → %q", nilCT.Ciphertext)
	}
	if nilCT.MessageType != MessageTypeBody {
		t.Fatalf("0 messageType → %d", nilCT.MessageType)
	}
	status := ToReceiveData("g1", "u1", "d1", ct, MessageTypeStatus, ack)
	if status.MessageType != MessageTypeStatus {
		t.Fatalf("status messageType=%d", status.MessageType)
	}
}

func TestToReceiveEdit(t *testing.T) {
	t.Parallel()
	ct := []byte{0xaa, 0xbb}
	ack := EditResponse{
		MessageID:       "edit-1",
		SentAtMs:        99,
		Epoch:           3,
		TargetMessageID: "body-1",
		UserIDs:         []string{"should-not-appear"},
		Revision:        2,
	}
	got := ToReceiveEdit("g1", "u1", "d1", ct, ack)
	if got.GroupID != "g1" || got.MessageID != "edit-1" || got.SentAtMs != 99 || got.Epoch != 3 || got.Revision != 2 {
		t.Fatalf("ack fields: %#v", got)
	}
	if got.SenderUserID != "u1" || got.SenderDeviceID != "d1" {
		t.Fatalf("sender: %#v", got)
	}
	if got.MessageType != MessageTypeEdit {
		t.Fatalf("messageType=%d", got.MessageType)
	}
	if got.TargetMessageID != "body-1" {
		t.Fatalf("targetMessageId=%q", got.TargetMessageID)
	}
	wantCT := base64.StdEncoding.EncodeToString(ct)
	if got.Ciphertext != wantCT {
		t.Fatalf("ciphertext=%q want %q", got.Ciphertext, wantCT)
	}
	nilCT := ToReceiveEdit("g1", "u1", "d1", nil, ack)
	if nilCT.Ciphertext != "" {
		t.Fatalf("nil ciphertext → %q", nilCT.Ciphertext)
	}
}

func TestToReceiveDelete(t *testing.T) {
	t.Parallel()
	item := DeleteItem{
		TargetMessageID: "body-1",
		MessageID:       "del-1",
		SentAtMs:        11,
		Epoch:           2,
		Revision:        1,
	}
	got := ToReceiveDelete("g1", "u1", "d1", item)
	if got.GroupID != "g1" || got.MessageID != "del-1" || got.SentAtMs != 11 || got.Epoch != 2 || got.Revision != 1 {
		t.Fatalf("item fields: %#v", got)
	}
	if got.SenderUserID != "u1" || got.SenderDeviceID != "d1" {
		t.Fatalf("sender: %#v", got)
	}
	if got.MessageType != MessageTypeDelete {
		t.Fatalf("messageType=%d", got.MessageType)
	}
	if got.Ciphertext != "" {
		t.Fatalf("ciphertext=%q", got.Ciphertext)
	}
	if got.TargetMessageID != "body-1" {
		t.Fatalf("targetMessageId=%q", got.TargetMessageID)
	}
}

func TestToClearAckData(t *testing.T) {
	t.Parallel()
	got := ToClearAckData("g1", "d1", "cut-1", 99)
	if got.GroupID != "g1" || got.DeviceID != "d1" || got.ClearedBefore != "cut-1" || got.ClearedAtMs != 99 {
		t.Fatalf("%#v", got)
	}
}

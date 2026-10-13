package chatstatepublisher

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/messagestate"
	"socket-gateway-service/internal/domain/messaging"
)

type fakeBatch struct {
	calls [][]port.KafkaMessage
	ctxs  []context.Context
	err   error
}

func (f *fakeBatch) PublishBatch(ctx context.Context, msgs []port.KafkaMessage) error {
	cp := make([]port.KafkaMessage, len(msgs))
	for i, m := range msgs {
		cp[i] = m
		cp[i].Payload = append([]byte(nil), m.Payload...)
	}
	f.calls = append(f.calls, cp)
	f.ctxs = append(f.ctxs, ctx)
	return f.err
}

// fixedNow is not UTC, so the tests also prove the publisher converts.
var fixedNow = time.Date(2026, 10, 10, 13, 0, 0, 0, time.FixedZone("IRST", 3*3600+1800))

const fixedNowUTC = "2026-10-10T09:30:00Z"

var testAck = messagestate.CursorAck{
	UserID:   "user-1",
	DeviceID: "device-1",
	PeerID:   "peer-1",
	ChatID:   "chat-1",
	MsgID:    "msg-1",
}

var testNew = messagestate.MessageNew{
	ReceiverID: "receiver-1",
	ChatID:     "chat-1",
	MsgID:      "msg-1",
}

func newTestService(f *fakeBatch) *Service {
	s := NewService(f)
	s.now = func() time.Time { return fixedNow }
	return s
}

type decoded struct {
	ID        string         `json:"id"`
	Action    string         `json:"action"`
	Data      map[string]any `json:"data"`
	Timestamp string         `json:"timestamp"`
	Metadata  map[string]any `json:"metadata"`
}

func decode(t *testing.T, m port.KafkaMessage) decoded {
	t.Helper()
	var d decoded
	if err := json.Unmarshal(m.Payload, &d); err != nil {
		t.Fatalf("unmarshal payload %s: %v", m.Payload, err)
	}
	return d
}

func assertData(t *testing.T, label string, got map[string]any, want map[string]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s: data has %d keys %v, want exactly %d %v", label, len(got), got, len(want), want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s: data[%q] = %v, want %q", label, k, got[k], v)
		}
	}
}

func TestPublishAck_Shape(t *testing.T) {
	cases := []struct {
		name       string
		publish    func(*Service) error
		selfAction string
		peerAction string
	}{
		{
			name:       "delivered",
			publish:    func(s *Service) error { return s.PublishDelivered(context.Background(), testAck) },
			selfAction: messaging.ActionChatSelfDelivered,
			peerAction: messaging.ActionChatPeerDelivered,
		},
		{
			name:       "seen",
			publish:    func(s *Service) error { return s.PublishSeen(context.Background(), testAck) },
			selfAction: messaging.ActionChatSelfSeen,
			peerAction: messaging.ActionChatPeerSeen,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeBatch{}
			if err := tc.publish(newTestService(f)); err != nil {
				t.Fatalf("publish: %v", err)
			}
			if len(f.calls) != 1 {
				t.Fatalf("PublishBatch calls = %d, want 1", len(f.calls))
			}
			msgs := f.calls[0]
			if len(msgs) != 2 {
				t.Fatalf("messages in batch = %d, want 2", len(msgs))
			}

			self, peer := decode(t, msgs[0]), decode(t, msgs[1])

			if self.Action != tc.selfAction {
				t.Errorf("self action = %q, want %q", self.Action, tc.selfAction)
			}
			if msgs[0].AggregateID != testAck.UserID {
				t.Errorf("self key = %q, want %q", msgs[0].AggregateID, testAck.UserID)
			}
			assertData(t, "self", self.Data, map[string]string{
				"userId":   testAck.UserID,
				"chatId":   testAck.ChatID,
				"msgId":    testAck.MsgID,
				"deviceId": testAck.DeviceID,
			})

			if peer.Action != tc.peerAction {
				t.Errorf("peer action = %q, want %q", peer.Action, tc.peerAction)
			}
			if msgs[1].AggregateID != testAck.PeerID {
				t.Errorf("peer key = %q, want %q", msgs[1].AggregateID, testAck.PeerID)
			}
			assertData(t, "peer", peer.Data, map[string]string{
				"userId": testAck.PeerID,
				"chatId": testAck.ChatID,
				"msgId":  testAck.MsgID,
			})
		})
	}
}

func TestPublishSeen_SkipPeerSendsSelfOnly(t *testing.T) {
	f := &fakeBatch{}
	ack := testAck
	ack.SkipPeer = true

	if err := newTestService(f).PublishSeen(context.Background(), ack); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if len(f.calls) != 1 || len(f.calls[0]) != 1 {
		t.Fatalf("want 1 PublishBatch call with 1 message, got %v", f.calls)
	}
	self := decode(t, f.calls[0][0])
	if self.Action != messaging.ActionChatSelfSeen {
		t.Errorf("action = %q, want %q", self.Action, messaging.ActionChatSelfSeen)
	}
	if f.calls[0][0].AggregateID != testAck.UserID {
		t.Errorf("key = %q, want %q", f.calls[0][0].AggregateID, testAck.UserID)
	}
}

func TestPublishMessageNew_Shape(t *testing.T) {
	f := &fakeBatch{}
	if err := newTestService(f).PublishMessageNew(context.Background(), testNew); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if len(f.calls) != 1 {
		t.Fatalf("PublishBatch calls = %d, want 1", len(f.calls))
	}
	if len(f.calls[0]) != 1 {
		t.Fatalf("messages in batch = %d, want 1", len(f.calls[0]))
	}
	m := f.calls[0][0]
	d := decode(t, m)
	if d.Action != messaging.ActionChatMessageNew {
		t.Errorf("action = %q, want %q", d.Action, messaging.ActionChatMessageNew)
	}
	if m.AggregateID != testNew.ReceiverID {
		t.Errorf("key = %q, want %q", m.AggregateID, testNew.ReceiverID)
	}
	assertData(t, "message-new", d.Data, map[string]string{
		"userId": testNew.ReceiverID,
		"chatId": testNew.ChatID,
		"msgId":  testNew.MsgID,
	})
}

// ackBatch returns the single two-message batch of one ack.
func ackBatch(t *testing.T, f *fakeBatch) []port.KafkaMessage {
	t.Helper()
	if len(f.calls) != 1 || len(f.calls[0]) != 2 {
		t.Fatalf("want 1 PublishBatch call with 2 messages, got %d calls", len(f.calls))
	}
	return f.calls[0]
}

// publishAll runs all three methods and returns every published message.
func publishAll(t *testing.T) []port.KafkaMessage {
	t.Helper()
	f := &fakeBatch{}
	s := newTestService(f)
	ctx := context.Background()
	if err := s.PublishDelivered(ctx, testAck); err != nil {
		t.Fatalf("PublishDelivered: %v", err)
	}
	if err := s.PublishSeen(ctx, testAck); err != nil {
		t.Fatalf("PublishSeen: %v", err)
	}
	if err := s.PublishMessageNew(ctx, testNew); err != nil {
		t.Fatalf("PublishMessageNew: %v", err)
	}
	var all []port.KafkaMessage
	for _, c := range f.calls {
		all = append(all, c...)
	}
	if len(all) != 5 {
		t.Fatalf("published %d messages, want 5", len(all))
	}
	return all
}

func TestKeyEqualsDataUserID(t *testing.T) {
	for _, m := range publishAll(t) {
		d := decode(t, m)
		if m.AggregateID != d.Data["userId"] {
			t.Errorf("%s: key %q != data.userId %v", d.Action, m.AggregateID, d.Data["userId"])
		}
	}
}

func TestTopic(t *testing.T) {
	for _, m := range publishAll(t) {
		if m.Topic != messaging.TopicMessageState {
			t.Errorf("topic = %q, want %q", m.Topic, messaging.TopicMessageState)
		}
	}
}

func TestEnvelope(t *testing.T) {
	for _, m := range publishAll(t) {
		d := decode(t, m)
		if want := d.Action + ":" + d.Data["msgId"].(string); d.ID != want {
			t.Errorf("%s: id = %q, want %q", d.Action, d.ID, want)
		}
		if d.Timestamp != fixedNowUTC {
			t.Errorf("%s: timestamp = %q, want %q", d.Action, d.Timestamp, fixedNowUTC)
		}
		if d.Metadata["service"] != "socket-gateway-service" {
			t.Errorf("%s: metadata.service = %v", d.Action, d.Metadata["service"])
		}
	}

	f := &fakeBatch{}
	if err := newTestService(f).PublishSeen(context.Background(), testAck); err != nil {
		t.Fatalf("PublishSeen: %v", err)
	}
	ack := ackBatch(t, f)
	if a, b := decode(t, ack[0]).ID, decode(t, ack[1]).ID; a == b {
		t.Errorf("self and peer events share id %q", a)
	}
}

func TestGolden_SeenPeerPayload(t *testing.T) {
	const want = `{"id":"chat-peer-seen:msg-1","action":"chat-peer-seen",` +
		`"data":{"userId":"peer-1","chatId":"chat-1","msgId":"msg-1"},` +
		`"timestamp":"2026-10-10T09:30:00Z","metadata":{"service":"socket-gateway-service"}}`

	f := &fakeBatch{}
	if err := newTestService(f).PublishSeen(context.Background(), testAck); err != nil {
		t.Fatalf("PublishSeen: %v", err)
	}
	if got := string(ackBatch(t, f)[1].Payload); got != want {
		t.Errorf("peer seen payload\n got: %s\nwant: %s", got, want)
	}
}

// TestCursorEvent_EmptyDeviceIDOmitted pins the omitempty tag directly:
// the server only checks DeviceID != "", so "deviceId":"" on a peer
// event would be accepted, but the contract says the key is absent.
func TestCursorEvent_EmptyDeviceIDOmitted(t *testing.T) {
	b, err := json.Marshal(cursorEvent{UserID: "u", ChatID: "c", MsgID: "m"})
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got["deviceId"]; ok {
		t.Errorf("deviceId key present for empty DeviceID: %s", b)
	}
}

func TestInvalidInput(t *testing.T) {
	ack := func(mut func(*messagestate.CursorAck)) messagestate.CursorAck {
		a := testAck
		mut(&a)
		return a
	}
	msgNew := func(mut func(*messagestate.MessageNew)) messagestate.MessageNew {
		m := testNew
		mut(&m)
		return m
	}

	type call func(*Service) error
	delivered := func(a messagestate.CursorAck) call {
		return func(s *Service) error { return s.PublishDelivered(context.Background(), a) }
	}
	seen := func(a messagestate.CursorAck) call {
		return func(s *Service) error { return s.PublishSeen(context.Background(), a) }
	}
	newMsg := func(m messagestate.MessageNew) call {
		return func(s *Service) error { return s.PublishMessageNew(context.Background(), m) }
	}

	ackFields := []struct {
		name string
		mut  func(*messagestate.CursorAck)
	}{
		{"userId", func(a *messagestate.CursorAck) { a.UserID = "" }},
		{"deviceId", func(a *messagestate.CursorAck) { a.DeviceID = "" }},
		{"peerId", func(a *messagestate.CursorAck) { a.PeerID = "" }},
		{"chatId", func(a *messagestate.CursorAck) { a.ChatID = "" }},
		{"msgId", func(a *messagestate.CursorAck) { a.MsgID = "" }},
	}

	type tcase struct {
		name  string
		field string
		call  call
	}
	var cases []tcase
	for _, fld := range ackFields {
		cases = append(cases,
			tcase{"delivered/" + fld.name, fld.name, delivered(ack(fld.mut))},
			tcase{"seen/" + fld.name, fld.name, seen(ack(fld.mut))},
		)
	}
	cases = append(cases,
		tcase{"message-new/receiverId", "receiverId", newMsg(msgNew(func(m *messagestate.MessageNew) { m.ReceiverID = "" }))},
		tcase{"message-new/chatId", "chatId", newMsg(msgNew(func(m *messagestate.MessageNew) { m.ChatID = "" }))},
		tcase{"message-new/msgId", "msgId", newMsg(msgNew(func(m *messagestate.MessageNew) { m.MsgID = "" }))},
	)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeBatch{}
			err := tc.call(newTestService(f))
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if want := "chat-state publish: " + tc.field + " is required"; err.Error() != want {
				t.Errorf("error = %q, want %q", err, want)
			}
			if len(f.calls) != 0 {
				t.Errorf("PublishBatch calls = %d, want 0", len(f.calls))
			}
		})
	}
}

func TestKafkaError(t *testing.T) {
	sentinel := errors.New("broker down")
	cases := map[string]func(*Service) error{
		"delivered":   func(s *Service) error { return s.PublishDelivered(context.Background(), testAck) },
		"seen":        func(s *Service) error { return s.PublishSeen(context.Background(), testAck) },
		"message-new": func(s *Service) error { return s.PublishMessageNew(context.Background(), testNew) },
	}
	for name, call := range cases {
		t.Run(name, func(t *testing.T) {
			err := call(newTestService(&fakeBatch{err: sentinel}))
			if !errors.Is(err, sentinel) {
				t.Fatalf("err = %v, want wrapping %v", err, sentinel)
			}
			if want := "chat-state publish " + name + ": broker down"; err.Error() != want {
				t.Errorf("error = %q, want %q", err, want)
			}
		})
	}
}

type ctxKey struct{}

func TestContextPassthrough(t *testing.T) {
	ctx := context.WithValue(context.Background(), ctxKey{}, "trace-1")
	f := &fakeBatch{}
	s := newTestService(f)
	if err := s.PublishDelivered(ctx, testAck); err != nil {
		t.Fatal(err)
	}
	if err := s.PublishSeen(ctx, testAck); err != nil {
		t.Fatal(err)
	}
	if err := s.PublishMessageNew(ctx, testNew); err != nil {
		t.Fatal(err)
	}
	if len(f.ctxs) != 3 {
		t.Fatalf("ctx count = %d, want 3", len(f.ctxs))
	}
	for i, got := range f.ctxs {
		if got.Value(ctxKey{}) != "trace-1" {
			t.Errorf("call %d: ctx value = %v, want trace-1", i, got.Value(ctxKey{}))
		}
	}
}

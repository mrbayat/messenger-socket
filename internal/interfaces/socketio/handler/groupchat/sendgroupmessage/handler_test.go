package sendgroupmessage

import (
	"context"
	"encoding/base64"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	sendgroupmessageuc "socket-gateway-service/internal/application/usecase/sendgroupmessage"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	domainresponse "socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
)

const (
	testGrpID    = "018f0000-0000-7000-8000-000000000011"
	testClientID = "018f0000-0000-7000-8000-000000000022"
)

type stubSessions struct {
	data socketsession.UserSessionData
	ok   bool
}

func (s *stubSessions) Set(string, socketsession.UserSessionData)                  {}
func (s *stubSessions) Get(string) (socketsession.UserSessionData, bool)           { return s.data, s.ok }
func (s *stubSessions) Delete(string)                                              {}
func (s *stubSessions) UpdateTokenExpireTime(string, time.Time) bool               { return false }
func (s *stubSessions) SetActive(string, bool) (bool, bool)                        { return false, false }

type stubUC struct {
	res sendgroupmessageuc.Result
	err error
}

func (u *stubUC) Execute(context.Context, sendgroupmessageuc.Command) (sendgroupmessageuc.Result, error) {
	return u.res, u.err
}

type stubDispatch struct {
	emits  []any
	routed [][]string
}

func (d *stubDispatch) EmitLocal(_ context.Context, _ string, payload any) error {
	d.emits = append(d.emits, payload)
	return nil
}
func (d *stubDispatch) EmitLocalChecked(_ context.Context, _ string, payload any) (bool, error) {
	d.emits = append(d.emits, payload)
	return true, nil
}
func (d *stubDispatch) RouteToUser(context.Context, string, any) error { return nil }
func (d *stubDispatch) RouteToUsers(_ context.Context, users []string, _ any) error {
	d.routed = append(d.routed, users)
	return nil
}
func (d *stubDispatch) RouteToDevice(context.Context, string, string, any) error { return nil }
func (d *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubNotification struct {
	calls int
}

func (n *stubNotification) Process(context.Context, string, string, string, string, string, []string) {
	n.calls++
}

type stubErrors struct {
	accessDenied int
	badRequest   int
	internalErr  int
}

func (e *stubErrors) EmitBadRequest(context.Context, string) error         { e.badRequest++; return nil }
func (e *stubErrors) EmitInternalError(context.Context, string) error      { e.internalErr++; return nil }
func (e *stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (e *stubErrors) EmitAccessDenied(context.Context, string) error       { e.accessDenied++; return nil }
func (e *stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }

func validSendArgs() []any {
	return []any{map[string]any{
		"groupId":                   testGrpID,
		"clientMessageId":           testClientID,
		"epoch":                     1,
		"participantMobileRevision": "rev-1",
		"ciphertext":                base64.StdEncoding.EncodeToString([]byte("hello")),
	}}
}

func TestHandle_AccessDeniedEmitsAccessDeniedWithoutFanout(t *testing.T) {
	dispatch := &stubDispatch{}
	errs := &stubErrors{}
	h := NewHandler(
		&stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}},
		&stubUC{res: sendgroupmessageuc.Result{AccessDenied: true}},
		dispatch,
		&stubNotification{},
		errs,
	)

	require.NoError(t, h.handle(context.Background(), "s1", validSendArgs()))
	assert.Equal(t, 1, errs.accessDenied)
	assert.Empty(t, dispatch.emits)
	assert.Empty(t, dispatch.routed)
}

func TestHandle_NotFoundEmitsGroupNotFoundWithoutFanout(t *testing.T) {
	dispatch := &stubDispatch{}
	errs := &stubErrors{}
	h := NewHandler(
		&stubSessions{ok: true, data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"}},
		&stubUC{res: sendgroupmessageuc.Result{NotFound: true}},
		dispatch,
		&stubNotification{},
		errs,
	)

	require.NoError(t, h.handle(context.Background(), "s1", validSendArgs()))
	assert.Equal(t, 0, errs.accessDenied)
	require.Len(t, dispatch.emits, 1)
	resp, ok := dispatch.emits[0].(domainresponse.ResponsePayload[groupmessaging.GroupRef])
	require.True(t, ok)
	assert.Equal(t, event.GroupNotFound, resp.Event)
	assert.Equal(t, testGrpID, resp.Data.GroupID)
	assert.Empty(t, dispatch.routed)
}

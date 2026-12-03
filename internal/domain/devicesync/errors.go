package devicesync

import "errors"

type Reason string

const (
	ReasonAdminNotAllowed      Reason = "ADMIN_NOT_ALLOWED"
	ReasonBootstrapNotAllowed  Reason = "BOOTSTRAP_NOT_ALLOWED"
	ReasonPrimaryDeviceOffline Reason = "PRIMARY_DEVICE_OFFLINE"
	ReasonSessionNotFound      Reason = "SESSION_NOT_FOUND"
	ReasonSessionMismatch      Reason = "SESSION_MISMATCH"
	ReasonNotPrimaryDevice     Reason = "NOT_PRIMARY_DEVICE"
	ReasonSessionNotInProgress Reason = "SESSION_NOT_IN_PROGRESS"
	ReasonBatchSizeExceeded    Reason = "BATCH_SIZE_EXCEEDED"
	ReasonBatchOutOfOrder      Reason = "BATCH_OUT_OF_ORDER"
	ReasonBatchNotFound        Reason = "BATCH_NOT_FOUND"
	ReasonPayloadTooLarge      Reason = "PAYLOAD_TOO_LARGE"
)

var (
	ErrAdminNotAllowed      = errors.New("device sync: admin not allowed")
	ErrBootstrapNotAllowed  = errors.New("device sync: bootstrap not allowed")
	ErrPrimaryDeviceOffline = errors.New("device sync: primary device offline")
	ErrSessionNotFound      = errors.New("device sync: session not found")
	ErrSessionMismatch      = errors.New("device sync: session mismatch")
	ErrNotPrimaryDevice     = errors.New("device sync: not primary device")
	ErrSessionNotInProgress = errors.New("device sync: session not in progress")
	ErrBatchSizeExceeded    = errors.New("device sync: batch size exceeded")
	ErrBatchOutOfOrder      = errors.New("device sync: batch out of order")
	ErrBatchNotFound        = errors.New("device sync: batch not found")
	ErrPayloadTooLarge      = errors.New("device sync: payload too large")
)

var sentinels = map[Reason]error{
	ReasonAdminNotAllowed:      ErrAdminNotAllowed,
	ReasonBootstrapNotAllowed:  ErrBootstrapNotAllowed,
	ReasonPrimaryDeviceOffline: ErrPrimaryDeviceOffline,
	ReasonSessionNotFound:      ErrSessionNotFound,
	ReasonSessionMismatch:      ErrSessionMismatch,
	ReasonNotPrimaryDevice:     ErrNotPrimaryDevice,
	ReasonSessionNotInProgress: ErrSessionNotInProgress,
	ReasonBatchSizeExceeded:    ErrBatchSizeExceeded,
	ReasonBatchOutOfOrder:      ErrBatchOutOfOrder,
	ReasonBatchNotFound:        ErrBatchNotFound,
	ReasonPayloadTooLarge:      ErrPayloadTooLarge,
}

func SentinelFor(r Reason) error {
	return sentinels[r]
}

type FieldViolation struct {
	Field       string
	Description string
}

type ValidationError struct {
	Violations []FieldViolation
}

func (e *ValidationError) Error() string {
	return "device sync: validation failed"
}

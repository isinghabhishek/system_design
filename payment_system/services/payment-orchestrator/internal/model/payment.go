package model

import (
	"errors"
	"time"
)

// Sentinel errors — use errors.Is() to check.
var (
	ErrInvalidRequest  = errors.New("invalid request")
	ErrNotFound        = errors.New("not found")
	ErrInsufficientFunds = errors.New("insufficient funds")
	ErrFraudBlocked    = errors.New("transaction blocked by fraud rules")
	ErrDuplicateKey    = errors.New("idempotency key conflict")
	ErrAccountInactive = errors.New("account is not active")
)

// PaymentStatus represents the current state of a payment in the saga.
type PaymentStatus string

const (
	PaymentStatusInitiated     PaymentStatus = "INITIATED"
	PaymentStatusAuthorized    PaymentStatus = "AUTHORIZED"
	PaymentStatusFundsReserved PaymentStatus = "FUNDS_RESERVED"
	PaymentStatusSettling      PaymentStatus = "SETTLING"
	PaymentStatusSettled       PaymentStatus = "SETTLED"
	PaymentStatusFailed        PaymentStatus = "FAILED"
	PaymentStatusDeclined      PaymentStatus = "DECLINED"
	PaymentStatusReversed      PaymentStatus = "REVERSED"
	PaymentStatusRefunded      PaymentStatus = "REFUNDED"
)

// PaymentType distinguishes the direction and nature of a payment.
type PaymentType string

const (
	PaymentTypeTransfer  PaymentType = "TRANSFER"
	PaymentTypePayment   PaymentType = "PAYMENT"
	PaymentTypeReversal  PaymentType = "REVERSAL"
	PaymentTypeRefund    PaymentType = "REFUND"
)

// Payment is the core domain entity.
type Payment struct {
	ID               string
	IdempotencyKey   string
	Status           PaymentStatus
	Type             PaymentType
	SourceAccountID  string
	DestAccountID    string
	Amount           float64
	Currency         string
	Description      string
	ReferenceID      string   // for reversals/refunds: original payment ID
	RiskScore        float32
	FailureReason    string
	InitiatedAt      time.Time
	AuthorizedAt     *time.Time
	SettledAt        *time.Time
	FailedAt         *time.Time
}

// InitiatePaymentRequest is the input to the saga coordinator.
type InitiatePaymentRequest struct {
	IdempotencyKey  string
	SourceAccountID string
	DestAccountID   string
	Amount          float64
	Currency        string
	Description     string
	ClientIP        string
	DeviceFingerprint string
	Metadata        map[string]string
}

// ReversePaymentRequest requests a full reversal of a settled payment.
type ReversePaymentRequest struct {
	IdempotencyKey    string
	OriginalPaymentID string
	Reason            string
}

// RefundPaymentRequest requests a partial or full refund.
type RefundPaymentRequest struct {
	IdempotencyKey    string
	OriginalPaymentID string
	Amount            float64  // must be ≤ original payment amount
	Currency          string
	Reason            string
}

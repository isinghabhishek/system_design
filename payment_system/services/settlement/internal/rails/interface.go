package rails

import (
	"context"
	"time"
)

// Rail identifies a payment network.
type Rail string

const (
	RailRTP   Rail = "RTP"    // FedNow / TCH Real-Time Payments (domestic US, < 30s)
	RailACH   Rail = "ACH"    // Automated Clearing House (domestic US, T+1/T+2)
	RailSEPA  Rail = "SEPA"   // SEPA Instant (EU, < 10s)
	RailSWIFT Rail = "SWIFT"  // SWIFT GPI (international, same-day to T+2)
)

// SettlementRequest represents a batch of payments to settle over a specific rail.
type SettlementRequest struct {
	Rail              Rail
	PaymentID         string
	SourceBankCode    string
	DestBankCode      string
	Amount            string // exact decimal string
	Currency          string
	Reference         string
	InitiatedAt       time.Time
}

// SettlementResult is the response from the bank network adapter.
type SettlementResult struct {
	PaymentID      string
	NetworkRef     string // bank-assigned reference number
	Status         SettlementStatus
	SettledAt      *time.Time
	FailureReason  string
}

// SettlementStatus represents the outcome of a settlement attempt.
type SettlementStatus string

const (
	SettlementStatusPending  SettlementStatus = "PENDING"
	SettlementStatusSettled  SettlementStatus = "SETTLED"
	SettlementStatusFailed   SettlementStatus = "FAILED"
	SettlementStatusReturned SettlementStatus = "RETURNED"
)

// RailAdapter is the interface that every bank network adapter must implement.
// Adding a new payment rail means implementing this interface — no other code changes.
type RailAdapter interface {
	// Rail returns the identifier for this adapter.
	Rail() Rail

	// Submit sends a payment instruction to the bank network.
	// For synchronous rails (RTP, SEPA Instant) this returns the result immediately.
	// For async rails (ACH, SWIFT) this returns PENDING and the result arrives via callback.
	Submit(ctx context.Context, req *SettlementRequest) (*SettlementResult, error)

	// HealthCheck verifies the adapter can reach the bank network.
	HealthCheck(ctx context.Context) error
}

// Registry holds all configured rail adapters.
type Registry struct {
	adapters map[Rail]RailAdapter
}

func NewRegistry() *Registry {
	return &Registry{adapters: make(map[Rail]RailAdapter)}
}

func (r *Registry) Register(adapter RailAdapter) {
	r.adapters[adapter.Rail()] = adapter
}

func (r *Registry) Get(rail Rail) (RailAdapter, bool) {
	a, ok := r.adapters[rail]
	return a, ok
}

package rails

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
)

// ACHAdapter implements RailAdapter for the ACH (Automated Clearing House) network.
// ACH is a batch network: payments are collected into files and submitted at scheduled windows.
// Settlement typically takes T+1 or T+2 business days.
type ACHAdapter struct {
	logger      *zap.Logger
	endpoint    string // bank's ACH gateway endpoint
	companyID   string // NACHA company ID
	companyName string // NACHA company name
}

func NewACHAdapter(endpoint, companyID, companyName string, logger *zap.Logger) *ACHAdapter {
	return &ACHAdapter{
		logger:      logger,
		endpoint:    endpoint,
		companyID:   companyID,
		companyName: companyName,
	}
}

func (a *ACHAdapter) Rail() Rail { return RailACH }

// Submit queues a payment for the next ACH batch window.
// ACH does not provide immediate confirmation — the result arrives asynchronously
// via bank statement reconciliation or a callback from the originating bank.
func (a *ACHAdapter) Submit(ctx context.Context, req *SettlementRequest) (*SettlementResult, error) {
	// In a real implementation:
	// 1. Format as NACHA ACH file (94-character fixed-width records)
	// 2. Include: file header, batch header, entry detail records, batch control, file control
	// 3. Submit via SFTP or HTTPS to the originating bank's ACH gateway
	// 4. Store the network reference number for reconciliation

	a.logger.Info("ACH payment submitted",
		zap.String("payment_id", req.PaymentID),
		zap.String("amount", req.Amount),
		zap.String("currency", req.Currency),
		zap.String("dest_bank", req.DestBankCode),
	)

	// Return PENDING — ACH confirmation arrives asynchronously (T+1 or T+2)
	return &SettlementResult{
		PaymentID:  req.PaymentID,
		NetworkRef: generateNACHATraceNumber(a.companyID),
		Status:     SettlementStatusPending,
		SettledAt:  nil,
	}, nil
}

func (a *ACHAdapter) HealthCheck(ctx context.Context) error {
	// Ping the ACH gateway endpoint
	// In production: verify connectivity and auth token validity
	if a.endpoint == "" {
		return fmt.Errorf("ACH adapter: endpoint not configured")
	}
	return nil
}

// generateNACHATraceNumber generates a unique 15-digit trace number per NACHA spec.
// Format: 8-digit routing number + 7-digit sequence number
func generateNACHATraceNumber(companyID string) string {
	seq := time.Now().UnixNano() % 10_000_000 // 7 digits
	if len(companyID) >= 8 {
		return fmt.Sprintf("%s%07d", companyID[:8], seq)
	}
	return fmt.Sprintf("%08s%07d", companyID, seq)
}

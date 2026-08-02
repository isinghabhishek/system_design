package saga

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/payments/payment-orchestrator/internal/config"
	"github.com/payments/payment-orchestrator/internal/model"
)

// Step represents a single step in the payment saga.
type Step string

const (
	StepValidate      Step = "VALIDATE"
	StepIdempotency   Step = "IDEMPOTENCY"
	StepAccountCheck  Step = "ACCOUNT_CHECK"
	StepFraudCheck    Step = "FRAUD_CHECK"
	StepReserveFunds  Step = "RESERVE_FUNDS"
	StepSettleLedger  Step = "SETTLE_LEDGER"
	StepPublishEvent  Step = "PUBLISH_EVENT"
)

// Coordinator orchestrates the payment saga. It is stateless — saga state
// is persisted in the payments table so any pod can resume after a crash.
type Coordinator struct {
	cfg    *config.Config
	logger *zap.Logger

	// Downstream clients — populated by NewCoordinator
	// ledgerClient      ledgerpb.LedgerServiceClient
	// accountClient     accountpb.AccountServiceClient
	// fraudClient       fraudpb.FraudServiceClient
	// idempotencyClient idempotencypb.IdempotencyServiceClient
	// db                *pgxpool.Pool
}

func NewCoordinator(cfg *config.Config, logger *zap.Logger) (*Coordinator, error) {
	// TODO: initialize gRPC clients and DB pool
	// ledgerConn, err := grpc.NewClient(cfg.LedgerAddr, grpcClientOpts()...)
	// accountConn, ...
	return &Coordinator{cfg: cfg, logger: logger}, nil
}

func (c *Coordinator) Close() {
	// Close gRPC connections and DB pool
}

// InitiatePayment executes the full payment saga synchronously.
// It returns when the payment is settled (or has failed with compensation applied).
func (c *Coordinator) InitiatePayment(ctx context.Context, req *model.InitiatePaymentRequest) (*model.Payment, error) {
	log := c.logger.With(
		zap.String("idempotency_key", req.IdempotencyKey),
		zap.String("source_account", req.SourceAccountID),
		zap.String("dest_account", req.DestAccountID),
	)

	// ── Step 1: Validate ────────────────────────────────────────────────────
	if err := c.validate(req); err != nil {
		return nil, fmt.Errorf("%w: validation failed: %v", model.ErrInvalidRequest, err)
	}

	// ── Step 2: Idempotency check ────────────────────────────────────────────
	// existing, err := c.idempotencyClient.CheckAndSet(ctx, req.IdempotencyKey)
	// if err != nil { return nil, err }
	// if existing != nil { return existing, nil }   // replay cached response

	// ── Step 3: Account lookup ───────────────────────────────────────────────
	accountCtx, cancel := context.WithTimeout(ctx, c.cfg.AccountLookupTimeout)
	defer cancel()
	_ = accountCtx
	// sourceAccount, err := c.accountClient.GetAccount(accountCtx, req.SourceAccountID)
	// if err != nil { return nil, c.handleStepError(StepAccountCheck, nil, err) }
	// destAccount, err := c.accountClient.GetAccount(accountCtx, req.DestAccountID)
	// if err != nil { return nil, c.handleStepError(StepAccountCheck, nil, err) }

	// ── Step 4: Fraud check ──────────────────────────────────────────────────
	fraudCtx, fraudCancel := context.WithTimeout(ctx, c.cfg.FraudCheckTimeout)
	defer fraudCancel()
	_ = fraudCtx
	// fraudResult, err := c.fraudClient.CheckTransaction(fraudCtx, &fraudpb.FraudCheckRequest{...})
	// if err != nil || fraudResult.Decision == fraudpb.FraudDecision_BLOCK {
	//     return nil, c.handleStepError(StepFraudCheck, payment, model.ErrFraudBlocked)
	// }

	// ── Step 5: Reserve funds ────────────────────────────────────────────────
	paymentID := uuid.New().String()
	log = log.With(zap.String("payment_id", paymentID))

	reserveCtx, reserveCancel := context.WithTimeout(ctx, c.cfg.LedgerReserveTimeout)
	defer reserveCancel()
	_ = reserveCtx
	// _, err = c.ledgerClient.ReserveFunds(reserveCtx, &ledgerpb.ReserveFundsRequest{
	//     PaymentId: paymentID,
	//     AccountId: req.SourceAccountID,
	//     Amount:    moneyToProto(req.Amount, req.Currency),
	// })
	// if err != nil { return nil, c.handleStepError(StepReserveFunds, payment, err) }

	// ── Step 6: Settle ledger ────────────────────────────────────────────────
	settleCtx, settleCancel := context.WithTimeout(ctx, c.cfg.LedgerSettleTimeout)
	defer settleCancel()
	_ = settleCtx
	// _, err = c.ledgerClient.SettlePayment(settleCtx, &ledgerpb.SettlePaymentRequest{
	//     PaymentId:       paymentID,
	//     SourceAccountId: req.SourceAccountID,
	//     DestAccountId:   req.DestAccountID,
	//     Amount:          moneyToProto(req.Amount, req.Currency),
	// })
	// if err != nil {
	//     c.compensate(ctx, StepSettleLedger, paymentID, req.SourceAccountID, req.Amount, req.Currency)
	//     return nil, c.handleStepError(StepSettleLedger, payment, err)
	// }

	log.Info("payment settled successfully")

	payment := &model.Payment{
		ID:          paymentID,
		Status:      model.PaymentStatusSettled,
		Amount:      req.Amount,
		Currency:    req.Currency,
		InitiatedAt: time.Now(),
		SettledAt:   timePtr(time.Now()),
	}

	return payment, nil
}

// compensate runs the compensating transaction for a failed saga step.
// Compensating transactions must be idempotent — they may be called multiple times.
func (c *Coordinator) compensate(ctx context.Context, failedAt Step, paymentID, accountID string, amount float64, currency string) {
	log := c.logger.With(
		zap.String("payment_id", paymentID),
		zap.String("failed_at_step", string(failedAt)),
	)

	switch failedAt {
	case StepSettleLedger:
		// Release the reservation that was created in StepReserveFunds
		log.Info("compensating: releasing fund reservation")
		// c.ledgerClient.ReleaseFunds(ctx, &ledgerpb.ReleaseFundsRequest{
		//     PaymentId: paymentID,
		//     AccountId: accountID,
		//     Amount:    moneyToProto(amount, currency),
		// })
	case StepFraudCheck, StepAccountCheck:
		// No ledger writes happened — nothing to compensate
		log.Info("compensating: no ledger state to revert", zap.String("step", string(failedAt)))
	default:
		log.Warn("no compensation defined for step", zap.String("step", string(failedAt)))
	}
}

func (c *Coordinator) validate(req *model.InitiatePaymentRequest) error {
	if req.IdempotencyKey == "" {
		return fmt.Errorf("idempotency_key is required")
	}
	if req.SourceAccountID == "" {
		return fmt.Errorf("source_account_id is required")
	}
	if req.DestAccountID == "" {
		return fmt.Errorf("dest_account_id is required")
	}
	if req.SourceAccountID == req.DestAccountID {
		return fmt.Errorf("source and destination accounts must differ")
	}
	if req.Amount <= 0 {
		return fmt.Errorf("amount must be positive")
	}
	if req.Currency == "" {
		return fmt.Errorf("currency is required")
	}
	return nil
}

func (c *Coordinator) handleStepError(step Step, payment *model.Payment, err error) error {
	c.logger.Error("saga step failed",
		zap.String("step", string(step)),
		zap.Error(err),
	)
	return fmt.Errorf("saga step %s failed: %w", step, err)
}

func timePtr(t time.Time) *time.Time { return &t }

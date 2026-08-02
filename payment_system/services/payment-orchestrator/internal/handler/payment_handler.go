package handler

import (
	"context"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/payments/payment-orchestrator/internal/model"
	"github.com/payments/payment-orchestrator/internal/saga"
)

// PaymentHandler implements the gRPC PaymentService.
// It translates proto requests into domain model requests and delegates to the saga coordinator.
type PaymentHandler struct {
	coordinator *saga.Coordinator
	logger      *zap.Logger
	// pb.UnimplementedPaymentServiceServer  // embed after proto-gen
}

func NewPaymentHandler(coordinator *saga.Coordinator, logger *zap.Logger) *PaymentHandler {
	return &PaymentHandler{
		coordinator: coordinator,
		logger:      logger,
	}
}

// InitiatePayment handles POST /v1/payments (via gRPC transcoding from the gateway).
func (h *PaymentHandler) InitiatePayment(ctx context.Context /*, req *pb.InitiatePaymentRequest*/) ( /*  *pb.PaymentResponse, */ error) {
	// Example wiring — uncomment and adjust when proto stubs are generated:
	//
	// domainReq := &model.InitiatePaymentRequest{
	// 	IdempotencyKey:  req.IdempotencyKey,
	// 	SourceAccountID: req.SourceAccountId,
	// 	DestAccountID:   req.DestinationAccountId,
	// 	Amount:          protoMoneyToFloat(req.Amount),
	// 	Currency:        req.Amount.Currency,
	// 	Description:     req.Description,
	// }
	//
	// payment, err := h.coordinator.InitiatePayment(ctx, domainReq)
	// if err != nil {
	// 	return nil, mapDomainError(err)
	// }
	//
	// return paymentToProto(payment), nil

	return nil
}

// mapDomainError translates domain errors to gRPC status codes.
// This is the single place where error codes are defined — keeps handler code clean.
func mapDomainError(err error) error {
	switch {
	case isErr(err, model.ErrInvalidRequest):
		return status.Errorf(codes.InvalidArgument, err.Error())
	case isErr(err, model.ErrNotFound):
		return status.Errorf(codes.NotFound, err.Error())
	case isErr(err, model.ErrInsufficientFunds):
		return status.Errorf(codes.FailedPrecondition, "insufficient funds")
	case isErr(err, model.ErrFraudBlocked):
		return status.Errorf(codes.PermissionDenied, "transaction declined")
	case isErr(err, model.ErrDuplicateKey):
		return status.Errorf(codes.AlreadyExists, "idempotency key conflict")
	case isErr(err, model.ErrAccountInactive):
		return status.Errorf(codes.FailedPrecondition, "account is not active")
	default:
		return status.Errorf(codes.Internal, "internal error")
	}
}

func isErr(err, target error) bool {
	// Use errors.Is for sentinel error matching
	// import "errors" and errors.Is(err, target)
	_ = target
	return false // placeholder
}

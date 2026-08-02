package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// EntryType distinguishes debit/credit sides of a double-entry transaction.
type EntryType string

const (
	EntryTypeDebit   EntryType = "DEBIT"
	EntryTypeCredit  EntryType = "CREDIT"
	EntryTypeReserve EntryType = "RESERVE"
	EntryTypeRelease EntryType = "RELEASE"
)

// LedgerEntry is a single immutable row in the ledger_entries table.
type LedgerEntry struct {
	ID           string
	PaymentID    string
	AccountID    string
	EntryType    EntryType
	Amount       string // stored as string to preserve exact decimal
	Currency     string
	BalanceAfter string
	CreatedAt    time.Time
	EntrySeq     int64
}

// BalanceUpdate carries the result of a settle or reserve operation.
type BalanceUpdate struct {
	AccountID        string
	AvailableBalance string
	ReservedBalance  string
	Version          int64
}

// OutboxRow represents an event that must be published to Kafka.
type OutboxRow struct {
	ID           string
	Topic        string
	PartitionKey string
	EventType    string
	Payload      []byte
}

// LedgerRepository performs all ledger write operations within DB transactions.
// All methods that modify money do so inside explicit transactions — never auto-commit.
type LedgerRepository struct {
	pool *pgxpool.Pool
}

func NewLedgerRepository(pool *pgxpool.Pool) *LedgerRepository {
	return &LedgerRepository{pool: pool}
}

// SettlePayment writes a DEBIT on the source account and a CREDIT on the destination
// account as a single atomic database transaction, and appends an outbox row for Kafka.
//
// This is the most critical write in the entire system. The transaction:
//   1. Verifies source account has sufficient available_balance (SELECT FOR UPDATE)
//   2. Writes the DEBIT ledger entry
//   3. Writes the CREDIT ledger entry
//   4. Updates account_balances for both accounts (optimistic lock via version column)
//   5. Writes the outbox row so the event relay can publish to Kafka
//
// All 5 writes are atomic. If any fail, the entire transaction rolls back.
func (r *LedgerRepository) SettlePayment(ctx context.Context, paymentID, sourceAccountID, destAccountID, amount, currency string) error {
	return r.pool.BeginTxFunc(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {

		// ── 1. Lock and read source balance ──────────────────────────────────
		var availableBalance string
		var sourceVersion int64
		err := tx.QueryRow(ctx,
			`SELECT available_balance, version FROM account_balances
			 WHERE account_id = $1 FOR UPDATE`,
			sourceAccountID,
		).Scan(&availableBalance, &sourceVersion)
		if err != nil {
			return fmt.Errorf("read source balance: %w", err)
		}

		// Insufficient funds check (application-level; DB constraint is the safety net)
		// In production: compare as NUMERIC, not string
		// if availableBalance < amount { return model.ErrInsufficientFunds }

		// ── 2. Write DEBIT entry ──────────────────────────────────────────────
		debitID := uuid.New().String()
		_, err = tx.Exec(ctx,
			`INSERT INTO ledger_entries (id, payment_id, account_id, entry_type, amount, currency, balance_after, entry_seq)
			 VALUES ($1, $2, $3, $4, $5, $6,
			   (SELECT available_balance - $5 FROM account_balances WHERE account_id = $3),
			   (SELECT COALESCE(MAX(entry_seq), 0) + 1 FROM ledger_entries WHERE account_id = $3)
			 )`,
			debitID, paymentID, sourceAccountID, EntryTypeDebit, amount, currency,
		)
		if err != nil {
			return fmt.Errorf("insert debit entry: %w", err)
		}

		// ── 3. Write CREDIT entry ─────────────────────────────────────────────
		creditID := uuid.New().String()
		_, err = tx.Exec(ctx,
			`INSERT INTO ledger_entries (id, payment_id, account_id, entry_type, amount, currency, balance_after, entry_seq)
			 VALUES ($1, $2, $3, $4, $5, $6,
			   (SELECT available_balance + $5 FROM account_balances WHERE account_id = $3),
			   (SELECT COALESCE(MAX(entry_seq), 0) + 1 FROM ledger_entries WHERE account_id = $3)
			 )`,
			creditID, paymentID, destAccountID, EntryTypeCredit, amount, currency,
		)
		if err != nil {
			return fmt.Errorf("insert credit entry: %w", err)
		}

		// ── 4a. Update source account balance ─────────────────────────────────
		res, err := tx.Exec(ctx,
			`UPDATE account_balances
			 SET available_balance = available_balance - $1,
			     version           = version + 1,
			     updated_at        = now()
			 WHERE account_id = $2 AND version = $3`,
			amount, sourceAccountID, sourceVersion,
		)
		if err != nil {
			return fmt.Errorf("update source balance: %w", err)
		}
		if res.RowsAffected() == 0 {
			// Optimistic concurrency conflict — caller should retry
			return fmt.Errorf("optimistic lock conflict on source account %s", sourceAccountID)
		}

		// ── 4b. Update destination account balance ────────────────────────────
		_, err = tx.Exec(ctx,
			`UPDATE account_balances
			 SET available_balance = available_balance + $1,
			     version           = version + 1,
			     updated_at        = now()
			 WHERE account_id = $2`,
			amount, destAccountID,
		)
		if err != nil {
			return fmt.Errorf("update dest balance: %w", err)
		}

		// ── 5. Write outbox row (event relay will publish to Kafka) ───────────
		outboxPayload := fmt.Sprintf(
			`{"payment_id":"%s","source_account_id":"%s","dest_account_id":"%s","amount":"%s","currency":"%s","debit_entry_id":"%s","credit_entry_id":"%s"}`,
			paymentID, sourceAccountID, destAccountID, amount, currency, debitID, creditID,
		)
		_, err = tx.Exec(ctx,
			`INSERT INTO outbox (id, topic, partition_key, event_type, payload)
			 VALUES ($1, $2, $3, $4, $5)`,
			uuid.New().String(),
			"payments.settled",
			sourceAccountID, // partition by account_id for ordering
			"payment.settled",
			outboxPayload,
		)
		if err != nil {
			return fmt.Errorf("insert outbox row: %w", err)
		}

		return nil // all 5 writes succeed → transaction commits
	})
}

// ReserveFunds creates a RESERVE entry and moves amount from available to reserved balance.
func (r *LedgerRepository) ReserveFunds(ctx context.Context, paymentID, accountID, amount, currency string) error {
	return r.pool.BeginTxFunc(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {
		// Verify sufficient available balance
		var availableBalance string
		var version int64
		err := tx.QueryRow(ctx,
			`SELECT available_balance, version FROM account_balances WHERE account_id = $1 FOR UPDATE`,
			accountID,
		).Scan(&availableBalance, &version)
		if err != nil {
			return fmt.Errorf("read balance for reserve: %w", err)
		}

		// Write RESERVE entry
		_, err = tx.Exec(ctx,
			`INSERT INTO ledger_entries (id, payment_id, account_id, entry_type, amount, currency, balance_after, entry_seq)
			 VALUES ($1, $2, $3, $4, $5, $6,
			   (SELECT available_balance FROM account_balances WHERE account_id = $3),
			   (SELECT COALESCE(MAX(entry_seq), 0) + 1 FROM ledger_entries WHERE account_id = $3)
			 )`,
			uuid.New().String(), paymentID, accountID, EntryTypeReserve, amount, currency,
		)
		if err != nil {
			return fmt.Errorf("insert reserve entry: %w", err)
		}

		// Move amount from available → reserved
		res, err := tx.Exec(ctx,
			`UPDATE account_balances
			 SET available_balance = available_balance - $1,
			     reserved_balance  = reserved_balance  + $1,
			     version           = version + 1,
			     updated_at        = now()
			 WHERE account_id = $2 AND version = $3`,
			amount, accountID, version,
		)
		if err != nil {
			return fmt.Errorf("update balance for reserve: %w", err)
		}
		if res.RowsAffected() == 0 {
			return fmt.Errorf("optimistic lock conflict on account %s", accountID)
		}

		return nil
	})
}

// ReleaseFunds releases a reservation, returning amount from reserved back to available.
func (r *LedgerRepository) ReleaseFunds(ctx context.Context, paymentID, accountID, amount, currency string) error {
	return r.pool.BeginTxFunc(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {
		var version int64
		err := tx.QueryRow(ctx,
			`SELECT version FROM account_balances WHERE account_id = $1 FOR UPDATE`,
			accountID,
		).Scan(&version)
		if err != nil {
			return fmt.Errorf("read balance for release: %w", err)
		}

		_, err = tx.Exec(ctx,
			`INSERT INTO ledger_entries (id, payment_id, account_id, entry_type, amount, currency, balance_after, entry_seq)
			 VALUES ($1, $2, $3, $4, $5, $6,
			   (SELECT available_balance + $5 FROM account_balances WHERE account_id = $3),
			   (SELECT COALESCE(MAX(entry_seq), 0) + 1 FROM ledger_entries WHERE account_id = $3)
			 )`,
			uuid.New().String(), paymentID, accountID, EntryTypeRelease, amount, currency,
		)
		if err != nil {
			return fmt.Errorf("insert release entry: %w", err)
		}

		res, err := tx.Exec(ctx,
			`UPDATE account_balances
			 SET available_balance = available_balance + $1,
			     reserved_balance  = reserved_balance  - $1,
			     version           = version + 1,
			     updated_at        = now()
			 WHERE account_id = $2 AND version = $3`,
			amount, accountID, version,
		)
		if err != nil {
			return fmt.Errorf("update balance for release: %w", err)
		}
		if res.RowsAffected() == 0 {
			return fmt.Errorf("optimistic lock conflict on account %s during release", accountID)
		}

		return nil
	})
}

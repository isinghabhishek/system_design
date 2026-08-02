package outbox

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

const (
	batchSize     = 500
	pollInterval  = 100 * time.Millisecond
	maxRetries    = 3
)

// OutboxRow is a row from the outbox table waiting to be published.
type OutboxRow struct {
	ID           string
	Topic        string
	PartitionKey string
	EventType    string
	Payload      json.RawMessage
}

// Relay polls the outbox table and publishes pending events to Kafka.
// This is the mechanism that guarantees the DB and the event stream are always in sync.
//
// Pattern: write DB + outbox in one transaction → relay publishes → marks published.
// If the relay crashes between publish and mark, it will re-publish on restart.
// Consumers must therefore be idempotent (they may see the same event twice).
type Relay struct {
	pool   *pgxpool.Pool
	writer *kafka.Writer
	logger *zap.Logger
}

func NewRelay(pool *pgxpool.Pool, kafkaBrokers []string, logger *zap.Logger) *Relay {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(kafkaBrokers...),
		Balancer:     &kafka.Hash{},    // route by message key (= account_id)
		RequiredAcks: kafka.RequireAll, // acks=all for durability
		Async:        false,            // synchronous: wait for broker ack before marking published
		Compression:  kafka.Lz4,
	}
	return &Relay{pool: pool, writer: writer, logger: logger}
}

// Run starts the relay loop. Call this in a goroutine; pass a cancelable context to stop.
func (r *Relay) Run(ctx context.Context) {
	r.logger.Info("outbox relay started")
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.logger.Info("outbox relay stopping")
			r.writer.Close()
			return
		case <-ticker.C:
			if err := r.processBatch(ctx); err != nil {
				r.logger.Error("outbox relay batch error", zap.Error(err))
			}
		}
	}
}

func (r *Relay) processBatch(ctx context.Context) error {
	rows, err := r.fetchUnpublished(ctx)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}

	// Build Kafka messages
	messages := make([]kafka.Message, 0, len(rows))
	for _, row := range rows {
		messages = append(messages, kafka.Message{
			Topic: row.Topic,
			Key:   []byte(row.PartitionKey),
			Value: row.Payload,
			Headers: []kafka.Header{
				{Key: "event_type", Value: []byte(row.EventType)},
				{Key: "outbox_id", Value: []byte(row.ID)},
			},
		})
	}

	// Publish all messages in a single batch
	if err := r.writer.WriteMessages(ctx, messages...); err != nil {
		return err
	}

	// Mark as published (only after Kafka confirms receipt)
	ids := make([]string, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
	}
	return r.markPublished(ctx, ids)
}

func (r *Relay) fetchUnpublished(ctx context.Context) ([]OutboxRow, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT id, topic, partition_key, event_type, payload
		 FROM outbox
		 WHERE published = false
		 ORDER BY created_at ASC
		 LIMIT $1`,
		batchSize,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []OutboxRow
	for rows.Next() {
		var row OutboxRow
		if err := rows.Scan(&row.ID, &row.Topic, &row.PartitionKey, &row.EventType, &row.Payload); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, rows.Err()
}

func (r *Relay) markPublished(ctx context.Context, ids []string) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE outbox
		 SET published = true, published_at = now()
		 WHERE id = ANY($1)`,
		ids,
	)
	return err
}

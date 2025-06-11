package handlers

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"

	"billing-system/internal/domain"
	"billing-system/pkg/types"
)

type ProjectionHandler struct {
	db *sql.DB
}

func NewProjectionHandler(db *sql.DB) *ProjectionHandler {
	return &ProjectionHandler{db: db}
}

func (h *ProjectionHandler) HandleAccountCreated(ctx context.Context, event types.Event) error {
	accountCreated, ok := event.(domain.AccountCreated)
	if !ok {
		return nil
	}

	_, err := h.db.ExecContext(ctx,
		"INSERT INTO accounts (id, user_id, balance, status, created_at, updated_at, version) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (id) DO NOTHING",
		event.GetAggregateID().String(),
		accountCreated.UserID,
		accountCreated.InitialBalance,
		"active",
		event.GetTimestamp(),
		event.GetTimestamp(),
		event.GetVersion())

	if err != nil {
		log.Printf("Error handling AccountCreated event: %v", err)
		return err
	}

	return nil
}

func (h *ProjectionHandler) HandleBalanceChanged(ctx context.Context, event types.Event) error {
	balanceChanged, ok := event.(domain.BalanceChanged)
	if !ok {
		return nil
	}

	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	_, err = tx.ExecContext(ctx,
		"UPDATE accounts SET balance = $1, updated_at = $2, version = $3 WHERE id = $4",
		balanceChanged.NewBalance,
		event.GetTimestamp(),
		event.GetVersion(),
		event.GetAggregateID().String())
	if err != nil {
		log.Printf("Error updating account balance: %v", err)
		return err
	}

	_, err = tx.ExecContext(ctx,
		"INSERT INTO balance_history (account_id, timestamp, previous_balance, new_balance, amount, transaction_id) VALUES ($1, $2, $3, $4, $5, $6)",
		event.GetAggregateID().String(),
		event.GetTimestamp(),
		balanceChanged.PreviousBalance,
		balanceChanged.NewBalance,
		balanceChanged.Amount,
		balanceChanged.TransactionID)
	if err != nil {
		log.Printf("Error inserting balance history: %v", err)
		return err
	}

	return tx.Commit()
}

func (h *ProjectionHandler) HandleAccountStatusChanged(ctx context.Context, event types.Event) error {
	statusChanged, ok := event.(domain.AccountStatusChanged)
	if !ok {
		return nil
	}

	_, err := h.db.ExecContext(ctx,
		"UPDATE accounts SET status = $1, updated_at = $2, version = $3 WHERE id = $4",
		statusChanged.NewStatus,
		event.GetTimestamp(),
		event.GetVersion(),
		event.GetAggregateID().String())

	if err != nil {
		log.Printf("Error handling AccountStatusChanged event: %v", err)
		return err
	}

	return nil
}

func (h *ProjectionHandler) HandleTransactionCreated(ctx context.Context, event types.Event) error {
	transactionCreated, ok := event.(domain.TransactionCreated)
	if !ok {
		return nil
	}

	metadataJSON := "{}"
	if transactionCreated.Metadata != nil {
		if data, err := json.Marshal(transactionCreated.Metadata); err == nil {
			metadataJSON = string(data)
		}
	}

	_, err := h.db.ExecContext(ctx,
		"INSERT INTO transactions (id, account_id, type, amount, status, metadata, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (id) DO NOTHING",
		transactionCreated.TransactionID,
		transactionCreated.AccountID.String(),
		transactionCreated.Type,
		transactionCreated.Amount,
		"pending",
		metadataJSON,
		event.GetTimestamp(),
		event.GetTimestamp())

	if err != nil {
		log.Printf("Error handling TransactionCreated event: %v", err)
		return err
	}

	return nil
}

func (h *ProjectionHandler) HandleTransactionCompleted(ctx context.Context, event types.Event) error {
	transactionCompleted, ok := event.(domain.TransactionCompleted)
	if !ok {
		return nil
	}

	_, err := h.db.ExecContext(ctx,
		"UPDATE transactions SET status = $1, updated_at = $2 WHERE id = $3",
		"completed",
		event.GetTimestamp(),
		transactionCompleted.TransactionID)

	if err != nil {
		log.Printf("Error handling TransactionCompleted event: %v", err)
		return err
	}

	return nil
}

func (h *ProjectionHandler) HandleTransactionFailed(ctx context.Context, event types.Event) error {
	transactionFailed, ok := event.(domain.TransactionFailed)
	if !ok {
		return nil
	}

	_, err := h.db.ExecContext(ctx,
		"UPDATE transactions SET status = $1, updated_at = $2 WHERE id = $3",
		"failed",
		event.GetTimestamp(),
		transactionFailed.TransactionID)

	if err != nil {
		log.Printf("Error handling TransactionFailed event: %v", err)
		return err
	}

	return nil
}

func (h *ProjectionHandler) HandleTransactionCancelled(ctx context.Context, event types.Event) error {
	transactionCancelled, ok := event.(domain.TransactionCancelled)
	if !ok {
		return nil
	}

	_, err := h.db.ExecContext(ctx,
		"UPDATE transactions SET status = $1, updated_at = $2 WHERE id = $3",
		"cancelled",
		event.GetTimestamp(),
		transactionCancelled.TransactionID)

	if err != nil {
		log.Printf("Error handling TransactionCancelled event: %v", err)
		return err
	}

	return nil
}
package handlers

import (
	"context"
	"database/sql"
	"time"

	"billing-system/pkg/types"
)

type AccountReadModel struct {
	ID         types.AggregateID `json:"id" db:"id"`
	UserID     string            `json:"user_id" db:"user_id"`
	Balance    int64             `json:"balance" db:"balance"`
	Status     string            `json:"status" db:"status"`
	CreatedAt  time.Time         `json:"created_at" db:"created_at"`
	UpdatedAt  time.Time         `json:"updated_at" db:"updated_at"`
	Version    int64             `json:"version" db:"version"`
}

type TransactionReadModel struct {
	ID            string            `json:"id" db:"id"`
	AccountID     types.AggregateID `json:"account_id" db:"account_id"`
	Type          string            `json:"type" db:"type"`
	Amount        int64             `json:"amount" db:"amount"`
	Status        string            `json:"status" db:"status"`
	CreatedAt     time.Time         `json:"created_at" db:"created_at"`
	UpdatedAt     time.Time         `json:"updated_at" db:"updated_at"`
}

type AccountBalanceHistory struct {
	Timestamp       time.Time `json:"timestamp" db:"timestamp"`
	PreviousBalance int64     `json:"previous_balance" db:"previous_balance"`
	NewBalance      int64     `json:"new_balance" db:"new_balance"`
	Amount          int64     `json:"amount" db:"amount"`
	TransactionID   string    `json:"transaction_id" db:"transaction_id"`
}

type QueryHandler struct {
	db *sql.DB
}

func NewQueryHandler(db *sql.DB) *QueryHandler {
	return &QueryHandler{db: db}
}

func (h *QueryHandler) GetAccount(ctx context.Context, accountID types.AggregateID) (*AccountReadModel, error) {
	var account AccountReadModel
	err := h.db.QueryRowContext(ctx,
		"SELECT id, user_id, balance, status, created_at, updated_at, version FROM accounts WHERE id = $1",
		accountID.String()).Scan(
		&account.ID, &account.UserID, &account.Balance, &account.Status,
		&account.CreatedAt, &account.UpdatedAt, &account.Version)
	if err != nil {
		return nil, err
	}
	return &account, nil
}

func (h *QueryHandler) GetAccountsByUser(ctx context.Context, userID string) ([]AccountReadModel, error) {
	rows, err := h.db.QueryContext(ctx,
		"SELECT id, user_id, balance, status, created_at, updated_at, version FROM accounts WHERE user_id = $1",
		userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var accounts []AccountReadModel
	for rows.Next() {
		var account AccountReadModel
		err := rows.Scan(&account.ID, &account.UserID, &account.Balance, &account.Status,
			&account.CreatedAt, &account.UpdatedAt, &account.Version)
		if err != nil {
			return nil, err
		}
		accounts = append(accounts, account)
	}
	return accounts, nil
}

func (h *QueryHandler) GetAccountTransactions(ctx context.Context, accountID types.AggregateID, limit, offset int) ([]TransactionReadModel, error) {
	rows, err := h.db.QueryContext(ctx,
		"SELECT id, account_id, type, amount, status, created_at, updated_at FROM transactions WHERE account_id = $1 ORDER BY created_at DESC LIMIT $2 OFFSET $3",
		accountID.String(), limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var transactions []TransactionReadModel
	for rows.Next() {
		var transaction TransactionReadModel
		err := rows.Scan(&transaction.ID, &transaction.AccountID, &transaction.Type,
			&transaction.Amount, &transaction.Status, &transaction.CreatedAt, &transaction.UpdatedAt)
		if err != nil {
			return nil, err
		}
		transactions = append(transactions, transaction)
	}
	return transactions, nil
}

func (h *QueryHandler) GetAccountBalanceHistory(ctx context.Context, accountID types.AggregateID, limit, offset int) ([]AccountBalanceHistory, error) {
	rows, err := h.db.QueryContext(ctx,
		"SELECT timestamp, previous_balance, new_balance, amount, transaction_id FROM balance_history WHERE account_id = $1 ORDER BY timestamp DESC LIMIT $2 OFFSET $3",
		accountID.String(), limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var history []AccountBalanceHistory
	for rows.Next() {
		var entry AccountBalanceHistory
		err := rows.Scan(&entry.Timestamp, &entry.PreviousBalance, &entry.NewBalance,
			&entry.Amount, &entry.TransactionID)
		if err != nil {
			return nil, err
		}
		history = append(history, entry)
	}
	return history, nil
}

func (h *QueryHandler) GetAccountsSummary(ctx context.Context) (map[string]interface{}, error) {
	var totalAccounts int
	var totalBalance int64
	var activeAccounts int

	err := h.db.QueryRowContext(ctx,
		"SELECT COUNT(*), COALESCE(SUM(balance), 0), COUNT(*) FILTER (WHERE status = 'active') FROM accounts").Scan(
		&totalAccounts, &totalBalance, &activeAccounts)
	if err != nil {
		return nil, err
	}

	return map[string]interface{}{
		"total_accounts":  totalAccounts,
		"total_balance":   totalBalance,
		"active_accounts": activeAccounts,
	}, nil
}
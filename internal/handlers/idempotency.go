package handlers

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
)

type IdempotencyKey struct {
	Key       string    `json:"key"`
	Result    string    `json:"result,omitempty"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

type IdempotencyManager struct {
	db *sql.DB
}

func NewIdempotencyManager(db *sql.DB) *IdempotencyManager {
	return &IdempotencyManager{db: db}
}

func (m *IdempotencyManager) CheckIdempotency(ctx context.Context, key string) (*IdempotencyKey, error) {
	var idempotencyKey IdempotencyKey
	err := m.db.QueryRowContext(ctx,
		"SELECT key, result, status, created_at, expires_at FROM idempotency_keys WHERE key = $1",
		key).Scan(&idempotencyKey.Key, &idempotencyKey.Result, &idempotencyKey.Status,
		&idempotencyKey.CreatedAt, &idempotencyKey.ExpiresAt)
	
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	if time.Now().After(idempotencyKey.ExpiresAt) {
		return nil, errors.New("idempotency key expired")
	}

	return &idempotencyKey, nil
}

func (m *IdempotencyManager) CreateIdempotencyKey(ctx context.Context, key string, ttl time.Duration) error {
	expiresAt := time.Now().Add(ttl)
	
	_, err := m.db.ExecContext(ctx,
		"INSERT INTO idempotency_keys (key, status, created_at, expires_at) VALUES ($1, $2, $3, $4) ON CONFLICT (key) DO NOTHING",
		key, "processing", time.Now(), expiresAt)
	
	return err
}

func (m *IdempotencyManager) CompleteIdempotency(ctx context.Context, key string, result string) error {
	_, err := m.db.ExecContext(ctx,
		"UPDATE idempotency_keys SET result = $1, status = $2 WHERE key = $3",
		result, "completed", key)
	
	return err
}

func (m *IdempotencyManager) FailIdempotency(ctx context.Context, key string, errorMsg string) error {
	_, err := m.db.ExecContext(ctx,
		"UPDATE idempotency_keys SET result = $1, status = $2 WHERE key = $3",
		errorMsg, "failed", key)
	
	return err
}

func (m *IdempotencyManager) CleanupExpiredKeys(ctx context.Context) error {
	_, err := m.db.ExecContext(ctx,
		"DELETE FROM idempotency_keys WHERE expires_at < NOW()")
	
	return err
}

func GenerateIdempotencyKey() string {
	return uuid.New().String()
}

type IdempotentHandler func(ctx context.Context, key string) (string, error)

func (m *IdempotencyManager) HandleWithIdempotency(ctx context.Context, key string, handler IdempotentHandler, ttl time.Duration) (string, error) {
	existing, err := m.CheckIdempotency(ctx, key)
	if err != nil {
		return "", err
	}

	if existing != nil {
		switch existing.Status {
		case "completed":
			return existing.Result, nil
		case "processing":
			return "", errors.New("request is being processed")
		case "failed":
			return "", errors.New("previous request failed: " + existing.Result)
		}
	}

	err = m.CreateIdempotencyKey(ctx, key, ttl)
	if err != nil {
		return "", err
	}

	result, err := handler(ctx, key)
	if err != nil {
		m.FailIdempotency(ctx, key, err.Error())
		return "", err
	}

	err = m.CompleteIdempotency(ctx, key, result)
	if err != nil {
		return result, err
	}

	return result, nil
}
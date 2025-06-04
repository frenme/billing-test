package domain

import (
	"time"

	"billing-system/pkg/types"
)

type TransactionType string

const (
	TransactionTypeCharge  TransactionType = "charge"
	TransactionTypeRefund  TransactionType = "refund"
	TransactionTypeCredit  TransactionType = "credit"
)

type TransactionStatus string

const (
	TransactionStatusPending   TransactionStatus = "pending"
	TransactionStatusCompleted TransactionStatus = "completed"
	TransactionStatusFailed    TransactionStatus = "failed"
	TransactionStatusCancelled TransactionStatus = "cancelled"
)

type Transaction struct {
	ID        string
	AccountID types.AggregateID
	Type      TransactionType
	Amount    int64
	Status    TransactionStatus
	Metadata  map[string]interface{}
	CreatedAt time.Time
	UpdatedAt time.Time
}

type TransactionCreated struct {
	types.BaseEvent
	TransactionID string                 `json:"transaction_id"`
	AccountID     types.AggregateID      `json:"account_id"`
	Type          TransactionType        `json:"type"`
	Amount        int64                  `json:"amount"`
	Metadata      map[string]interface{} `json:"metadata"`
}

func (e TransactionCreated) GetData() interface{} {
	return e
}

type TransactionCompleted struct {
	types.BaseEvent
	TransactionID string `json:"transaction_id"`
	AccountID     types.AggregateID `json:"account_id"`
}

func (e TransactionCompleted) GetData() interface{} {
	return e
}

type TransactionFailed struct {
	types.BaseEvent
	TransactionID string `json:"transaction_id"`
	AccountID     types.AggregateID `json:"account_id"`
	Reason        string `json:"reason"`
}

func (e TransactionFailed) GetData() interface{} {
	return e
}

type TransactionCancelled struct {
	types.BaseEvent
	TransactionID string `json:"transaction_id"`
	AccountID     types.AggregateID `json:"account_id"`
	Reason        string `json:"reason"`
}

func (e TransactionCancelled) GetData() interface{} {
	return e
}
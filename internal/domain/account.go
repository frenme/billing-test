package domain

import (
	"errors"
	"time"

	"billing-system/pkg/types"
)

type AccountStatus string

const (
	AccountStatusActive    AccountStatus = "active"
	AccountStatusSuspended AccountStatus = "suspended"
	AccountStatusClosed    AccountStatus = "closed"
)

type Account struct {
	ID      types.AggregateID
	UserID  string
	Balance int64
	Status  AccountStatus
	Version types.EventVersion
}

type AccountCreated struct {
	types.BaseEvent
	UserID string `json:"user_id"`
	InitialBalance int64 `json:"initial_balance"`
}

func (e AccountCreated) GetData() interface{} {
	return e
}

type BalanceChanged struct {
	types.BaseEvent
	PreviousBalance int64 `json:"previous_balance"`
	NewBalance      int64 `json:"new_balance"`
	Amount          int64 `json:"amount"`
	TransactionID   string `json:"transaction_id"`
}

func (e BalanceChanged) GetData() interface{} {
	return e
}

type AccountStatusChanged struct {
	types.BaseEvent
	PreviousStatus AccountStatus `json:"previous_status"`
	NewStatus      AccountStatus `json:"new_status"`
	Reason         string        `json:"reason"`
}

func (e AccountStatusChanged) GetData() interface{} {
	return e
}

func NewAccount(userID string, initialBalance int64) (*Account, []types.Event) {
	id := types.NewAggregateID()
	events := []types.Event{
		AccountCreated{
			BaseEvent: types.BaseEvent{
				AggregateID: id,
				EventType:   "AccountCreated",
				Version:     1,
				Timestamp:   time.Now(),
			},
			UserID:         userID,
			InitialBalance: initialBalance,
		},
	}

	account := &Account{
		ID:      id,
		UserID:  userID,
		Balance: initialBalance,
		Status:  AccountStatusActive,
		Version: 1,
	}

	return account, events
}

func (a *Account) ChangeBalance(amount int64, transactionID string) ([]types.Event, error) {
	if a.Status != AccountStatusActive {
		return nil, errors.New("account is not active")
	}

	if a.Balance+amount < 0 {
		return nil, errors.New("insufficient balance")
	}

	previousBalance := a.Balance
	a.Balance += amount
	a.Version++

	event := BalanceChanged{
		BaseEvent: types.BaseEvent{
			AggregateID: a.ID,
			EventType:   "BalanceChanged",
			Version:     a.Version,
			Timestamp:   time.Now(),
		},
		PreviousBalance: previousBalance,
		NewBalance:      a.Balance,
		Amount:          amount,
		TransactionID:   transactionID,
	}

	return []types.Event{event}, nil
}

func (a *Account) ChangeStatus(newStatus AccountStatus, reason string) ([]types.Event, error) {
	if a.Status == newStatus {
		return nil, errors.New("status is already set")
	}

	previousStatus := a.Status
	a.Status = newStatus
	a.Version++

	event := AccountStatusChanged{
		BaseEvent: types.BaseEvent{
			AggregateID: a.ID,
			EventType:   "AccountStatusChanged",
			Version:     a.Version,
			Timestamp:   time.Now(),
		},
		PreviousStatus: previousStatus,
		NewStatus:      newStatus,
		Reason:         reason,
	}

	return []types.Event{event}, nil
}

func (a *Account) ApplyEvent(event types.Event) error {
	switch e := event.(type) {
	case AccountCreated:
		a.ID = e.AggregateID
		a.UserID = e.UserID
		a.Balance = e.InitialBalance
		a.Status = AccountStatusActive
		a.Version = e.Version
	case BalanceChanged:
		a.Balance = e.NewBalance
		a.Version = e.Version
	case AccountStatusChanged:
		a.Status = e.NewStatus
		a.Version = e.Version
	default:
		return errors.New("unknown event type")
	}
	return nil
}
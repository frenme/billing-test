package handlers

import (
	"context"
	"errors"

	"billing-system/internal/domain"
	"billing-system/internal/eventstore"
	"billing-system/internal/kafka"
	"billing-system/pkg/types"

	"github.com/google/uuid"
)

type CreateAccountCommand struct {
	UserID         string `json:"user_id"`
	InitialBalance int64  `json:"initial_balance"`
}

type ChangeBalanceCommand struct {
	AccountID     types.AggregateID `json:"account_id"`
	Amount        int64             `json:"amount"`
	TransactionID string            `json:"transaction_id"`
}

type ChangeAccountStatusCommand struct {
	AccountID types.AggregateID      `json:"account_id"`
	Status    domain.AccountStatus   `json:"status"`
	Reason    string                 `json:"reason"`
}

type CommandHandler struct {
	eventStore    eventstore.EventStore
	eventProducer *kafka.EventProducer
}

func NewCommandHandler(eventStore eventstore.EventStore, eventProducer *kafka.EventProducer) *CommandHandler {
	return &CommandHandler{
		eventStore:    eventStore,
		eventProducer: eventProducer,
	}
}

func (h *CommandHandler) CreateAccount(ctx context.Context, cmd CreateAccountCommand) (types.AggregateID, error) {
	if cmd.UserID == "" {
		return types.AggregateID{}, errors.New("user ID is required")
	}

	account, events := domain.NewAccount(cmd.UserID, cmd.InitialBalance)

	err := h.eventStore.SaveEvents(ctx, account.ID, events, 0)
	if err != nil {
		return types.AggregateID{}, err
	}

	for _, event := range events {
		err = h.eventProducer.PublishEvent(ctx, event)
		if err != nil {
			return account.ID, err
		}
	}

	return account.ID, nil
}

func (h *CommandHandler) ChangeBalance(ctx context.Context, cmd ChangeBalanceCommand) error {
	if cmd.TransactionID == "" {
		cmd.TransactionID = uuid.New().String()
	}

	events, err := h.eventStore.GetEvents(ctx, cmd.AccountID)
	if err != nil {
		return err
	}

	account := &domain.Account{}
	for _, event := range events {
		err = account.ApplyEvent(event)
		if err != nil {
			return err
		}
	}

	newEvents, err := account.ChangeBalance(cmd.Amount, cmd.TransactionID)
	if err != nil {
		return err
	}

	err = h.eventStore.SaveEvents(ctx, account.ID, newEvents, account.Version-1)
	if err != nil {
		return err
	}

	for _, event := range newEvents {
		err = h.eventProducer.PublishEvent(ctx, event)
		if err != nil {
			return err
		}
	}

	return nil
}

func (h *CommandHandler) ChangeAccountStatus(ctx context.Context, cmd ChangeAccountStatusCommand) error {
	events, err := h.eventStore.GetEvents(ctx, cmd.AccountID)
	if err != nil {
		return err
	}

	account := &domain.Account{}
	for _, event := range events {
		err = account.ApplyEvent(event)
		if err != nil {
			return err
		}
	}

	newEvents, err := account.ChangeStatus(cmd.Status, cmd.Reason)
	if err != nil {
		return err
	}

	err = h.eventStore.SaveEvents(ctx, account.ID, newEvents, account.Version-1)
	if err != nil {
		return err
	}

	for _, event := range newEvents {
		err = h.eventProducer.PublishEvent(ctx, event)
		if err != nil {
			return err
		}
	}

	return nil
}
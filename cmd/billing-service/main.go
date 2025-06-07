package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"billing-system/internal/domain"
	"billing-system/internal/eventstore"
	"billing-system/internal/handlers"
	"billing-system/internal/kafka"
	"billing-system/pkg/types"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/joho/godotenv"
	_ "github.com/lib/pq"
)

type BillingService struct {
	commandHandler *handlers.CommandHandler
	queryHandler   *handlers.QueryHandler
	eventStore     eventstore.EventStore
}

type CreateTransactionRequest struct {
	AccountID types.AggregateID      `json:"account_id"`
	Type      domain.TransactionType `json:"type"`
	Amount    int64                  `json:"amount"`
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
}

func main() {
	godotenv.Load()

	db, err := sql.Open("postgres", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	eventStore := eventstore.NewPostgresEventStore(db)
	
	producer, err := kafka.NewEventProducer(os.Getenv("KAFKA_BROKERS"), "billing-events")
	if err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	commandHandler := handlers.NewCommandHandler(eventStore, producer)
	queryHandler := handlers.NewQueryHandler(db)

	service := &BillingService{
		commandHandler: commandHandler,
		queryHandler:   queryHandler,
		eventStore:     eventStore,
	}

	router := mux.NewRouter()
	service.setupRoutes(router)

	consumer, err := kafka.NewEventConsumer(os.Getenv("KAFKA_BROKERS"), "billing-consumer", []string{"billing-events"})
	if err != nil {
		log.Fatal(err)
	}
	defer consumer.Close()

	service.setupEventHandlers(consumer)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		if err := consumer.Start(ctx); err != nil {
			log.Printf("Consumer error: %v", err)
		}
	}()

	server := &http.Server{
		Addr:    ":8081",
		Handler: router,
	}

	go func() {
		log.Println("Billing service starting on :8081")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")
	cancel()
	
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Fatal("Server forced to shutdown:", err)
	}
}

func (s *BillingService) setupRoutes(router *mux.Router) {
	router.HandleFunc("/transactions", s.createTransaction).Methods("POST")
	router.HandleFunc("/transactions/{id}/complete", s.completeTransaction).Methods("POST")
	router.HandleFunc("/transactions/{id}/cancel", s.cancelTransaction).Methods("POST")
	router.HandleFunc("/accounts/{id}/summary", s.getAccountSummary).Methods("GET")
}

func (s *BillingService) setupEventHandlers(consumer *kafka.EventConsumer) {
	consumer.RegisterHandler("AccountCreated", s.handleAccountCreated)
	consumer.RegisterHandler("BalanceChanged", s.handleBalanceChanged)
	consumer.RegisterHandler("AccountStatusChanged", s.handleAccountStatusChanged)
}

func (s *BillingService) createTransaction(w http.ResponseWriter, r *http.Request) {
	var req CreateTransactionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	transactionID := uuid.New().String()
	
	event := domain.TransactionCreated{
		BaseEvent: types.BaseEvent{
			AggregateID: req.AccountID,
			EventType:   "TransactionCreated",
			Version:     1,
			Timestamp:   time.Now(),
		},
		TransactionID: transactionID,
		AccountID:     req.AccountID,
		Type:          req.Type,
		Amount:        req.Amount,
		Metadata:      req.Metadata,
	}

	err := s.eventStore.SaveEvents(r.Context(), req.AccountID, []types.Event{event}, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"transaction_id": transactionID})
}

func (s *BillingService) completeTransaction(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	transactionID := vars["id"]

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "completed", "transaction_id": transactionID})
}

func (s *BillingService) cancelTransaction(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	transactionID := vars["id"]

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "cancelled", "transaction_id": transactionID})
}

func (s *BillingService) getAccountSummary(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	accountID := types.AggregateID{}

	account, err := s.queryHandler.GetAccount(r.Context(), accountID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	transactions, err := s.queryHandler.GetAccountTransactions(r.Context(), accountID, 10, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	summary := map[string]interface{}{
		"account":      account,
		"transactions": transactions,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(summary)
}

func (s *BillingService) handleAccountCreated(ctx context.Context, event types.Event) error {
	log.Printf("Handling AccountCreated event: %+v", event)
	return nil
}

func (s *BillingService) handleBalanceChanged(ctx context.Context, event types.Event) error {
	log.Printf("Handling BalanceChanged event: %+v", event)
	return nil
}

func (s *BillingService) handleAccountStatusChanged(ctx context.Context, event types.Event) error {
	log.Printf("Handling AccountStatusChanged event: %+v", event)
	return nil
}
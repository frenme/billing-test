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

	"billing-system/internal/eventstore"
	"billing-system/internal/handlers"
	"billing-system/internal/kafka"
	"billing-system/pkg/types"

	"github.com/gorilla/mux"
	"github.com/joho/godotenv"
	_ "github.com/lib/pq"
)

type AccountService struct {
	commandHandler *handlers.CommandHandler
	queryHandler   *handlers.QueryHandler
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

	service := &AccountService{
		commandHandler: commandHandler,
		queryHandler:   queryHandler,
	}

	router := mux.NewRouter()
	service.setupRoutes(router)

	server := &http.Server{
		Addr:    ":8080",
		Handler: router,
	}

	go func() {
		log.Println("Account service starting on :8080")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Fatal("Server forced to shutdown:", err)
	}
}

func (s *AccountService) setupRoutes(router *mux.Router) {
	router.HandleFunc("/accounts", s.createAccount).Methods("POST")
	router.HandleFunc("/accounts/{id}", s.getAccount).Methods("GET")
	router.HandleFunc("/accounts/{id}/balance", s.changeBalance).Methods("POST")
	router.HandleFunc("/accounts/{id}/status", s.changeStatus).Methods("PUT")
	router.HandleFunc("/accounts/{id}/transactions", s.getTransactions).Methods("GET")
	router.HandleFunc("/accounts/{id}/history", s.getBalanceHistory).Methods("GET")
	router.HandleFunc("/users/{userId}/accounts", s.getUserAccounts).Methods("GET")
}

func (s *AccountService) createAccount(w http.ResponseWriter, r *http.Request) {
	var cmd handlers.CreateAccountCommand
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	accountID, err := s.commandHandler.CreateAccount(r.Context(), cmd)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"account_id": accountID.String()})
}

func (s *AccountService) getAccount(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	accountID := types.AggregateID{}

	account, err := s.queryHandler.GetAccount(r.Context(), accountID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(account)
}

func (s *AccountService) changeBalance(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	accountID := types.AggregateID{}

	var cmd handlers.ChangeBalanceCommand
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cmd.AccountID = accountID

	err := s.commandHandler.ChangeBalance(r.Context(), cmd)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func (s *AccountService) changeStatus(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	accountID := types.AggregateID{}

	var cmd handlers.ChangeAccountStatusCommand
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cmd.AccountID = accountID

	err := s.commandHandler.ChangeAccountStatus(r.Context(), cmd)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func (s *AccountService) getTransactions(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	accountID := types.AggregateID{}

	transactions, err := s.queryHandler.GetAccountTransactions(r.Context(), accountID, 50, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(transactions)
}

func (s *AccountService) getBalanceHistory(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	accountID := types.AggregateID{}

	history, err := s.queryHandler.GetAccountBalanceHistory(r.Context(), accountID, 50, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(history)
}

func (s *AccountService) getUserAccounts(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	userID := vars["userId"]

	accounts, err := s.queryHandler.GetAccountsByUser(r.Context(), userID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(accounts)
}
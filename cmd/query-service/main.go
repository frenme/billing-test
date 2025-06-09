package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"billing-system/internal/handlers"
	"billing-system/pkg/types"

	"github.com/gorilla/mux"
	"github.com/joho/godotenv"
	_ "github.com/lib/pq"
)

type QueryService struct {
	queryHandler  *handlers.QueryHandler
	auditManager  *handlers.AuditManager
}

func main() {
	godotenv.Load()

	db, err := sql.Open("postgres", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	queryHandler := handlers.NewQueryHandler(db)
	auditManager := handlers.NewAuditManager(db)

	service := &QueryService{
		queryHandler: queryHandler,
		auditManager: auditManager,
	}

	router := mux.NewRouter()
	service.setupRoutes(router)

	server := &http.Server{
		Addr:    ":8082",
		Handler: router,
	}

	go func() {
		log.Println("Query service starting on :8082")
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

func (s *QueryService) setupRoutes(router *mux.Router) {
	router.HandleFunc("/accounts/{id}/visualization", s.getAccountVisualization).Methods("GET")
	router.HandleFunc("/accounts/{id}/balance-chart", s.getBalanceChart).Methods("GET")
	router.HandleFunc("/accounts/{id}/audit-trail", s.getAuditTrail).Methods("GET")
	router.HandleFunc("/accounts/{id}/rollback-points", s.getRollbackPoints).Methods("GET")
	router.HandleFunc("/dashboard/summary", s.getDashboardSummary).Methods("GET")
	router.HandleFunc("/dashboard/metrics", s.getMetrics).Methods("GET")
}

func (s *QueryService) getAccountVisualization(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	accountID := types.AggregateID{}

	account, err := s.queryHandler.GetAccount(r.Context(), accountID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	transactions, err := s.queryHandler.GetAccountTransactions(r.Context(), accountID, 100, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	balanceHistory, err := s.queryHandler.GetAccountBalanceHistory(r.Context(), accountID, 100, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	visualization := map[string]interface{}{
		"account": account,
		"transactions": transactions,
		"balance_history": balanceHistory,
		"chart_data": s.prepareChartData(balanceHistory),
		"statistics": s.calculateStatistics(transactions, balanceHistory),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(visualization)
}

func (s *QueryService) getBalanceChart(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	accountID := types.AggregateID{}

	daysParam := r.URL.Query().Get("days")
	days := 30
	if daysParam != "" {
		if d, err := strconv.Atoi(daysParam); err == nil {
			days = d
		}
	}

	balanceHistory, err := s.queryHandler.GetAccountBalanceHistory(r.Context(), accountID, days*10, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	chartData := s.prepareTimeSeriesData(balanceHistory, days)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(chartData)
}

func (s *QueryService) getAuditTrail(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	accountID := types.AggregateID{}

	limitParam := r.URL.Query().Get("limit")
	limit := 50
	if limitParam != "" {
		if l, err := strconv.Atoi(limitParam); err == nil {
			limit = l
		}
	}

	offsetParam := r.URL.Query().Get("offset")
	offset := 0
	if offsetParam != "" {
		if o, err := strconv.Atoi(offsetParam); err == nil {
			offset = o
		}
	}

	auditTrail, err := s.auditManager.GetAuditTrail(r.Context(), accountID, limit, offset)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(auditTrail)
}

func (s *QueryService) getRollbackPoints(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	accountID := types.AggregateID{}

	rollbackPoints, err := s.auditManager.GetRollbackPoints(r.Context(), accountID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(rollbackPoints)
}

func (s *QueryService) getDashboardSummary(w http.ResponseWriter, r *http.Request) {
	summary, err := s.queryHandler.GetAccountsSummary(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(summary)
}

func (s *QueryService) getMetrics(w http.ResponseWriter, r *http.Request) {
	metrics := map[string]interface{}{
		"timestamp": time.Now(),
		"system_status": "healthy",
		"uptime": "24h",
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(metrics)
}

func (s *QueryService) prepareChartData(history []handlers.AccountBalanceHistory) map[string]interface{} {
	if len(history) == 0 {
		return map[string]interface{}{
			"labels": []string{},
			"data": []int64{},
		}
	}

	labels := make([]string, len(history))
	data := make([]int64, len(history))

	for i, entry := range history {
		labels[i] = entry.Timestamp.Format("2006-01-02 15:04")
		data[i] = entry.NewBalance
	}

	return map[string]interface{}{
		"labels": labels,
		"data": data,
	}
}

func (s *QueryService) prepareTimeSeriesData(history []handlers.AccountBalanceHistory, days int) map[string]interface{} {
	cutoff := time.Now().AddDate(0, 0, -days)
	
	var filteredHistory []handlers.AccountBalanceHistory
	for _, entry := range history {
		if entry.Timestamp.After(cutoff) {
			filteredHistory = append(filteredHistory, entry)
		}
	}

	return s.prepareChartData(filteredHistory)
}

func (s *QueryService) calculateStatistics(transactions []handlers.TransactionReadModel, history []handlers.AccountBalanceHistory) map[string]interface{} {
	totalTransactions := len(transactions)
	
	var totalIncoming, totalOutgoing int64
	for _, tx := range transactions {
		if tx.Amount > 0 {
			totalIncoming += tx.Amount
		} else {
			totalOutgoing += -tx.Amount
		}
	}

	var currentBalance int64
	if len(history) > 0 {
		currentBalance = history[0].NewBalance
	}

	return map[string]interface{}{
		"total_transactions": totalTransactions,
		"total_incoming":     totalIncoming,
		"total_outgoing":     totalOutgoing,
		"current_balance":    currentBalance,
		"net_change":         totalIncoming - totalOutgoing,
	}
}
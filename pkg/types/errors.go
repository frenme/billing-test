package types

import "fmt"

type DomainError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details string `json:"details,omitempty"`
}

func (e DomainError) Error() string {
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

func NewDomainError(code, message string) DomainError {
	return DomainError{
		Code:    code,
		Message: message,
	}
}

func NewDomainErrorWithDetails(code, message, details string) DomainError {
	return DomainError{
		Code:    code,
		Message: message,
		Details: details,
	}
}

var (
	ErrInsufficientBalance = NewDomainError("INSUFFICIENT_BALANCE", "Insufficient account balance")
	ErrAccountNotActive    = NewDomainError("ACCOUNT_NOT_ACTIVE", "Account is not active")
	ErrInvalidAmount       = NewDomainError("INVALID_AMOUNT", "Invalid transaction amount")
	ErrTransactionExists   = NewDomainError("TRANSACTION_EXISTS", "Transaction already exists")
	ErrAccountNotFound     = NewDomainError("ACCOUNT_NOT_FOUND", "Account not found")
)
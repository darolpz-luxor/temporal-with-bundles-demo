package activity

import (
	"strings"

	"github.com/luxorlabs/temporal-with-bundles/internal/storage"
)

// Activities holds all payment workflow activities and their dependencies.
type Activities struct {
	bundleStore storage.BundleStore
}

func New(bundleStore storage.BundleStore) *Activities {
	return &Activities{bundleStore: bundleStore}
}

// User represents a user eligible for payment.
type User struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// UserBalance represents a user with their owed balance.
type UserBalance struct {
	UserID  string  `json:"user_id"`
	Name    string  `json:"name"`
	Balance float64 `json:"balance"`
}

// SubmittedPayment represents a payment that was submitted to the blockchain.
// At this stage we only know the transaction was sent, not whether it succeeded.
type SubmittedPayment struct {
	UserID string  `json:"user_id"`
	Amount float64 `json:"amount"`
	TxHash string  `json:"tx_hash"`
}

// FailedPayment represents a payment whose blockchain transaction was reverted or failed.
type FailedPayment struct {
	UserID string  `json:"user_id"`
	Amount float64 `json:"amount"`
	TxHash string  `json:"tx_hash"`
	Error  string  `json:"error"`
}

// extractRunID extracts the workflow run ID from a bundle key.
// Keys follow the pattern "payment-workflow:{runID}:{step}".
func extractRunID(bundleKey string) string {
	parts := strings.SplitN(bundleKey, ":", 3)
	if len(parts) < 2 {
		return bundleKey
	}
	return parts[1]
}

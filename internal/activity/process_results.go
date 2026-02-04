package activity

import (
	"context"
	"fmt"
	"math/rand/v2"

	"github.com/luxorlabs/temporal-with-bundles/internal/storage"
	"go.temporal.io/sdk/activity"
)

type ProcessPaymentResultsParams struct {
	SubmittedBundleKey string
}

type ProcessPaymentResultsOutput struct {
	SuccessCount    int
	FailedCount     int
	FailedBundleKey string
}

// ProcessPaymentResults checks the on-chain status of previously submitted payments.
// Since payments are async (blockchain), this activity simulates checking each transaction.
// ~1% of payments are randomly marked as failed to demonstrate the retry/return flow.
func (a *Activities) ProcessPaymentResults(ctx context.Context, params ProcessPaymentResultsParams) (ProcessPaymentResultsOutput, error) {
	logger := activity.GetLogger(ctx)

	var submitted []SubmittedPayment
	if err := a.bundleStore.Load(ctx, params.SubmittedBundleKey, &submitted); err != nil {
		return ProcessPaymentResultsOutput{}, fmt.Errorf("loading submitted payments bundle: %w", err)
	}

	var successCount int
	var failed []FailedPayment
	for _, s := range submitted {
		// ~1% chance of payment failure (mock blockchain confirmation failure)
		if rand.IntN(100) == 0 {
			failed = append(failed, FailedPayment{
				UserID: s.UserID,
				Amount: s.Amount,
				TxHash: s.TxHash,
				Error:  "blockchain transaction reverted",
			})
			logger.Info("payment failed", "user_id", s.UserID, "tx_hash", s.TxHash)
		} else {
			successCount++
		}
	}

	output := ProcessPaymentResultsOutput{
		SuccessCount: successCount,
		FailedCount:  len(failed),
	}

	if len(failed) > 0 {
		bundleKey := storage.BundleKey(extractRunID(params.SubmittedBundleKey), "failed-payments")
		if err := a.bundleStore.Store(ctx, bundleKey, failed); err != nil {
			return ProcessPaymentResultsOutput{}, fmt.Errorf("storing failed payments bundle: %w", err)
		}
		output.FailedBundleKey = bundleKey
		logger.Info("payment results processed with failures", "success", successCount, "failed", len(failed), "failed_bundle_key", bundleKey)
	} else {
		logger.Info("all payments confirmed successfully", "success", successCount)
	}

	return output, nil
}

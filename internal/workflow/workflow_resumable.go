package workflow

import (
	"fmt"
	"time"

	"github.com/luxorlabs/temporal-with-bundles/internal/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// ResumablePaymentWorkflowParams extends the base params with optional bundle keys.
// Each bundle key corresponds to the OUTPUT of an activity. When provided, the
// activity that produces that bundle is skipped and the next activity consumes
// the supplied key directly. This enables manual retries from any point in the
// pipeline by passing bundle keys from a previous (failed) run.
//
// Example: if the workflow failed at ExecutePayments, you can restart it with
// BalancesBundleKey set to the key from the previous run, skipping
// SchedulePayments and RetrieveBalances entirely.
type ResumablePaymentWorkflowParams struct {
	WorkflowRunID string

	// UsersBundleKey is the output of SchedulePayments.
	// When set, SchedulePayments is skipped.
	UsersBundleKey string

	// BalancesBundleKey is the output of RetrieveBalances.
	// When set, SchedulePayments and RetrieveBalances are skipped.
	BalancesBundleKey string

	// SubmittedPaymentsBundleKey is the output of ExecutePayments.
	// When set, the first three activities are skipped.
	SubmittedPaymentsBundleKey string

	// FailedPaymentsBundleKey is the output of ProcessPaymentResults (failed subset).
	// When set, all activities except ReturnMoney are skipped.
	FailedPaymentsBundleKey string
}

// ResumablePaymentWorkflowV1 is the resumable version of the payment workflow.
// It behaves identically to PaymentWorkflowV1 when no bundle keys are provided.
// When bundle keys are provided, it skips the corresponding activities and
// resumes from the next step using data already stored in Redis.
func ResumablePaymentWorkflowV1(ctx workflow.Context, params ResumablePaymentWorkflowParams) error {
	ao := workflow.ActivityOptions{
		ScheduleToCloseTimeout: 5 * time.Minute,
		HeartbeatTimeout:       30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    time.Minute,
			MaximumAttempts:    3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)
	logger := workflow.GetLogger(ctx)
	var a *activity.Activities

	// 1. Schedule payments: select which users will be paid.
	usersBundleKey := params.UsersBundleKey
	if usersBundleKey == "" {
		logger.Info("starting SchedulePayments activity")
		var scheduleResult activity.SchedulePaymentsResult
		err := workflow.ExecuteActivity(ctx, a.SchedulePayments, activity.SchedulePaymentsParams{
			WorkflowRunID: params.WorkflowRunID,
		}).Get(ctx, &scheduleResult)
		if err != nil {
			return fmt.Errorf("schedule payments: %w", err)
		}
		usersBundleKey = scheduleResult.BundleKey
	} else {
		logger.Info("skipping SchedulePayments, using provided bundle key", "bundle_key", usersBundleKey)
	}

	// 2. Retrieve balances: query how much each user is owed.
	balancesBundleKey := params.BalancesBundleKey
	if balancesBundleKey == "" {
		logger.Info("starting RetrieveBalances activity")
		var balancesResult activity.RetrieveBalancesResult
		err := workflow.ExecuteActivity(ctx, a.RetrieveBalances, activity.RetrieveBalancesParams{
			UsersBundleKey: usersBundleKey,
		}).Get(ctx, &balancesResult)
		if err != nil {
			return fmt.Errorf("retrieve balances: %w", err)
		}
		balancesBundleKey = balancesResult.BundleKey
	} else {
		logger.Info("skipping RetrieveBalances, using provided bundle key", "bundle_key", balancesBundleKey)
	}

	// 3. Execute payments: submit blockchain transactions for each user.
	submittedBundleKey := params.SubmittedPaymentsBundleKey
	if submittedBundleKey == "" {
		logger.Info("starting ExecutePayments activity")
		var paymentsResult activity.ExecutePaymentsResult
		err := workflow.ExecuteActivity(ctx, a.ExecutePayments, activity.ExecutePaymentsParams{
			BalancesBundleKey: balancesBundleKey,
		}).Get(ctx, &paymentsResult)
		if err != nil {
			return fmt.Errorf("execute payments: %w", err)
		}
		submittedBundleKey = paymentsResult.BundleKey
	} else {
		logger.Info("skipping ExecutePayments, using provided bundle key", "bundle_key", submittedBundleKey)
	}

	// 4. Process payment results: check if payments confirmed on-chain.
	var failedBundleKey string
	var successCount, failedCount int

	if params.FailedPaymentsBundleKey != "" {
		logger.Info("skipping ProcessPaymentResults, using provided failed bundle key", "bundle_key", params.FailedPaymentsBundleKey)
		failedBundleKey = params.FailedPaymentsBundleKey
		failedCount = -1 // unknown exact count, but > 0
	} else {
		logger.Info("starting ProcessPaymentResults activity")
		var processOutput activity.ProcessPaymentResultsOutput
		err := workflow.ExecuteActivity(ctx, a.ProcessPaymentResults, activity.ProcessPaymentResultsParams{
			SubmittedBundleKey: submittedBundleKey,
		}).Get(ctx, &processOutput)
		if err != nil {
			return fmt.Errorf("process payment results: %w", err)
		}
		successCount = processOutput.SuccessCount
		failedCount = processOutput.FailedCount
		failedBundleKey = processOutput.FailedBundleKey
	}

	// 5. If any payments failed, return the money.
	if failedCount != 0 {
		logger.Info("some payments failed, starting ReturnMoney activity",
			"failed_bundle_key", failedBundleKey,
		)
		var returnResult activity.ReturnMoneyResult
		err := workflow.ExecuteActivity(ctx, a.ReturnMoney, activity.ReturnMoneyParams{
			FailedBundleKey: failedBundleKey,
		}).Get(ctx, &returnResult)
		if err != nil {
			return fmt.Errorf("return money: %w", err)
		}
		logger.Info("workflow completed with refunds",
			"success_count", successCount,
			"returned_count", returnResult.ReturnedCount,
		)
	} else {
		logger.Info("workflow completed, all payments successful",
			"success_count", successCount,
		)
	}

	return nil
}

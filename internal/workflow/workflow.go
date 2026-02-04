package workflow

import (
	"fmt"
	"time"

	"github.com/luxorlabs/temporal-with-bundles/internal/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const TaskQueue = "payment-workflow"

type PaymentWorkflowParams struct {
	WorkflowRunID string
}

// PaymentWorkflowV1 is the simple, linear version of the payment workflow.
// Each activity runs in sequence, passing bundle keys through Redis.
func PaymentWorkflowV1(ctx workflow.Context, params PaymentWorkflowParams) error {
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
	logger.Info("starting SchedulePayments activity")
	var scheduleResult activity.SchedulePaymentsResult
	err := workflow.ExecuteActivity(ctx, a.SchedulePayments, activity.SchedulePaymentsParams{
		WorkflowRunID: params.WorkflowRunID,
	}).Get(ctx, &scheduleResult)
	if err != nil {
		return fmt.Errorf("schedule payments: %w", err)
	}

	// 2. Retrieve balances: query how much each user is owed.
	logger.Info("starting RetrieveBalances activity")
	var balancesResult activity.RetrieveBalancesResult
	err = workflow.ExecuteActivity(ctx, a.RetrieveBalances, activity.RetrieveBalancesParams{
		UsersBundleKey: scheduleResult.BundleKey,
	}).Get(ctx, &balancesResult)
	if err != nil {
		return fmt.Errorf("retrieve balances: %w", err)
	}

	// 3. Execute payments: submit blockchain transactions for each user.
	logger.Info("starting ExecutePayments activity")
	var paymentsResult activity.ExecutePaymentsResult
	err = workflow.ExecuteActivity(ctx, a.ExecutePayments, activity.ExecutePaymentsParams{
		BalancesBundleKey: balancesResult.BundleKey,
	}).Get(ctx, &paymentsResult)
	if err != nil {
		return fmt.Errorf("execute payments: %w", err)
	}

	// 4. Process payment results: check if payments confirmed on-chain.
	logger.Info("starting ProcessPaymentResults activity")
	var processOutput activity.ProcessPaymentResultsOutput
	err = workflow.ExecuteActivity(ctx, a.ProcessPaymentResults, activity.ProcessPaymentResultsParams{
		SubmittedBundleKey: paymentsResult.BundleKey,
	}).Get(ctx, &processOutput)
	if err != nil {
		return fmt.Errorf("process payment results: %w", err)
	}

	// 5. If any payments failed, return the money.
	if processOutput.FailedCount > 0 {
		logger.Info("some payments failed, starting ReturnMoney activity",
			"failed_count", processOutput.FailedCount,
		)
		var returnResult activity.ReturnMoneyResult
		err = workflow.ExecuteActivity(ctx, a.ReturnMoney, activity.ReturnMoneyParams{
			FailedBundleKey: processOutput.FailedBundleKey,
		}).Get(ctx, &returnResult)
		if err != nil {
			return fmt.Errorf("return money: %w", err)
		}
		logger.Info("workflow completed with refunds",
			"success_count", processOutput.SuccessCount,
			"returned_count", returnResult.ReturnedCount,
		)
	} else {
		logger.Info("workflow completed, all payments successful",
			"success_count", processOutput.SuccessCount,
		)
	}

	return nil
}

package main

import (
	"context"
	"flag"
	"log"

	"github.com/google/uuid"
	"github.com/luxorlabs/temporal-with-bundles/internal/config"
	wf "github.com/luxorlabs/temporal-with-bundles/internal/workflow"
	"go.temporal.io/sdk/client"
)

func main() {
	configPath := flag.String("config", "config.toml", "path to config file")
	resumable := flag.Bool("resumable", false, "use the resumable workflow variant")
	usersBundleKey := flag.String("users-bundle", "", "skip SchedulePayments (resumable only)")
	balancesBundleKey := flag.String("balances-bundle", "", "skip RetrieveBalances (resumable only)")
	submittedBundleKey := flag.String("submitted-bundle", "", "skip ExecutePayments (resumable only)")
	failedPaymentsBundleKey := flag.String("failed-bundle", "", "skip ProcessPaymentResults (resumable only)")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("loading config: %v", err)
	}

	temporalClient, err := client.Dial(client.Options{
		HostPort: cfg.Temporal.Address,
	})
	if err != nil {
		log.Fatalf("creating temporal client: %v", err)
	}
	defer temporalClient.Close()

	workflowRunID := uuid.New().String()
	workflowID := "payment-" + workflowRunID

	opts := client.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: wf.TaskQueue,
	}

	var run client.WorkflowRun
	if *resumable {
		run, err = temporalClient.ExecuteWorkflow(
			context.Background(),
			opts,
			wf.ResumablePaymentWorkflowV1,
			wf.ResumablePaymentWorkflowParams{
				WorkflowRunID:              workflowRunID,
				UsersBundleKey:             *usersBundleKey,
				BalancesBundleKey:          *balancesBundleKey,
				SubmittedPaymentsBundleKey: *submittedBundleKey,
				FailedPaymentsBundleKey:    *failedPaymentsBundleKey,
			},
		)
	} else {
		run, err = temporalClient.ExecuteWorkflow(
			context.Background(),
			opts,
			wf.PaymentWorkflowV1,
			wf.PaymentWorkflowParams{
				WorkflowRunID: workflowRunID,
			},
		)
	}
	if err != nil {
		log.Fatalf("starting workflow: %v", err)
	}

	log.Printf("workflow started: WorkflowID=%s RunID=%s", run.GetID(), run.GetRunID())

	if err := run.Get(context.Background(), nil); err != nil {
		log.Fatalf("workflow failed: %v", err)
	}

	log.Println("workflow completed successfully")
}

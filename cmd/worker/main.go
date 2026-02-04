package main

import (
	"context"
	"database/sql"
	"flag"
	"log"

	gcs "cloud.google.com/go/storage"
	"github.com/luxorlabs/temporal-with-bundles/internal/activity"
	"github.com/luxorlabs/temporal-with-bundles/internal/config"
	st "github.com/luxorlabs/temporal-with-bundles/internal/storage"
	wf "github.com/luxorlabs/temporal-with-bundles/internal/workflow"
	"github.com/redis/go-redis/v9"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"google.golang.org/api/option"

	_ "github.com/lib/pq"
)

func main() {
	configPath := flag.String("config", "config.toml", "path to config file")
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

	bundleStore, err := newBundleStore(cfg.Storage)
	if err != nil {
		log.Fatalf("creating bundle store: %v", err)
	}

	activities := activity.New(bundleStore)

	w := worker.New(temporalClient, wf.TaskQueue, worker.Options{})
	w.RegisterWorkflow(wf.PaymentWorkflowV1)
	w.RegisterWorkflow(wf.ResumablePaymentWorkflowV1)
	w.RegisterActivity(activities)

	log.Printf("starting payment workflow worker (storage=%s)...", cfg.Storage.Type)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("running worker: %v", err)
	}
}

func newBundleStore(cfg config.StorageConfig) (st.BundleStore, error) {
	switch cfg.Type {
	case "redis":
		redisClient := redis.NewClient(&redis.Options{
			Addr: cfg.Redis.Address,
		})
		return st.NewRedisBundleStore(redisClient), nil

	case "postgres":
		db, err := sql.Open("postgres", cfg.Postgres.DSN)
		if err != nil {
			return nil, err
		}
		store := st.NewPostgresBundleStore(db)
		if err := store.(*st.PostgresBundleStore).EnsureTable(context.Background()); err != nil {
			return nil, err
		}
		return store, nil

	case "gcs":
		var opts []option.ClientOption
		if cfg.GCS.CredentialsFile != "" {
			opts = append(opts, option.WithCredentialsFile(cfg.GCS.CredentialsFile))
		}
		client, err := gcs.NewClient(context.Background(), opts...)
		if err != nil {
			return nil, err
		}
		return st.NewGCSBundleStore(client, cfg.GCS.Bucket), nil

	default:
		log.Fatalf("unknown storage type: %s", cfg.Type)
		return nil, nil
	}
}

# Temporal with Bundles

A proof-of-concept demonstrating [Temporal](https://temporal.io/) workflows that pass data between activities via external storage (Redis, PostgreSQL, or Google Cloud Storage) instead of Temporal payloads. This keeps workflow payloads small while handling large datasets.

## Architecture

```mermaid
flowchart TD
    subgraph Workflow["PaymentWorkflowV1"]
        A["1. SchedulePayments\nSelect users to be paid"]
        B["2. RetrieveBalances\nQuery each user's owed balance"]
        C["3. ExecutePayments\nSubmit blockchain transactions"]
        D["4. ProcessPaymentResults\nCheck on-chain confirmations\n~1% simulated failure rate"]
        E["5. ReturnMoney\nRefund failed payments"]
        F((Done))

        A -->|bundle key| B
        B -->|bundle key| C
        C -->|bundle key| D
        D -->|all success| F
        D -->|some failed| E
        E --> F
    end
```

### How bundles work

Activities don't pass data directly through Temporal. Instead, each activity writes its output to external storage and returns a small **bundle key** (a string). The next activity reads from that key.

```mermaid
sequenceDiagram
    participant W as Workflow
    participant A1 as SchedulePayments
    participant S as External Storage
    participant A2 as RetrieveBalances

    W->>A1: execute
    A1->>S: Store(key, []User)
    A1-->>W: bundleKey
    W->>A2: execute(bundleKey)
    A2->>S: Load(key) → []User
    A2->>S: Store(key, []UserBalance)
    A2-->>W: bundleKey
```

This pattern avoids Temporal's payload size limits and lets you inspect intermediate data in the storage backend.

### Storage backends

```mermaid
classDiagram
    class BundleStore {
        <<interface>>
        +Store(ctx, key, value) error
        +Load(ctx, key, out) error
    }
    class RedisBundleStore {
        -client *redis.Client
    }
    class PostgresBundleStore {
        -db *sql.DB
        +EnsureTable(ctx) error
    }
    class GCSBundleStore {
        -client *gcs.Client
        -bucket string
    }

    BundleStore <|.. RedisBundleStore
    BundleStore <|.. PostgresBundleStore
    BundleStore <|.. GCSBundleStore
```

The backend is selected via `config.toml`:

```toml
[storage]
type = "redis"   # or "postgres" or "gcs"
```

### Resumable workflow

The project includes two workflow variants:

| Workflow | File | Description |
|----------|------|-------------|
| `PaymentWorkflowV1` | `internal/workflow/payment.go` | Simple linear flow — runs all activities in sequence |
| `ResumablePaymentWorkflowV1` | `internal/workflow/payment_resumable.go` | Same logic, but each step can be skipped by providing a pre-existing bundle key |

The resumable variant allows manual retries from any point in the pipeline:

```mermaid
flowchart LR
    subgraph Params["ResumablePaymentWorkflowParams"]
        P1["UsersBundleKey"]
        P2["BalancesBundleKey"]
        P3["SubmittedPaymentsBundleKey"]
        P4["FailedPaymentsBundleKey"]
    end

    P1 -->|"skip"| S1["SchedulePayments"]
    P2 -->|"skip"| S2["RetrieveBalances"]
    P3 -->|"skip"| S3["ExecutePayments"]
    P4 -->|"skip"| S4["ProcessPaymentResults"]
```

If a workflow fails at step 3, you can restart it with `BalancesBundleKey` from the previous run — steps 1 and 2 are skipped entirely, and execution resumes from step 3 using data already in storage.

## Data types

```mermaid
erDiagram
    User {
        string ID
        string Name
    }
    UserBalance {
        string UserID
        string Name
        float64 Balance
    }
    SubmittedPayment {
        string UserID
        float64 Amount
        string TxHash
    }
    FailedPayment {
        string UserID
        float64 Amount
        string TxHash
        string Error
    }

    User ||--o{ UserBalance : "balance lookup"
    UserBalance ||--o{ SubmittedPayment : "payment submission"
    SubmittedPayment ||--o{ FailedPayment : "on-chain check"
```

## Project structure

```
temporal-with-bundles/
├── cmd/
│   ├── worker/main.go            # Temporal worker process
│   └── starter/main.go           # CLI to trigger a workflow
├── internal/
│   ├── activity/
│   │   ├── activity.go           # Activity struct, data types
│   │   ├── scheduler.go          # SchedulePayments
│   │   ├── balance.go            # RetrieveBalances
│   │   ├── payment.go            # ExecutePayments
│   │   ├── process_results.go    # ProcessPaymentResults
│   │   └── return_money.go       # ReturnMoney
│   ├── config/
│   │   └── config.go             # TOML config loading (Viper)
│   ├── storage/
│   │   ├── bundle.go             # BundleStore interface
│   │   ├── redis.go              # Redis implementation
│   │   ├── postgres.go           # PostgreSQL implementation
│   │   └── gcs.go                # Google Cloud Storage implementation
│   └── workflow/
│       ├── payment.go            # PaymentWorkflowV1
│       └── payment_resumable.go  # ResumablePaymentWorkflowV1
├── config.toml                   # Configuration file
├── docker-compose.yml            # Temporal + Redis + PostgreSQL
├── Makefile
├── go.mod
└── go.sum
```

## Getting started

### Prerequisites

- Go 1.24+
- Docker (or progressive's docker-compose already running)

### Setup

If you already have progressive's `docker-compose` running, all infrastructure is shared — skip to step 2.

```bash
# 1. Start infrastructure (only if progressive is not running)
make up

# 2. Start the worker
make worker

# 3. In another terminal, trigger a workflow
make start
```

Open the Temporal UI to see the workflow execution:
- If using progressive: http://localhost:8081
- If using this project's docker-compose: http://localhost:8080

### Configuration

Edit `config.toml` to switch storage backends:

```toml
[temporal]
address = "localhost:7233"

[storage]
type = "redis"   # "redis", "postgres", or "gcs"

[storage.redis]
address = "localhost:6379"

[storage.postgres]
dsn = "postgres://postgres:postgres@localhost:5432/test?sslmode=disable"

[storage.gcs]
bucket = "your-bucket-name"
credentialsFile = ""  # leave empty for Application Default Credentials
```

### Resumable workflow

```bash
# Run the resumable variant (all activities execute)
go run cmd/starter/main.go -resumable

# Retry from step 3, reusing bundles from a previous run
go run cmd/starter/main.go -resumable -balances-bundle "payment-workflow:<run-id>:user-balances"

# Retry only ReturnMoney
go run cmd/starter/main.go -resumable -failed-bundle "payment-workflow:<run-id>:failed-payments"
```

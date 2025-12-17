# Go Distributed Log Aggregator

A distributed system for collecting, storing, and querying logs using NATS JetStream and PostgreSQL.

For a detailed explanation of how it works, see [ARCHITECTURE.md](ARCHITECTURE.md).


## Prerequisites

- **Go**: 1.21 or later
- **NATS Server**: Executable must be available.
- **PostgreSQL**: Must be running on port 5432.

## Setup

1. **Start Dependencies**
   - Start NATS: `nats-server` (default port 4222)
   - Start PostgreSQL: Ensure it's running on port 5432.

2. **Initialize Database**
   create the logs table:
   ```bash
   psql "postgres://postgres:password@localhost:5432/postgres?sslmode=disable" -f scripts/init.sql
   ```
   *Note: Update the connection string if your credentials differ.*

## Running the Services (Windows)

For the easiest experience, use the provided batch scripts in separate terminals.

1.  **Start NATS Server (with JetStream)**
    *   Open Terminal #1
    *   Run: `.\run_nats.bat`
    *   *Verify: You should see "Starting NATS Server..." and logs indicating JetStream is enabled.*

2.  **Start Storage Worker**
    *   Open Terminal #2
    *   Run: `.\run_worker.bat`
    *   *Verify: It should say "Starting Storage Worker..." and wait for messages.*

3.  **Start Ingestion Service**
    *   Open Terminal #3
    *   Run: `.\run_ingestion.bat`
    *   *Verify: It should say "Starting Ingestion Service on :8080..."*

4.  **Start Query API**
    *   Open Terminal #4
    *   Run: `.\run_api.bat`
    *   *Verify: It should say "Starting Query API on :8081..."*

## Testing the System

### 1. Generate Logs
Use the Log Shipper to simulate traffic.
*   Open a new terminal (or re-use one).
*   Run: `.\run_shipper.bat`
*   Let it run for a few seconds to generate some data, then press `Ctrl+C`.

### 2. Verify Logs (via API)
Open your web browser or use `curl` to query the API.

*   **View Recent Logs:**
    [http://localhost:8081/api/logs](http://localhost:8081/api/logs)
    *(You should see a JSON list of logs)*

*   **Filter by Service:**
    [http://localhost:8081/api/logs?service=payment-service](http://localhost:8081/api/logs?service=payment-service)

### 3. Verify Database (Optional)
Check if rows are in Postgres:
```bash
psql "postgres://postgres:password@localhost:5432/postgres?sslmode=disable" -c "SELECT COUNT(*) FROM logs;"
```

## Running Manually (Non-Windows / Custom)

If you aren't using the batch files:
1.  `nats-server -js`
2.  `go run cmd/ingestion/main.go -port 8080 -nats nats://localhost:4222`
3.  `go run cmd/worker/main.go -nats nats://localhost:4222 -db "YOUR_DB_CONNECTION"`
4.  `go run cmd/api/main.go -port 8081 -db "YOUR_DB_CONNECTION"`

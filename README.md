# Go Distributed Log Aggregator

A distributed system for collecting, storing, and querying logs using NATS JetStream and PostgreSQL.
It now features a **Real-Time Premium Dashboard** and multiple service simulations.

For a detailed explanation of how it works, see [ARCHITECTURE.md](ARCHITECTURE.md).

## Prerequisites
- **Go**: 1.21 or later
- **NATS Server**: Executable must be available.
- **PostgreSQL**: Must be running on port 5432.

## Quick Start (Windows)

### 1. Start Infrastructure
Open separate terminals for each component.

*   **Terminal 1 (NATS)**:
    ```powershell
    .\run_nats.bat
    ```
*   **Terminal 2 (Storage Worker)**:
    ```powershell
    .\run_worker.bat
    ```
*   **Terminal 3 (Ingestion Service)**:
    ```powershell
    .\run_ingestion.bat
    ```
*   **Terminal 4 (Query API & Dashboard)**:
    ```powershell
    .\run_api.bat
    ```

### 2. View the Dashboard
Open your browser to: **[http://localhost:8081](http://localhost:8081)**.
You should see the "Live Log Stream" dashboard waiting for data.

### 3. Run Simulations
Run one or more of these in new terminals to generate traffic.

*   **Order Service** (Fast traffic):
    ```powershell
    .\run_order.bat
    ```
*   **Auth Service** (Medium traffic):
    ```powershell
    .\run_auth.bat
    ```
*   **Payment Service** (Original):
    ```powershell
    .\run_shipper.bat
    ```

Watch the dashboard light up with real-time logs!

## Manual Setup
If you aren't using the batch files:
1.  `nats-server -js`
2.  `go run cmd/ingestion/main.go`
3.  `go run cmd/worker/main.go`
4.  `go run cmd/api/main.go`

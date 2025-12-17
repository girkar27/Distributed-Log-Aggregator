# System Architecture & Flow

This document explains how the Distributed Log Aggregator works from start to finish.

## High-Level Data Flow

```mermaid
graph LR
    A[Log Shipper] -- HTTP POST --> B[Ingestion Service]
    B -- NATS JetStream --> C[NATS Server]
    C -- Async Push --> D[Storage Worker]
    D -- SQL Insert --> E[PostgreSQL]
    F[User/Browser] -- HTTP GET --> G[Query API]
    G -- SQL Select --> E
```

## detailed Step-by-Step Flow

### 1. Log Generation (The Shipper)
*   **What it does:** The 'Shipper' pretends to be a microservice (like a Payment Service) that generates logs.
*   **Action:** It sends a JSON payload via HTTP POST to the Ingestion Service.
*   **URL:** `http://localhost:8080/logs`
*   **Payload Example:**
    ```json
    {
      "service_name": "payment-service",
      "level": "INFO",
      "message": "Payment processed",
      "timestamp": "2025-..."
    }
    ```

### 2. Ingestion (The Gatekeeper)
*   **Service:** `cmd/ingestion` running on port `8080`.
*   **Action:**
    1.  Receives the HTTP request.
    2.  Validates the JSON.
    3.  **Publishes** the message to the **NATS** server.
*   **NATS Details:**
    *   **Subject:** `LOGS.>` (The topic where messages are sent)
    *   **Reliability:** It uses **JetStream**, which persists the message to disk on the NATS server. If NATS is down, the Ingestion service will fail to publish, returning an error to the Shipper (applying backpressure).

### 3. NATS JetStream (The Buffer)
*   **Role:** Acts as a persistent buffer.
*   **Stream Name:** `LOGS`
*   **Retention Policy:** `WorkQueue`. This is critical. It means **once a message is successfully processed by a worker, it is removed**. This prevents handling the same log twice and keeps the stream size manageable.

### 4. Storage Worker (The Processor)
*   **Service:** `cmd/worker`.
*   **Action:**
    1.  Connects to NATS and subscribes to the `LOGS` stream.
    2.  **Buffers** incoming messages in memory (up to 100 messages or 1 second).
    3.  **Writes** the batch to **PostgreSQL** in a single efficient transaction.
    4.  **Acknowledges (Ack)** the messages to NATS only *after* they are safely in the DB.
*   **Why Batching?** Writing to the database 1 record at a time is slow. Batching 100 records makes it much faster.

### 5. Query API (The Viewer)
*   **Service:** `cmd/api` running on port `8081`.
*   **Action:** Provides endpoints to view the data.
*   **Flow:** User requests `GET /api/logs` -> API executes `SELECT * FROM logs` -> Returns JSON.

## Key Technologies

1.  **NATS JetStream:** Ensures no logs are lost even if the Worker is crashed or slow. The logs stay in NATS until the Worker comes back.
2.  **PostgreSQL:** Long-term storage for querying.
3.  **Go Channels & Buffers:** Used in the Worker to handle high throughput efficiently.

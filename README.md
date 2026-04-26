## Maintenance Worker Service

A .NET 9.0 Worker Service designed to process maintenance tickets from a RabbitMQ queue and distribute them across multiple PostgreSQL database shards.

### 🚀 Overview

This service acts as a "Fixer" or backend processor in a maintenance management system. It listens for messages on the `maintenance_jobs` queue, parses the data, and routes the ticket to the appropriate database shard based on the `PropertyId`.

### 🛠 Architecture

- **Worker Service**: Built with `.NET 9.0` using `BackgroundService`.
- **Message Broker**: Uses **RabbitMQ** to receive jobs.
- **Database**: Uses **PostgreSQL** for persistence via **Entity Framework Core**.
- **Sharding Logic**:
  - Tickets with `PropertyId` starting with `5` are routed to **Shard B** (`postgres-shard-b-svc`).
  - All other tickets are routed to **Shard A** (`postgres-svc`).
- **Notifications**: Upon successful processing, it broadcasts a `TICKET_PROCESSED` message to the `job_notifications` queue.

### 📦 Prerequisites

- .NET 9.0 SDK
- RabbitMQ Server
- PostgreSQL (Primary and Shard B instances)

### ⚙️ Configuration

The connection strings and RabbitMQ host are currently configured within `Worker.cs`. 

- **RabbitMQ Host**: `rabbitmq-svc`
- **Shard A**: `Host=postgres-svc;Database=maintenance_db`
- **Shard B**: `Host=postgres-shard-b-svc;Database=maintenance_db_shard_b`

### 🐳 Docker & Kubernetes

The project includes a `Dockerfile` and a Kubernetes `worker-deployment.yaml`.

#### Build the Image
```bash
docker build -t maintenance-worker:v14 .
```

#### Deploy to Kubernetes
```bash
kubectl apply -f worker-deployment.yaml
```

### 📄 License
This project is for internal maintenance processing.
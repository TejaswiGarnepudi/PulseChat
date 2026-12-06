# PulseChat — Distributed Real-Time Chat App

A full-stack real-time messaging application built with **React + Vite**, **Node.js (Express + `ws`)**, **PostgreSQL**, **Redis** (Presence, Cache, Pub/Sub, Streams, Token-Bucket Rate Limiting), and **Nginx**, packaged with **Docker Compose**.

## Architecture

```
Client (React + Vite)
   │
   ├── HTTP (Auth, Conversations, Cursor History) ──► Nginx (:8080) ──► server-1 / server-2 (:3000)
   └── WebSocket (?token=JWT) ──────────────────────► Nginx (:8080) ──► server-1 / server-2 (:3000)
                                                                            │
        ┌───────────────────────────────────────────────────────────────────┼────────────────────────────────────────┐
        ▼                                                                   ▼                                        ▼
  Redis Rate Limiter                                                 Redis Streams (chat:messages)            Redis Pub/Sub (chat:events)
  (Token Bucket Lua)                                                        │                                        ▲
                                                                            ▼                                        │
                                                                    Worker (worker.js) ──► PostgreSQL ──► Redis Cache (latest 50 + unread hash)
```

### Message Flow (Send → Persist → Deliver → Read)
1. **Validate & Rate Limit**: The WebSocket server verifies the JWT during the HTTP upgrade handshake, checks the per-user Redis token bucket (`20` messages / `10s`), and confirms conversation membership.
2. **Queue & Acknowledge**: The server appends the payload to Redis Stream `chat:messages` (`XADD`) and immediately replies with `message.queued`.
3. **Batch Persistence & DLQ**: A separate worker (`server/src/worker.js`) consumes from `chat:messages` via consumer group `chat-workers` (`XREADGROUP`), inserts into PostgreSQL with `ON CONFLICT (sender_id, client_msg_id) DO NOTHING`, updates Redis list/hash caches, `XACK`s the entry, and moves repeated failures to `chat:messages:dlq`.
4. **Cross-Instance Fan-Out**: The worker publishes `message.saved` to Redis Pub/Sub (`chat:events`). Whichever server instance holds the sender's socket emits `message.ack` (`✓`); whichever instance holds the recipient's socket pushes `message.new` and emits `delivery.update` (`✓✓`).
5. **Presence & Read Receipts**: Heartbeats refresh `presence:{userId}` with a 30s Redis TTL; closing the last socket deletes the key and writes `users.last_seen`. Viewing messages emits `message.read` to advance `conversation_members.last_read_message_id` monotonically (`✓✓` blue).

## Quick Start

### Option 1: Full Distributed Stack with Docker Compose
Starts PostgreSQL 16, Redis 7, 2 WebSocket/REST server instances (`server-1`, `server-2`), the stream `worker`, the React frontend, and `nginx` on `http://localhost:8080`:

```bash
docker compose up --build
```

### Option 2: Local Development Without Docker (In-Memory Fallback)
When `DATABASE_URL` and `REDIS_URL` are not set, the backend automatically uses `pg-mem` (executing `server/db/schema.sql`) and an in-memory Redis adapter (supporting TTLs, Streams, Pub/Sub, Lists, and Hashes):

```bash
# Terminal 1 — Backend + embedded stream worker on http://localhost:3000
cd server
npm install
npm start

# Terminal 2 — React + Vite frontend on http://localhost:5173
cd client
npm install
npm run dev
```

### Running Tests
```bash
cd server
npm test
```

## Design Decisions & Trade-Offs
- **Cursor pagination (`id < before`) vs. `OFFSET`**: Keyset cursor pagination uses `idx_messages_conv (conversation_id, id DESC)` in constant index-seek time and prevents duplicate/skipped rows when new messages arrive mid-scroll.
- **Redis Streams + Worker vs. synchronous writes**: Decouples WebSocket ingestion from DB write latency spikes. Trade-off: slight async delay between `message.queued` and `message.ack` (persisted).
- **TTL-based presence (`EX 30`)**: Handles silent network drops (e.g., mobile tunnel/airplane mode) without waiting for TCP timeouts.
- **Per-member `last_read_message_id` pointer**: Avoids `O(members × messages)` per-message receipt rows (`conversation_members.last_read_message_id` only moves forward).
- **Idempotent `client_msg_id` UUID**: `UNIQUE (sender_id, client_msg_id)` makes client retries on reconnect and worker `XAUTOCLAIM` redeliveries safe against duplicates.

## Load Testing (k6)
Run [load-test/k6-chat.js](load-test/k6-chat.js) against the nginx endpoint (`http://localhost:8080`) with `CACHE_ENABLED=true` vs. `CACHE_ENABLED=false` to benchmark your deployment:

```bash
k6 run -e TARGET_VUS=100 load-test/k6-chat.js
k6 run -e TARGET_VUS=500 load-test/k6-chat.js
```

### Option 2: Run the Built-In Node Load Test (No `k6` Required)
```bash
node load-test/node-loadtest.js --url http://localhost:3000 --connections 50 --messages 4
```

To benchmark `OFFSET` vs. keyset cursor pagination directly against PostgreSQL:
```bash
DATABASE_URL=postgresql://chatapp:chatapp_dev_password@localhost:5432/realtime_chat \
  node server/scripts/bench-pagination.js --rows 100000
```

| Connections (VUs) | Cache | Throughput (msg/s) | p95 Ack Latency | p95 History Latency |
| --- | --- | --- | --- | --- |
| 100 | Off / On | TBD (run k6) | TBD | TBD |
| 500 | Off / On | TBD (run k6) | TBD | TBD |
| 1000 | Off / On | TBD (run k6) | TBD | TBD |

## Limitations & Next Steps
- **1-to-1 focus**: Schema supports N members, while UI/creation routes currently enforce 1-to-1 chats.
- **Stream partitioning**: Currently uses a single stream (`chat:messages`); high-throughput deployments can shard by `conversation_id % N` to preserve per-conversation ordering across multiple worker groups.
- **AWS Deployment**: Provisioned in [infra/terraform/](file:///d:/Chat-APP/infra/terraform/) (ECS Fargate, ALB with WebSocket stickiness/idle timeout, RDS PostgreSQL, ElastiCache Redis, SQS + DLQ, Secrets Manager, S3 + CloudFront, CloudWatch alarms, and AWS Budgets). See [infra/terraform/README.md](file:///d:/Chat-APP/infra/terraform/README.md).
- **Interview & Resume Prep**: See [docs/INTERVIEW_GUIDE.md](file:///d:/Chat-APP/docs/INTERVIEW_GUIDE.md) for architecture trade-offs and system design Q&A.

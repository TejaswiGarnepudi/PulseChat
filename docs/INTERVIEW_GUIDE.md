# Interview Prep & Resume Guide

## Core System Design Questions

### 1. Why cursor pagination instead of `OFFSET`, and what happens to `OFFSET` when new messages arrive while scrolling?
`OFFSET N` forces PostgreSQL to scan and discard `N` rows on every page (`O(N)` work), getting slower as history grows. Worse, if new messages arrive while a user scrolls up, row offsets shift—causing `OFFSET` to return duplicate messages across page boundaries. Keyset cursor pagination (`WHERE conversation_id = $1 AND id < $2 ORDER BY id DESC LIMIT 30`) seeks directly into the composite index `idx_messages_conv (conversation_id, id DESC)` in `O(log N)` time and stays stable regardless of new inserts.

### 2. What happens if the worker crashes after reading a message but before saving it?
In Redis Streams, `XREADGROUP` places the entry into the consumer group's Pending Entries List (PEL) and `XACK` is called **only after** the PostgreSQL insert and pub/sub publish succeed. If a worker crashes mid-batch, healthy workers periodically run `XAUTOCLAIM` to reclaim idle pending entries (`claimIdleMs`), and `ON CONFLICT (sender_id, client_msg_id) DO NOTHING` ensures a redelivered message never creates a duplicate row. In SQS, the message reappears after `VisibilityTimeout` and moves to the DLQ after `maxReceiveCount` failures.

### 3. How do you keep messages in order within a conversation, and what order guarantee do you not have across conversations?
Ordering within a conversation is established by the database primary key (`BIGSERIAL id`) assigned on persistence and (when using SQS FIFO) `MessageGroupId = conv-{conversationId}` / single-partition stream consumption. We do **not** guarantee a strict global total order across two unrelated conversations because independent workers/shards may commit transactions in slightly different orders.

### 4. Why does presence use a TTL instead of relying on disconnect events?
Mobile clients losing cellular signal or laptops sleeping abruptly never send a WebSocket `close` frame. Storing `presence:{userId}` with a 30-second TTL (`EX 30`) refreshed by 15-second client heartbeats guarantees stale online states expire automatically without waiting for TCP keepalive timeouts.

### 5. A user is connected to Server A and the recipient to Server B. How does the message get there?
Server A validates, rate-limits, and enqueues the message onto Redis Streams (or SQS). The worker persists it to PostgreSQL and publishes a `message.saved` event to Redis Pub/Sub (`chat:events`). Both Server A and Server B subscribe to `chat:events`: Server A delivers `message.ack` to the sender's local socket, while Server B delivers `message.new` to the recipient's local socket and publishes `delivery.update` back over pub/sub.

### 6. How would you add group chats with 1,000 members, and what becomes expensive?
The schema (`conversations` + `conversation_members`) already supports N members, but fan-out changes:
- **Write/fan-out amplification**: Every message would increment 999 unread hashes and emit 999 pub/sub/WebSocket pushes, plus 1,000 `delivery.update`/`read.update` events would flood the sender.
- **Mitigation**: For large rooms, disable per-recipient delivery/read ticks (or aggregate counts), push only to active room subscribers via per-conversation pub/sub channels (`conv:{id}`) instead of per-user lookups, and lazily compute unread counts from `last_read_message_id` vs. room `last_message_id`.

### 7. What breaks first at 100x load, and what would you change?
Single-node PostgreSQL writes and single-stream worker throughput saturate first, followed by single-instance Redis Pub/Sub fan-out. To scale 100x: shard streams/queues by `conversation_id`, partition/shard `messages` by `conversation_id` (or move to DynamoDB/Cassandra), switch from global `chat:events` pub/sub to sharded Redis Cluster pub/sub or NATS per conversation/user, and scale ECS Fargate tasks horizontally on active WebSocket connection count.

### 8. Why PostgreSQL over DynamoDB (or vice versa)?
PostgreSQL gives relational integrity (`conversation_members` joins, `UNIQUE (sender_id, client_msg_id)` idempotency, transactional 1-to-1 conversation creation) and fast keyset range scans via `(conversation_id, id DESC)`. DynamoDB trades joins for horizontal partition scaling (`PK = conversation_id`, `SK = message_id`), which shines at massive write scale once access patterns are fixed.

### 9. How do you secure the WebSocket connection, and what stops a user from reading another user's conversation?
JWTs are verified during the HTTP `upgrade` handshake (`server/src/ws.js`) before upgrading the socket—invalid or missing tokens receive `HTTP 401` and are destroyed immediately. Every REST and WebSocket action (`GET /conversations/:id/messages`, `message.send`, `message.read`) queries `conversation_members` for `(conversation_id, authenticatedUserId)` and rejects non-members with `403` / `FORBIDDEN`.

---

## Resume Bullets Template (Fill X, Y, N From Your `k6` Run)
- Built a real-time chat app with WebSockets, persistent history, online presence, and sent, delivered, and read receipts, using React, Node.js, PostgreSQL, and Redis.
- Implemented presence with Redis TTL keys and heartbeats, and read receipts with a per-member `last_read_message_id` pointer, avoiding a write per message.
- Added idempotent delivery with client-generated message IDs and a unique constraint, so retries and reconnects never create duplicates.
- Implemented cursor-based pagination with a composite index, cutting history-load p95 latency from X ms to Y ms.
- Decoupled ingestion from persistence with a Redis Streams (and SQS) queue and scaled across N WebSocket servers using Redis Pub/Sub, sustaining X messages per second at p95 under Y ms.
- Provisioned AWS deployment (ECS Fargate, ALB, ElastiCache, RDS PostgreSQL, SQS + DLQ, S3 + CloudFront, CloudWatch alarms) using Terraform.

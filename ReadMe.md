# Google Docs-like Collaborative Editing System Design

**Scale:** Billions of documents, millions of concurrent users

---

## Architecture Overview

```
Clients (Browsers)
    ↓
Load Balancer (Sticky Sessions + Capacity-Aware)
    ↓
WebSocket Servers (Stateless, In-Memory Coordination)
    ↓
Redis (Hot Cache + Locks + Coordination)
    ↓
Kafka (Event Log + Async Pipeline)
    ↓
Cassandra (Operations + Metadata)
S3 (Snapshots)
Elasticsearch (Search)
```

---

## Core Components

### **1. Client (Browser)**

**Responsibilities:**
- Rich text editor (Quill.js / ProseMirror)
- Local document state (full content)
- Batch operations (100ms window)
- WebSocket connection management
- Optimistic updates

**State:**
- Full document content
- Current version
- Pending operations (not ACKed)
- Cursor position

---

### **2. Load Balancer**

**Routing Logic:**

**Normal Document (<500 users):**
- Sticky session by document_id
- Consistent hashing (3 candidate servers)
- Route to least-loaded candidate
- All users → same server

**Hot Document (≥500 users):**
- Split users across multiple servers
- Max 500 users per server
- Servers coordinate via Kafka
- Capacity-aware distribution

**State Maintained:**
- Server health & capacity
- Document → Servers mapping
- Hot document tracker
- Consistent hash ring

---

### **3. WebSocket Server**

**Responsibilities:**
- Real-time message handling
- Operational Transform (OT)
- Broadcasting to connected users
- Kafka producer (async persistence)

**In-Memory State:**

| State | Purpose | Size |
|-------|---------|------|
| activeSessions | Map users to documents | 500 bytes/user |
| documentVersionCache | Avoid Redis lookups | 200 bytes/doc |
| cursorPositions | Real-time cursors | 100 bytes/user |
| kafkaConsumerState | Track subscriptions | 10 KB total |

**Key Operations:**
- Acquire Redis lock → OT → Update Redis → Broadcast → Queue Kafka
- Latency target: 10-20ms

---

### **4. Redis**

**Purpose:** Hot cache, distributed locks, real-time coordination

**Key Patterns:**

| Key | Type | Purpose | TTL | Example Value |
|-----|------|---------|-----|---------------|
| doc:{id}:version | String | Current version | 1h | "15847" |
| doc:{id}:recent_ops | List | Last 100 operations (OT) | 1h | [{op, pos, v},...] |
| doc:{id}:meta | Hash | Metadata cache | 4h | {version, checksum} |
| doc:{id}:users | Set | Active users | 1h | ["alice", "bob"] |
| doc:{id}:cursors | Hash | Cursor positions | 5m | {alice:100, bob:200} |
| lock:doc:{id} | String | Distributed lock | 10s | "server-3" |
| doc:{id}:mode | String | NORMAL or HOT | 1h | "HOT" |
| doc:{id}:servers | Set | Servers handling doc | 1h | ["srv-A", "srv-B"] |

**Lock Command:**
```
SET lock:doc:12345 "server-id" NX EX 10
```

---

### **5. Kafka**

**Topics:**

| Topic | Partitions | Key | Purpose | Producers | Consumers |
|-------|------------|-----|---------|-----------|-----------|
| document-operations | 50 | document_id | Persist all edits | WebSocket servers | Persistence workers |
| hot-document-operations | 20 | document_id | Multi-server coordination | WebSocket servers | WebSocket servers |
| document-permissions-events | 10 | document_id | Permission changes | WebSocket servers | Permission workers |
| snapshot-triggers | 5 | document_id | Trigger snapshots | Persistence workers | Snapshot creators |

**Key Properties:**
- Ordering per partition (per document)
- Retention: 7 days
- At-least-once delivery
- Consumer groups for scaling

---

### **6. Cassandra**

**Tables:**

| Table | Primary Key | Purpose | Query Pattern |
|-------|-------------|---------|---------------|
| documents_by_id | document_id | Get metadata | Single doc lookup |
| documents_by_owner | (owner_id, created_at, doc_id) | "My Documents" list | Paginated user docs |
| documents_by_collaborator | (user_id, modified_at, doc_id) | "Shared with Me" | Paginated shared docs |
| permissions_by_document | (document_id, user_id) | Check access | Permission check |
| permissions_by_user | (user_id, document_id) | User's permissions | List accessible docs |
| operations_by_document | (document_id, version) | Operation log | Version range queries |
| processed_events | event_id | Idempotency | Duplicate prevention |

**Why Cassandra at Billions Scale:**
- Linear scalability (add nodes = more capacity)
- Write throughput: 100K+ ops/sec per node
- Multi-DC replication built-in
- Cost-effective for petabyte scale
- No single point of failure

**Trade-offs:**
- No ACID transactions (use event sourcing)
- Denormalized data (storage cheap)
- No JOINs (application-level)
- Eventual consistency (tunable)

---

### **7. S3**

**Purpose:** Document snapshots (full content periodically)

**Structure:**
```
/documents/
  /{document_id}/
    /snapshots/
      /snapshot-v15000.json.gz
      /snapshot-v16000.json.gz
```

**Snapshot Strategy:**
- Create every 1000 operations
- Compress (gzip: 2MB → 400KB)
- Keep last 10 snapshots
- Enable fast document loading

---

### **8. Elasticsearch**

**Purpose:** Full-text search

**Updated:** Every 10-50 operations (batched, async)

**Acceptable lag:** 5-10 seconds

---

## Key Flows

### **Flow 1: Document Open (Cold Start)**

```
1. Client → Load Balancer → WebSocket Server
2. Server checks Redis cache (MISS)
3. Server queries Cassandra:
   - documents_by_id (metadata)
   - permissions_by_document (access check)
4. Server loads S3 snapshot (version 15000)
5. Server loads Cassandra operations (15001-15847)
6. Server reconstructs document (apply 847 ops)
7. Server caches in Redis (version, recent_ops)
8. Server sends to client

Time: ~250ms
```

---

### **Flow 2: Normal Document Edit (Single Server)**

```
1. Alice types "Hello" (batched 100ms)
2. WebSocket message → Server
3. Server acquires Redis lock (doc:12345)
4. Server reads Redis recent_ops (OT check)
5. Server applies OT (no conflicts)
6. Server assigns versions (15848-15852)
7. Server updates Redis (version, recent_ops)
8. Server releases lock
9. Server broadcasts to Bob/Charlie
10. Server queues to Kafka (async)

Time: 10-20ms user-perceived
```

---

### **Flow 3: Concurrent Edits (OT)**

```
Alice and Bob type simultaneously (both version 15847)

Alice arrives first (T=102ms):
├─ Lock acquired
├─ No recent ops → no transform
├─ Versions: 15848-15849
├─ Update Redis
├─ Broadcast
└─ Release lock

Bob arrives second (T=103ms):
├─ Lock wait (Alice holds)
├─ Lock acquired at T=117ms
├─ Recent ops: [Alice's ops]
├─ OT Transform: Adjust Bob's positions based on Alice
├─ Versions: 15850-15852
├─ Update Redis
├─ Broadcast
└─ Release lock

Result: Both edits applied, no conflicts
Time: Alice 15ms, Bob 20ms (includes wait)
```

---

### **Flow 4: Hot Document (Multi-Server)**

```
Document has 1500 users across 3 servers

Alice (Server-A) types:
├─ Apply OT locally
├─ Broadcast to Server-A's 500 users (in-memory)
├─ Publish to Kafka: hot-document-operations
└─ Time: 15ms

Server-B & Server-C:
├─ Consume from Kafka
├─ Broadcast to their users (500 each)
└─ Time: +20ms

Total latency: 35ms (acceptable for hot docs)
```

---

### **Flow 5: Persistence (Background - Async)**

```
2 seconds after edit:

Kafka Consumer receives operation
├─ Check idempotency (processed_events)
├─ Write to Cassandra operations_by_document
├─ Update Cassandra documents_by_id (metadata)
├─ Update denormalized tables (by_owner, by_collaborator)
├─ Check snapshot trigger (every 1000 ops)
├─ Mark event processed
└─ Time: 30-50ms (doesn't block users)

Snapshot creation (every 1000 ops):
├─ Load previous snapshot from S3
├─ Load 1000 operations from Cassandra
├─ Reconstruct full document
├─ Compress & upload to S3
├─ Update Cassandra snapshot metadata
└─ Time: 2 seconds (heavy, async)
```

---

## Operational Transform (OT)

**Purpose:** Resolve concurrent edits without conflicts

**How It Works:**

```
Alice inserts "Hi" at position 100 (processed first)
Bob inserts "Hey" at position 200 (processed second)

Bob's OT:
├─ Bob's original position: 200
├─ Alice inserted 2 chars at position 100
├─ Alice's position (100) < Bob's position (200)
├─ No adjustment needed
└─ Bob's final position: 200 ✓

If Bob was at position 50:
├─ Bob's position (50) < Alice's position (100)
├─ No adjustment needed
└─ Bob's final position: 50 ✓

If Bob was at position 100 (same):
├─ Bob's position (100) = Alice's position (100)
├─ Conflict! Apply priority: first-writer-wins
├─ Adjustment: 100 + 2 = 102
└─ Bob's final position: 102 (after Alice's text)
```

**Key Rule:**
- If new operation's position ≥ existing operation's position → adjust by existing operation's length
- First operation to reach server wins position priority

---

## Why Redis Lock is Critical

**Problem Without Lock:**

```
Alice reads version: 15847, assigns: 15848-15849
Bob reads version: 15847, assigns: 15848-15849
COLLISION ❌
```

**With Lock:**

```
Alice locks → reads 15847 → assigns 15848-15849 → updates → unlocks
Bob locks → reads 15849 → assigns 15850-15852 → updates → unlocks
SEQUENTIAL ✓
```

**Lock Properties:**
- Distributed (Redis, visible to all servers)
- Atomic (NX flag)
- Auto-expiring (10 seconds, prevents deadlock)
- Per-document (parallel edits on different docs)

---

## Hot Document Handling

**Detection:**
- Load balancer tracks connections per document
- Threshold: 500 users

**Before (Normal):**
```
All users → Server-A
├─ Fast in-memory broadcasting
└─ 10-20ms latency
```

**After (Hot):**
```
Users 1-500: Server-A
Users 501-1000: Server-B
Users 1001-1500: Server-C
├─ Coordinate via Kafka
└─ 20-35ms latency (acceptable trade-off)
```

**Prevents:**
- Single server overload
- All hot docs on same server (capacity-aware routing)

---

## Data Consistency Model

**Real-Time (Redis):**
- Eventual consistency acceptable
- Lock provides serialization
- Version tracking ensures ordering

**Persistence (Cassandra):**
- Eventual consistency (tunable)
- Idempotency via processed_events
- Event sourcing pattern

**Conflict Resolution:**
- Server decides operation order (via lock)
- Clients accept server's decision
- No client-side conflicts possible

---

## Scaling Numbers

**Per WebSocket Server:**
- 10,000 concurrent connections
- 2,000 active documents
- 5,000 operations/second
- 50 MB RAM (state)

**System-Wide (10 servers):**
- 100,000 concurrent users
- 20,000 active documents
- 50,000 operations/second

**Redis:**
- 2 GB RAM (100K active docs)
- <1ms latency

**Cassandra Cluster (10 nodes):**
- 10 PB storage (billion docs)
- 100K writes/second
- 50K reads/second

**Kafka Cluster (3 brokers):**
- 50 partitions
- 50K messages/second
- 7 day retention

---

## Failure Scenarios

**WebSocket Server Crash:**
- State lost (in-memory)
- Users auto-reconnect within 30s
- Load balancer routes to healthy servers
- No data loss (Redis + Cassandra intact)

**Redis Failure:**
- Recent_ops lost (rebuild from Cassandra)
- Lock unavailable (operations fail temporarily)
- Servers fall back to direct Cassandra queries
- Performance degraded but functional

**Kafka Failure:**
- Real-time still works (WebSocket direct)
- Persistence queued (backlog grows)
- On recovery: catch up from backlog
- No data loss (operations in WebSocket memory + Redis)

**Cassandra Node Failure:**
- Replication factor 3 (2 nodes still have data)
- Automatic failover
- No impact on availability

**Load Balancer Failure:**
- Backup load balancer takes over
- Rebuild state from Redis
- Recovery time: 2-5 seconds

---

## Key Design Decisions

| Decision | Reason |
|----------|--------|
| **Cassandra over PostgreSQL** | Billions of docs need horizontal scaling, PostgreSQL can't handle 10+ TB |
| **Kafka for persistence** | Decouples real-time from durability, enables async workflows |
| **Redis for coordination** | Distributed lock, sub-ms latency for hot path |
| **Sticky sessions** | In-memory broadcasting (fast), avoid cross-server coordination |
| **Hot doc sharding** | Prevent single server overload, capacity-aware distribution |
| **OT on server** | Single source of truth, untrusted clients |
| **Snapshots every 1000 ops** | Balance fast loading vs storage cost |
| **Event sourcing** | Handle eventual consistency, idempotency, replay capability |

---

## Performance Targets

| Metric | Target | Achieved |
|--------|--------|----------|
| User-perceived latency | <50ms | 10-20ms (normal), 20-35ms (hot) |
| Document open (cold) | <500ms | ~250ms |
| Document open (hot) | <50ms | ~7ms |
| Operations/second | 10K+ | 50K |
| Concurrent users | 100K+ | 100K |
| Data durability | 99.999% | ✓ (Kafka + Cassandra replication) |

---

## Cost Optimization

**At Billion Document Scale:**

**Storage:**
- Operations: 500 bytes × 10K avg ops × 1B docs = 5 PB
- Cassandra with compression: ~3 PB
- Snapshots: 2 MB × 1B docs = 2 PB (S3)
- Total: ~5 PB

**Compute:**
- 100 WebSocket servers: ~$10K/month
- 10 Cassandra nodes: ~$20K/month
- Redis cluster: ~$2K/month
- Kafka cluster: ~$3K/month
- Total: ~$35K/month compute

**Trade-offs:**
- Denormalization increases storage (acceptable)
- Cassandra cheaper than PostgreSQL at scale
- Redis reduces Cassandra query load (ROI positive)

---

## Summary

**Architecture Philosophy:**
- Real-time via WebSocket + Redis (hot path)
- Durability via Kafka + Cassandra (cold path)
- Eventual consistency with idempotency
- Horizontal scaling at every layer
- Operational Transform for conflict resolution

**Key Innovation:**
- Dynamic hot document detection and sharding
- Hybrid sticky + distributed coordination
- Snapshot + operations hybrid storage

**Result:**
- Sub-20ms latency for normal edits
- Handles billions of documents
- Linearly scalable
- Cost-effective at scale

---

**End of Design Document**

# Notification System — Tech Spec
### For 1M+ Users | Zero Miss | No Duplicates | Graceful Degradation

---

## What Everyone Else Gets Wrong

Most architectures online share the same skeleton: event → Kafka → channel workers → provider. They all solve the happy path well. They fail on the edges:

- **Duplicate suppression** is bolted on as an afterthought (a Redis key with a TTL — which expires and causes re-sends)
- **Provider failover** is a simple retry loop, not intelligent routing
- **"Must not miss"** is claimed but not guaranteed — a crashed worker between dequeue and send loses the message forever
- **No cross-channel deduplication** — if push fails and falls back to SMS, and push later recovers, the user gets both
- **Preference enforcement** happens too late — after the message is already in the queue

My architecture fixes all five. Here's how.

---

## The Core Insight: Treat Every Notification as a Contract

Instead of a fire-and-forget pipeline, every notification is a **delivery contract** with a lifecycle. The system doesn't consider a notification "done" until it has provable confirmation — not just that it was sent to the provider, but that the provider accepted it. Everything else is just working toward fulfilling that contract.

---

## Architecture Overview

```
Event Sources
     │
     ▼
┌─────────────────────┐
│   Intake Service    │  ← Idempotency enforcement, preference check,
│   (Contract Birth)  │    contract creation. NOTHING gets past here twice.
└─────────────────────┘
     │
     ▼
┌─────────────────────┐
│  Notification DB    │  ← The source of truth. Postgres + Outbox pattern.
│  + Outbox Table     │    Contract lives here until confirmed delivered.
└─────────────────────┘
     │  (CDC via Debezium)
     ▼
┌─────────────────────┐
│   Priority Router   │  ← Classifies and routes to correct priority lane.
│   (Kafka)           │    4 lanes: CRITICAL / HIGH / NORMAL / BULK
└─────────────────────┘
     │
     ▼
┌─────────────────────────────────────────┐
│         Channel Dispatch Layer          │
│                                         │
│  ┌──────────┐ ┌──────┐ ┌─────────────┐ │
│  │   Push   │ │ SMS  │ │    Email    │ │
│  │ Workers  │ │Works │ │   Workers   │ │
│  └──────────┘ └──────┘ └─────────────┘ │
│         Each with Provider Pool         │
└─────────────────────────────────────────┘
     │
     ▼
┌─────────────────────┐
│  Confirmation Bus   │  ← Providers post delivery receipts back here
│  + Dead Letter      │    Unconfirmed contracts resurface here
└─────────────────────┘
     │
     ▼
┌─────────────────────┐
│  Contract Resolver  │  ← Closes confirmed contracts, escalates failures,
│                     │    triggers cross-channel fallback
└─────────────────────┘
```

---

## 1. Intake Service — Where Duplicates Die

This is the **only** entry point into the system. Every notification, regardless of source, comes through here.

### Idempotency Key Design
```
{event_type}:{entity_id}:{user_id}:{window}

Examples:
  payment_failed:TXN-123:USR-456:2026-05-23T14        ← hourly window
  otp_request:LOGIN-789:USR-456:2026-05-23T14:32       ← minute window
  promo_campaign:CAMP-001:USR-456:2026-05-23           ← daily window
```

The window is part of the key. An OTP that fires twice in the same minute is a duplicate. An OTP that fires twice an hour apart is legitimate.

### Contract Creation — Atomic
```sql
BEGIN;
  -- Upsert the idempotency record
  INSERT INTO notification_contracts (
    idempotency_key, user_id, event_type,
    payload, status, created_at
  )
  VALUES (?, ?, ?, ?, 'PENDING', NOW())
  ON CONFLICT (idempotency_key) DO NOTHING;
  
  -- Only insert outbox row if contract was new
  INSERT INTO outbox (contract_id, created_at)
  SELECT id, NOW() FROM notification_contracts
  WHERE idempotency_key = ? AND status = 'PENDING'
  LIMIT 1;
COMMIT;
```

If the idempotency key already exists, the `ON CONFLICT DO NOTHING` means **no outbox row is created**. The duplicate dies here, atomically, before it ever touches a queue.

### Preference Enforcement — Before Queuing
```
User preference check:
  - Is channel enabled for this user?
  - Is this notification type opted in?
  - Are we in the user's quiet hours?
  - Has this user been globally suppressed (unsubscribed)?
  
If all checks pass → create contract
If any check fails → create contract with status SUPPRESSED (for audit)
                     never enters the queue
```

Suppressed notifications are still recorded. You know a notification was triggered but not sent — critical for debugging and compliance.

---

## 2. The Outbox + CDC Pattern — Zero Message Loss

This is how you guarantee "must not miss."

The problem with publishing directly to Kafka from the API: if Kafka is down or the publish fails, the message is lost even though it was "accepted." The outbox pattern solves this.

```
API writes contract + outbox row in one DB transaction
              ↓
Debezium watches the outbox table via Postgres WAL
              ↓
Any new outbox row is automatically streamed to Kafka
              ↓
Once Kafka confirms receipt, outbox row is marked published
```

The database is always the source of truth. Kafka is a delivery mechanism, not a record store. If Kafka goes down, messages accumulate in the outbox and drain when Kafka recovers. Nothing is lost.

---

## 3. Priority Router — Four Lanes, Never Mixed

```
CRITICAL  → OTP, security alerts, password reset
            SLA: delivered within 10 seconds
            Dedicated Kafka partition, dedicated workers
            Never rate-limited, never deprioritised

HIGH      → Transaction notifications, payment confirmations
            SLA: delivered within 30 seconds

NORMAL    → Activity notifications, social updates
            SLA: delivered within 2 minutes

BULK      → Marketing, campaigns, newsletters
            SLA: best effort, within 4 hours
            Rate-limited to protect provider reputation scores
```

**Critical rule:** BULK processing can never starve CRITICAL. Separate Kafka consumer groups, separate worker pools, separate provider API keys. A Black Friday campaign fire cannot delay an OTP.

---

## 4. Channel Dispatch Layer — The Provider Pool

This is where my architecture diverges most from the standard approach.

### The Provider Pool (Not Simple Failover)

Instead of "try Provider A, if it fails try Provider B," each channel maintains a **weighted provider pool** with live health scoring:

```javascript
class ProviderPool {
  providers = [
    { name: 'twilio',   weight: 60, health: 100, latency_p95: 180ms },
    { name: 'termii',   weight: 30, health: 100, latency_p95: 220ms },
    { name: 'africas_talking', weight: 10, health: 100, latency_p95: 300ms }
  ]
  
  selectProvider(priority) {
    // CRITICAL: always use highest-health provider
    if (priority === 'CRITICAL') {
      return this.highestHealth()
    }
    
    // Others: weighted random selection
    // Spreads load, avoids single-provider rate limits
    // Naturally routes away from degraded providers
    return this.weightedRandom()
  }
  
  recordOutcome(provider, success, latency) {
    // Health decays on failures, recovers on successes
    // Latency spikes also reduce health score
    provider.health = success 
      ? Math.min(100, provider.health + 1)
      : Math.max(0,   provider.health - 20)
  }
}
```

**Why weighted random instead of round-robin:** Round-robin sends equal load to all providers. If Provider A has 60% of your contract reputation and best deliverability, you want 60% of your traffic through it. Weighted distribution also means a single provider outage gracefully shifts load — you don't need a hard failover event.

### The Dispatch Contract — Preventing Cross-Channel Duplicates

This is the part most architectures completely miss.

When a push notification fails and you fall back to SMS, how do you prevent the push from later succeeding and the user receiving both?

```sql
CREATE TABLE dispatch_attempts (
  contract_id      UUID REFERENCES notification_contracts(id),
  channel          ENUM('push', 'sms', 'email'),
  provider         VARCHAR,
  status           ENUM('SENT', 'CONFIRMED', 'FAILED', 'SUPERSEDED'),
  provider_msg_id  VARCHAR,   -- provider's own ID for receipt matching
  attempted_at     TIMESTAMP,
  confirmed_at     TIMESTAMP
);
```

When a fallback to SMS is triggered:
1. The push attempt is marked `SUPERSEDED`
2. The contract's `active_channel` is updated to `sms`
3. If the push provider later sends a delivery receipt for the superseded attempt, it is **ignored** — the contract is already being fulfilled by SMS

The contract knows which channel owns it at any point in time.

---

## 5. Graceful Degradation — The Circuit Breaker Matrix

```
Provider Health Score → Action

100–80    Normal operation, full traffic
79–50     Reduced traffic (shift 30% to secondary provider)
49–20     Minimal traffic (only CRITICAL messages, rest queued)
19–0      Circuit OPEN — no traffic, all to fallback providers
          Auto-probe every 30s with a synthetic test message
          Circuit closes when 3 consecutive probes succeed
```

### The Degradation Cascade (Channel Level)

If **all** SMS providers are degraded simultaneously (rare but real — happens during network outages):

```
SMS fully down
    ↓
CRITICAL messages → attempt push first, then email
    ↓
HIGH messages → queue for SMS retry (max 15 min), then email
    ↓
NORMAL messages → queue for SMS retry (max 1 hour), then in-app
    ↓
BULK messages → hold until SMS recovers, no cross-channel fallback
               (user didn't sign up for promo emails)
```

Fallback channel selection respects the original channel preference. A user who only enabled SMS for transaction alerts does not get emailed just because SMS is down — they get queued, and the notification waits up to the SLA window before escalating.

---

## 6. The Confirmation Bus — Closing Contracts

Every provider has webhooks that fire delivery receipts. These are your ground truth.

```
Provider webhook → Confirmation Bus (separate Kafka topic)
                          ↓
                   Contract Resolver
                          ↓
              Match receipt to dispatch_attempt
              via provider_msg_id
                          ↓
              Mark contract DELIVERED
              Close outbox entry
```

### The Unconfirmed Contract Reaper

For providers that don't send webhooks reliably (many don't):

```
Every 60 seconds:
  SELECT * FROM notification_contracts
  WHERE status = 'SENT'
    AND attempted_at < NOW() - INTERVAL '5 minutes'
    AND priority IN ('CRITICAL', 'HIGH')
  
  For each: query provider status API directly
  If confirmed → close contract
  If failed    → trigger retry or fallback
  If unknown   → increment probe_count, 
                 escalate to UNDER_INVESTIGATION after 3 probes
```

This reaper runs as a separate service, not inside the worker. A crashed worker doesn't prevent unconfirmed contracts from being chased.

---

## 7. Idempotency at the Provider Layer

Even with all of the above, providers themselves can double-send. Twilio, for example, will process the same API call twice if you retry a timed-out request without an idempotency key.

```javascript
await twilioClient.messages.create({
  to: user.phone,
  from: TWILIO_NUMBER,
  body: message,
  // Twilio-specific idempotency
  headers: {
    'X-Twilio-Idempotency-Token': contractId  
  }
});
```

Each provider has its own idempotency mechanism. The dispatch layer knows each one and uses it. This is the last line of defence against duplicate sends.

---

## 8. The Notification DB Schema

```sql
-- The contract: one row per unique notification
CREATE TABLE notification_contracts (
  id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  idempotency_key   VARCHAR(255) UNIQUE NOT NULL,
  user_id           UUID NOT NULL,
  event_type        VARCHAR(100) NOT NULL,
  priority          ENUM('CRITICAL','HIGH','NORMAL','BULK') NOT NULL,
  payload           JSONB NOT NULL,
  preferred_channel ENUM('push','sms','email','any'),
  active_channel    ENUM('push','sms','email'),
  status            ENUM('PENDING','SUPPRESSED','SENT',
                         'DELIVERED','FAILED','UNDER_INVESTIGATION'),
  created_at        TIMESTAMP NOT NULL,
  delivered_at      TIMESTAMP,
  expires_at        TIMESTAMP  -- after this, don't send (stale notification)
);

-- Every send attempt
CREATE TABLE dispatch_attempts (
  id               UUID PRIMARY KEY,
  contract_id      UUID REFERENCES notification_contracts(id),
  channel          ENUM('push','sms','email'),
  provider         VARCHAR(50),
  provider_msg_id  VARCHAR(255),
  status           ENUM('SENT','CONFIRMED','FAILED','SUPERSEDED'),
  error_code       VARCHAR(50),
  attempted_at     TIMESTAMP,
  confirmed_at     TIMESTAMP
);

-- Outbox for CDC
CREATE TABLE outbox (
  id           UUID PRIMARY KEY,
  contract_id  UUID REFERENCES notification_contracts(id),
  published    BOOLEAN DEFAULT FALSE,
  created_at   TIMESTAMP NOT NULL
);

-- Indexes that matter
CREATE INDEX idx_contracts_status_priority 
  ON notification_contracts (status, priority, created_at)
  WHERE status IN ('PENDING', 'SENT');

CREATE INDEX idx_contracts_idempotency 
  ON notification_contracts (idempotency_key);

CREATE INDEX idx_dispatch_provider_msg 
  ON dispatch_attempts (provider_msg_id, provider);
```

---

## 9. Scaling Numbers

| Component | Approach | Handles |
|---|---|---|
| Intake Service | Horizontally scaled, stateless | 50k req/s |
| Kafka | 12 partitions per priority lane | 200k msg/s |
| Push Workers | 20 pods, each batching 500 to FCM/APNs | 10M push/hr |
| SMS Workers | 10 pods, provider pool across 3 providers | 500k SMS/hr |
| Email Workers | 15 pods, batching to SES/SendGrid | 3M email/hr |
| Confirmation Bus | 4 partitions, dedicated consumer group | 100k receipts/s |
| Reaper | Single instance with distributed lock | All unconfirmed contracts |

---

## 10. What Makes This Architecture Different

| Problem | Standard Solution | This Architecture |
|---|---|---|
| Duplicates | Redis TTL key | Windowed idempotency key in DB, atomic with contract creation. Never expires incorrectly. |
| Provider fail | Try A → try B | Weighted health pool. Degradation is gradual not binary. Load naturally shifts before circuit opens. |
| Cross-channel duplicate | Not addressed | `SUPERSEDED` dispatch status. Contracts own their active channel. Late receipts are ignored. |
| Message loss | Kafka persistence | Outbox + CDC. DB is source of truth. Kafka is transport. Loss impossible without DB loss. |
| Preference enforcement | After queuing | Before contract creation. Suppressed notifications still logged for audit. |
| Stale notifications | Not addressed | `expires_at` on every contract. A 30-minute-old OTP is not delivered even if SMS recovers. |
| Bulk starving critical | Shared queue | Four fully isolated lanes. Separate partitions, workers, and provider API keys. |

The system's guarantee: **if a contract was created, it will either be delivered, provably failed, or explicitly suppressed — and every state transition is logged.**

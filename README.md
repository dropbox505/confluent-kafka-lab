# Account Center — Confluent Kafka Lab

> Event-driven banking platform built with Spring Boot 4.2 & Confluent Kafka.  
> Demonstrates account lifecycle management, multi-consumer pipelines, dead-letter queue retry, notification dispatch, and tamper-evident audit logging — all in one production-style application.

---

## Table of Contents

- [Overview](#overview)
- [Tech Stack](#tech-stack)
- [Architecture](#architecture)
- [End-to-End Flow](#end-to-end-flow)
- [Kafka Topics](#kafka-topics)
- [Project Structure](#project-structure)
- [Database Schema](#database-schema)
- [Key Features](#key-features)
- [Configuration](#configuration)
- [Getting Started](#getting-started)
- [API Reference](#api-reference)
- [Pages & UI](#pages--ui)

---

## Overview

Account Center is a single Spring Boot application that acts as both **Kafka producer** and **multi-consumer** for an account lifecycle domain. When an account event is produced (create, status change, batch generate), three independent consumer pipelines react to it in parallel:

| Consumer | Responsibility |
|---|---|
| **Account Consumer** | Persists the account to PostgreSQL, then fans-out a Notification event and an Audit event |
| **Notification Consumer** | Dispatches EMAIL / SMS / PUSH notifications; records every attempt in `notification_history` |
| **Audit Consumer** | Writes an append-only audit entry to `audit_log` |

Failed messages route automatically to a Dead Letter Topic (DLT), are persisted in `kafka_dlq`, and are replayed by a scheduled retry relay — with exponential back-off.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Runtime | Java 21 |
| Framework | Spring Boot 4.2 |
| Messaging | Apache Kafka (Confluent Cloud) |
| Database | PostgreSQL (Layerbase Cloud) |
| Migrations | Flyway 10 |
| ORM | Spring Data JDBC |
| UI | Thymeleaf 3.1 + Vanilla JS (Canvas 2D) |
| Validation | Jakarta Bean Validation |
| Observability | Spring Boot Actuator · Micrometer · Prometheus |
| API Docs | SpringDoc OpenAPI 3 (Swagger UI) |
| Build | Maven 3 |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        Account Center (Spring Boot)                     │
│                                                                         │
│  ┌──────────────┐    produces     ┌────────────────────┐               │
│  │  REST / UI   │ ─────────────► │  accounts-topic    │               │
│  │  Controller  │                 └────────────────────┘               │
│  └──────────────┘                          │                            │
│                                            │  consumes                  │
│                            ┌───────────────┼──────────────────┐        │
│                            ▼               ▼                  ▼        │
│                   ┌─────────────┐  ┌──────────────┐  ┌──────────────┐ │
│                   │  Account    │  │ Notification │  │   Audit      │ │
│                   │  Consumer   │  │  Consumer    │  │  Consumer    │ │
│                   └──────┬──────┘  └──────┬───────┘  └──────┬───────┘ │
│                          │                │                  │         │
│                   saves  │    produces    │  saves           │  saves  │
│                          ▼               ▼                  ▼         │
│                   ┌──────────┐   ┌──────────────┐   ┌────────────┐   │
│                   │accounts  │   │notification  │   │ audit_log  │   │
│                   │processed │   │  -topic      │   └────────────┘   │
│                   │_events   │   └──────────────┘                     │
│                   └──────────┘                                         │
│                                                                         │
│  ┌────────────────────────────────────────────────────────────────┐    │
│  │                     Error / Retry Path                         │    │
│  │                                                                │    │
│  │  accounts-topic ──(error)──► accounts-topic.DLT               │    │
│  │                                        │                       │    │
│  │                              DLT Listener ──► kafka_dlq (DB)   │    │
│  │                                                     │          │    │
│  │                              Retry Scheduler ───────┘          │    │
│  │                                        │                       │    │
│  │                              accounts-topic.retry              │    │
│  │                                        │                       │    │
│  │                              Retry Relay ──► accounts-topic    │    │
│  └────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## End-to-End Flow

### 1. Account Event Produced

A user creates an account via the UI form or REST API, or bulk-generates accounts via the Generate page.

```
POST /api/accounts          → AccountController
                            → AccountService.createAccount()
                            → AccountProducerService.publish(AccountDto)
                            → accounts-topic  (key = account_number)
```

Each message carries Kafka headers: `event-id`, `event-type`, `correlation-id`, `source`, `timestamp`.

---

### 2. Account Consumer — Main Pipeline

```
accounts-topic
    └── AccountConsumerService.processAccount()
            │
            ├─ 1. Validate payload (Jakarta Bean Validation)
            │       └── invalid → throw ConstraintViolationException → routes to DLT
            │
            ├─ 2. Idempotency check
            │       └── processedAccountEventRepository.insertIfAbsent(event_id)
            │               └── duplicate → skip (already processed)
            │
            ├─ 3. Upsert account
            │       └── AccountService.upsert(AccountDto) → accounts table
            │
            ├─ 4. Fan-out: publish NotificationEvent
            │       └── NotificationProducerService → notification-topic
            │
            └─ 5. Fan-out: write AuditEvent
                    └── AuditService → audit-topic
```

All three steps (upsert + notification + audit) execute inside a single `@Transactional` boundary.  
The notification publish is registered as an `afterCommit` synchronization so the event is only sent if the DB transaction commits successfully.

---

### 3. Notification Consumer

```
notification-topic
    └── NotificationConsumerService.processNotification()
            │
            ├─ 1. Idempotency check on event_id
            │
            ├─ 2. Route by channel (from NotificationChannelProperties)
            │       ├── EMAIL → EmailNotificationService
            │       ├── SMS   → SmsNotificationService
            │       └── PUSH  → PushNotificationService
            │
            └─ 3. Persist result → notification_history
                        status: SENT | FAILED | SKIPPED
```

Channels are configured via `app.notification.enabled-channels` (default: `[EMAIL]`).

---

### 4. Audit Consumer

```
audit-topic
    └── AuditConsumerService.processAudit()
            │
            └─ Idempotent insert → audit_log
                    category: ACCOUNT | NOTIFICATION | SYSTEM
```

The audit log is append-only — no UPDATE or DELETE is ever issued against it.

---

### 5. DLT & Retry Path

```
accounts-topic processing fails
    │
    └── Spring Kafka error handler → accounts-topic.DLT
                                            │
                                    KafkaDlqListener
                                            │
                                    KafkaDlqPersistenceService
                                            │
                                    kafka_dlq (status = READY)
                                            │
                                    KafkaRetryScheduler (every 1s)
                                            │
                                    KafkaRetryBackoffPolicy
                                    (exponential: 2s → 5m, max 5 attempts)
                                            │
                                    SET status = IN_FLIGHT (lease acquired)
                                            │
                                    accounts-topic.retry
                                            │
                                    KafkaRetryRelay (listener)
                                            │
                                    Re-publishes raw bytes → accounts-topic
                                            │
                                    SET status = PUBLISHED  (or EXHAUSTED)
```

After `max-attempts` (default 5) the row becomes `EXHAUSTED` / `QUARANTINED` and requires manual intervention via the DLQ monitoring UI.

---

## Kafka Topics

| Topic | Purpose | Partitions |
|---|---|---|
| `accounts-topic` | Primary account lifecycle events | configurable |
| `accounts-topic.DLT` | Dead letters from the account consumer | configurable |
| `accounts-topic.retry` | Messages queued for DLT replay | configurable |
| `notification-topic` | Notification fan-out events | configurable |
| `audit-topic` | Audit trail events | configurable |

---

## Project Structure

```
src/main/java/com/cflt/account/lab/
│
├── config/                        Kafka producer/consumer configs,
│                                  NotificationChannelProperties
│
├── controller/                    MVC + REST controllers, NavigationAdvice
│
├── dto/                           AccountDto, NotificationEvent, AuditEvent,
│                                  AccountCreationDto, AccountGenerationDto
│
├── entity/                        JPA / JDBC entities (Account, AuditLog,
│                                  NotificationHistory, ProcessedAccountEvent)
│
├── enums/                         AccountStatus, AccountType, NotificationChannel,
│                                  NotificationStatus, AuditEventCategory
│
├── exception/                     Global exception handler, domain exceptions
│
├── kafka/
│   ├── account/                   Producer, Consumer, AccountService,
│   │                              AccountGeneratorService
│   ├── audit/                     AuditConsumerService, AuditService
│   ├── dlq/                       KafkaDlqListener, KafkaDlqPersistenceService,
│   │                              KafkaLagMonitor
│   ├── monitor/                   MonitoringDashboardService,
│   │                              MonitoringMetricsService
│   ├── notification/              NotificationConsumerService,
│   │                              NotificationProducerService,
│   │                              Email/SMS/PushNotificationService
│   └── retry/                     KafkaRetryRelay, KafkaRetryScheduler,
│                                  KafkaRetryBackoffPolicy
│
├── repository/                    Spring Data JDBC repositories
│
└── web/                           ApiLatencyInterceptor, MonitoringWebConfig

src/main/resources/
├── db/migration/                  Flyway V1–V5 SQL migrations
├── static/css/                    accounts.css (single stylesheet)
├── static/js/                     account-status-chart.js, monitoring-dashboard.js
├── templates/
│   ├── accounts/                  dashboard, create, lookup, details,
│   │                              generate, results, not-found
│   ├── audit/                     log, detail
│   ├── monitoring/                dashboard, events, dlq, dlq-detail
│   ├── notifications/             history, detail
│   └── fragments/                 navigation
├── application.yml                Base config (topics, actuator, OpenAPI)
├── application-dev.yml            Dev profile (DB, Kafka credentials, HikariCP)
└── banner.txt                     Startup banner
```

---

## Database Schema

```
accounts                        — Core account records (soft-delete)
processed_account_events        — Idempotency store (one row per event_id)
kafka_dlq                       — Dead-letter queue with retry state machine
notification_history            — Every notification attempt (EMAIL/SMS/PUSH)
audit_log                       — Append-only tamper-evident audit trail
```

Managed by **Flyway** — migrations run automatically on startup.  
Standalone create scripts are in `db/create-scripts/`.

### Entity Relationship

```
accounts (account_id PK)
    │
    ├── processed_account_events (event_id PK)   ← idempotency
    │
    └── notification_history (id PK, event_id UNIQUE)
    │
    └── audit_log (id PK, audit_id UNIQUE)
    │
    └── kafka_dlq (dlq_id IDENTITY PK)           ← DLT messages
```

---

## Key Features

### Idempotent Consumers
Every consumer uses `insertIfAbsent(event_id)` before processing.  
Duplicate Kafka deliveries are silently skipped — no double-writes.

### Exactly-Once Account Upsert
The account consumer wraps DB upsert + notification publish + audit write in a single `@Transactional` block. The notification Kafka message is published only in `afterCommit` to prevent phantom events on rollback.

### DLQ Retry State Machine

```
READY → IN_FLIGHT → PUBLISHED
                 └→ EXHAUSTED → QUARANTINED
```

Exponential back-off: `initial-delay=2s`, doubling each attempt, capped at `max-delay=5m`.  
Lease-based locking prevents concurrent relay instances from double-publishing the same row.

### Account Status Tracking
Six statuses with lifecycle rules: `PENDING → ACTIVE → DORMANT / FROZEN / SUSPENDED → CLOSED`.  
The dashboard renders an animated area chart of status distribution (Canvas 2D, HiDPI-aware).

### Multi-Channel Notifications
Channels are toggled via config — no code changes needed to enable/disable EMAIL, SMS, or PUSH.

---

## Configuration

| Property | Default | Description |
|---|---|---|
| `spring.kafka.topics.accounts` | `accounts-topic` | Main account topic |
| `spring.kafka.topics.accounts-dlt` | `accounts-topic.DLT` | Dead letter topic |
| `spring.kafka.topics.notification` | `notification-topic` | Notification fan-out |
| `spring.kafka.topics.audit` | `audit-topic` | Audit trail topic |
| `app.kafka.retry.max-attempts` | `5` | Max DLT retry attempts |
| `app.kafka.retry.initial-delay` | `2s` | First retry back-off |
| `app.kafka.retry.max-delay` | `5m` | Max retry back-off |
| `app.kafka.retry.lease-duration` | `5m` | IN_FLIGHT lease duration |
| `app.notification.enabled-channels` | `[EMAIL]` | Active notification channels |
| `app.kafka.consumer.log-full-payload` | `false` | Log full message payloads |

Required environment variables (no defaults for secrets):

```bash
SPRING_DATASOURCE_URL
SPRING_DATASOURCE_USERNAME
SPRING_DATASOURCE_PASSWORD
KAFKA_BOOTSTRAP_SERVERS
KAFKA_USERNAME
KAFKA_PASSWORD
```

---

## Getting Started

### Prerequisites

- Java 21
- Maven 3.9+
- PostgreSQL (or Layerbase Cloud)
- Confluent Cloud account (or local Kafka)
- Docker 24+ (optional)

### Run locally (Maven)

```bash
# 1. Clone
git clone https://github.com/<your-org>/confluent-kafka-lab.git
cd confluent-kafka-lab

# 2. Set environment variables
export SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5432/accounts
export SPRING_DATASOURCE_USERNAME=postgres
export SPRING_DATASOURCE_PASSWORD=...
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export KAFKA_USERNAME=...
export KAFKA_PASSWORD=...

# 3. Run
./mvnw spring-boot:run -Dspring-boot.run.profiles=dev

# App starts at http://localhost:8080
# Swagger UI  at http://localhost:8080/swagger-ui/index.html
# Actuator    at http://localhost:8080/actuator/health
```

Flyway migrations run automatically on first startup — no manual schema setup needed.

---

## Docker

### Multi-stage build

The `Dockerfile` uses three stages:

| Stage | Base image | Purpose |
|---|---|---|
| `deps` | `maven:3.9.9-eclipse-temurin-21-alpine` | Download dependencies (cached layer) |
| `build` | inherits `deps` | Compile, test, package fat JAR |
| `runtime` | `eclipse-temurin:21-jre-alpine` | Minimal JRE-only image (~180 MB) |

Only the fat JAR is copied into the final image — no Maven, no source code, no test classes.

### Build the image

```bash
docker build -t account-center:latest .
```

### Run with Docker

```bash
docker run -d \
  -p 8080:8080 \
  -e SPRING_DATASOURCE_URL=jdbc:postgresql://<host>:5432/accounts \
  -e SPRING_DATASOURCE_USERNAME=postgres \
  -e SPRING_DATASOURCE_PASSWORD=<secret> \
  -e KAFKA_BOOTSTRAP_SERVERS=<broker>:9092 \
  -e KAFKA_USERNAME=<key> \
  -e KAFKA_PASSWORD=<secret> \
  --name account-center \
  account-center:latest
```

### Run with Docker Compose (app + PostgreSQL)

```bash
# 1. Create .env file (never commit this)
cat > .env <<EOF
POSTGRES_PASSWORD=changeme
KAFKA_BOOTSTRAP_SERVERS=<broker>:9092
KAFKA_USERNAME=<key>
KAFKA_PASSWORD=<secret>
EOF

# 2. Start
docker compose up -d

# 3. Tail logs
docker compose logs -f app

# 4. Stop
docker compose down
```

### JVM flags (container-aware)

| Flag | Effect |
|---|---|
| `-XX:+UseContainerSupport` | Reads cgroup memory/CPU limits (not host values) |
| `-XX:MaxRAMPercentage=75.0` | Heap = 75 % of container memory limit |
| `-XX:InitialRAMPercentage=50.0` | Pre-allocates 50 % to avoid GC storms on startup |
| `-XX:+ExitOnOutOfMemoryError` | Container restarts cleanly on OOM instead of hanging |

### Health check

The image exposes a Docker `HEALTHCHECK` on the Spring Boot Actuator liveness endpoint:

```
GET http://localhost:8080/actuator/health/liveness
```

Kubernetes liveness / readiness probes can point to the same endpoints:

```yaml
livenessProbe:
  httpGet:
    path: /actuator/health/liveness
    port: 8080
  initialDelaySeconds: 60
  periodSeconds: 30

readinessProbe:
  httpGet:
    path: /actuator/health/readiness
    port: 8080
  initialDelaySeconds: 30
  periodSeconds: 15
```

---

## API Reference

Full interactive docs available at `/swagger-ui/index.html` once the app is running.

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/accounts` | Create and publish a single account event |
| `POST` | `/api/accounts/batch` | Publish a batch of account events |
| `GET` | `/api/accounts/{accountNumber}` | Fetch account by number |
| `GET` | `/api/accounts` | Search/list accounts |
| `POST` | `/api/accounts/generate` | Bulk-generate random accounts |

---

## Pages & UI

| URL | Page |
|---|---|
| `/accounts/dashboard` | Account overview with animated status area chart |
| `/accounts/create` | Create a new account |
| `/accounts/lookup` | Search by account number or customer ID |
| `/accounts/generate` | Bulk-generate random accounts |
| `/monitoring/dashboard` | Kafka consumer-group lag + metrics |
| `/monitoring/events` | Processed account events log |
| `/monitoring/dlq` | Dead-letter queue browser |
| `/notifications/history` | Notification dispatch history |
| `/audit/log` | Audit trail log |
| `/swagger-ui/index.html` | OpenAPI / Swagger UI |
| `/actuator/health` | Liveness + readiness probes |

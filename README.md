# kafka-saga-orchestration

Demonstration of the SAGA Orchestration design pattern using Spring Boot and Apache Kafka.

An `orders-service` orchestrator drives a distributed "place order" workflow across independent
services by exchanging commands and events over Kafka, with compensating actions on failure
(insufficient stock, declined payment).

## Architecture guide

**[Read the guide: Saga Orchestration](docs/saga-orchestration.md)** — a chapter-style walkthrough of
why distributed transactions are hard, how a saga splits them into local transactions and
compensations, and how the flow in this repository works. It also ships as an
[HTML edition](docs/saga-orchestration.html) set in the same type as the field guide.

**[One-page field guide (PDF)](docs/saga-orchestration-guide.pdf)** · [HTML source](docs/saga-orchestration-guide.html)

A one-page visual walkthrough of the design: high-level architecture, happy-path and compensation
sequence diagrams, the orchestrator dispatch map, code flow, idempotency and retry boundaries,
and a production checklist.

## Services

| Service | Port | Responsibility |
|---|---|---|
| `orders-service` | `8080` | Order aggregate + saga orchestrator (`OrdersKafkaConsumer`) |
| `products-service` | `8081` | Product catalog + inventory reservation |
| `payments-service` | `8082` | Payment processing (calls `credit-card-processor-service`) |
| `credit-card-processor-service` | `8084` | Mock credit card processor (REST only, no Kafka) |
| `core` | — | Shared library: commands, events, DTOs used by all services |

Each service (except `credit-card-processor-service`) has its own embedded H2 database accessed through R2DBC. The HTTP layer uses Spring WebFlux, and the Kafka consumers/producers use reactor-kafka.

## Saga flow

```
POST /orders
     │
     ▼
orders-service: create order (DB) ──▶ OrderCreatedEvent ──┐
                                                            ▼
                                          OrdersKafkaConsumer: ReserveProductCommand
                                                            │
                                                            ▼
                              products-service: reserve stock (DB)
                              ├─ success ──▶ ProductReservedEvent
                              └─ failure ──▶ ProductReservationFailedEvent
                                                            │
                     ┌──────────────────────────────────────┘
                     ▼
   OrdersKafkaConsumer: ProcessPaymentCommand           OrdersKafkaConsumer: RejectOrderCommand
                     │                                     │
                     ▼                                     ▼
   payments-service: charge card (via CCP)      orders-service: order REJECTED
   ├─ success ──▶ PaymentProcessedEvent
   └─ failure ──▶ PaymentFailedEvent
         │                    │
         ▼                    ▼
OrdersKafkaConsumer: ApproveOrderCommand   OrdersKafkaConsumer: CancelProductReservationCommand
         │                              │
         ▼                              ▼
orders-service: order APPROVED   products-service: release stock
                                        │
                                        ▼
                              ProductReservationCancelledEvent
                                        │
                                        ▼
                        OrdersKafkaConsumer: RejectOrderCommand
                                        │
                                        ▼
                        orders-service: order REJECTED
```

`OrdersKafkaConsumer` (in `orders-service`) is the single orchestrator: it consumes every domain event
(`orders-events`, `products-events`, `payments-events`) and reacts by publishing the next command,
including compensating commands when a step fails downstream.

### Kafka topics

| Topic | Producer | Consumer |
|---|---|---|
| `orders-events` | orders-service | orders-service (`OrdersKafkaConsumer`) |
| `orders-commands` | orders-service (`OrdersKafkaConsumer`) | orders-service |
| `products-commands` | orders-service (`OrdersKafkaConsumer`) | products-service |
| `products-events` | products-service | orders-service (`OrdersKafkaConsumer`) |
| `payments-commands` | orders-service (`OrdersKafkaConsumer`) | payments-service |
| `payments-events` | payments-service | orders-service (`OrdersKafkaConsumer`) |

## Delivery guarantees

- **Idempotent producers** on every service: `acks: all`, `enable.idempotence: true`,
  `max.in.flight.requests.per.connection: 5` — safe against broker-side duplicate writes on retry.
- **Reactive Kafka consumers/producers**: each service uses reactor-kafka's
  `receiveExactlyOnce(transactionManager)` with a transactional `ReactiveKafkaProducerTemplate`.
  The consumer offset commit and the outgoing produce are committed in one Kafka transaction per
  batch. `OrdersKafkaConsumer`, `ProductsCommandsConsumer`, and `PaymentsCommandsConsumer` replace
  the old `@KafkaListener` handlers.
- **`isolation.level: read_committed`** on all consumers, so nothing downstream ever reads a
  message from an aborted/uncommitted producer transaction.
- `orders-service` uses a separate non-transactional reactive producer for the REST-triggered
  `OrderServiceImpl.placeOrder()` path, because there is no consumer offset to tie it to. Saga
  consumers use their own transactional producer.
- The DB write and the Kafka produce inside a consumer are **not** chained into one atomic
  transaction. Consumer retries use idempotency checks, and business failures use compensating
  events (`PaymentFailedEvent`, `ProductReservationFailedEvent`,
  `ProductReservationCancelledEvent`). One residual case remains: a payment charge can succeed
  before its DB row is saved, so a retry after that crash can charge again unless the processor
  supports a stable idempotency key or charge attempts are reconciled with the processor.

## Running locally

### 1. Start the Kafka cluster

A 3-broker KRaft cluster is defined in `docker-compose.yml`, exposing brokers on
`localhost:9092`, `localhost:9094`, and `localhost:9096`.

```bash
docker compose up -d
```

### 2. Build

```bash
mvn -DskipTests package
```

### 3. Run each service

```bash
java -jar credit-card-processor-service/target/credit-card-processor-service-1.0.0.jar &
java -jar products-service/target/product-service-1.0.0.jar &
java -jar payments-service/target/payments-service-1.0.0.jar &
java -jar orders-service/target/orders-service-1.0.0.jar &
```

Topics are auto-created by each service's `KafkaConfig` on startup; start `orders-service` last
(or expect transient `UNKNOWN_TOPIC_OR_PARTITION` warnings from `products-service`/
`payments-service` until it does, since it owns the command topics they consume).

### 4. Exercise the saga

Create a product:

```bash
curl -X POST http://localhost:8081/products \
  -H "Content-Type: application/json" \
  -d '{"name": "Wireless Mouse", "price": 29.99, "quantity": 100}'
```

Place an order (use the `id` returned above as `productId`):

```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId": "3fa85f64-5717-4562-b3fc-2c963f66afa6", "productId": "<product-id>", "productQuantity": 2}'
```

Check saga progress (the `orderId` is returned above):

```bash
curl http://localhost:8080/orders/<order-id>/history
```

You should see the status progress `CREATED → APPROVED`. Requesting a `productQuantity` greater
than the available stock instead produces `CREATED → REJECTED` via the compensation path.
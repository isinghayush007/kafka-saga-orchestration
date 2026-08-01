# kafka-saga-orchestration

Demonstration of the SAGA Orchestration design pattern using Spring Boot and Apache Kafka.

An `orders-service` orchestrator drives a distributed "place order" workflow across independent
services by exchanging commands and events over Kafka, with compensating actions on failure
(insufficient stock, declined payment).

## Services

| Service | Port | Responsibility |
|---|---|---|
| `orders-service` | `8080` | Order aggregate + saga orchestrator (`OrderSaga`) |
| `products-service` | `8081` | Product catalog + inventory reservation |
| `payments-service` | `8082` | Payment processing (calls `credit-card-processor-service`) |
| `credit-card-processor-service` | `8084` | Mock credit card processor (REST only, no Kafka) |
| `core` | — | Shared library: commands, events, DTOs used by all services |

Each service (except `credit-card-processor-service`) has its own embedded H2 database.

## Saga flow

```
POST /orders
     │
     ▼
orders-service: create order (DB) ──▶ OrderCreatedEvent ──┐
                                                            ▼
                                          OrderSaga: ReserveProductCommand
                                                            │
                                                            ▼
                              products-service: reserve stock (DB)
                              ├─ success ──▶ ProductReservedEvent
                              └─ failure ──▶ ProductReservationFailedEvent
                                                            │
                     ┌──────────────────────────────────────┘
                     ▼
   OrderSaga: ProcessPaymentCommand           OrderSaga: RejectOrderCommand
                     │                                     │
                     ▼                                     ▼
   payments-service: charge card (via CCP)      orders-service: order REJECTED
   ├─ success ──▶ PaymentProcessedEvent
   └─ failure ──▶ PaymentFailedEvent
         │                    │
         ▼                    ▼
OrderSaga: ApproveOrderCommand   OrderSaga: CancelProductReservationCommand
         │                              │
         ▼                              ▼
orders-service: order APPROVED   products-service: release stock
                                        │
                                        ▼
                              ProductReservationCancelledEvent
                                        │
                                        ▼
                        OrderSaga: RejectOrderCommand
                                        │
                                        ▼
                        orders-service: order REJECTED
```

`OrderSaga` (in `orders-service`) is the single orchestrator: it consumes every domain event
(`orders-events`, `products-events`, `payments-events`) and reacts by publishing the next command,
including compensating commands when a step fails downstream.

### Kafka topics

| Topic | Producer | Consumer |
|---|---|---|
| `orders-events` | orders-service | orders-service (`OrderSaga`) |
| `orders-commands` | orders-service (`OrderSaga`) | orders-service |
| `products-commands` | orders-service (`OrderSaga`) | products-service |
| `products-events` | products-service | orders-service (`OrderSaga`) |
| `payments-commands` | orders-service (`OrderSaga`) | payments-service |
| `payments-events` | payments-service | orders-service (`OrderSaga`) |

## Delivery guarantees

- **Idempotent producers** on every service: `acks: all`, `enable.idempotence: true`,
  `max.in.flight.requests.per.connection: 5` — safe against broker-side duplicate writes on retry.
- **Transactional producers**: `spring.kafka.producer.transaction-id-prefix` is set per service,
  which Spring Boot auto-wires into a `KafkaTransactionManager` on the listener container factory.
  Every `@KafkaListener` that consumes-and-produces (`OrderSaga`, `ProductCommandsHandler`,
  `PaymentsCommandsHandler`) gets container-managed transactions for free: the consumer offset
  commit and the outgoing produce are atomic.
- **`isolation.level: read_committed`** on all consumers, so nothing downstream ever reads a
  message from an aborted/uncommitted producer transaction.
- `orders-service`'s `KafkaTemplate` has `allowNonTransactional(true)` set, because
  `OrderServiceImpl.placeOrder()` is a REST-triggered, produce-only path with no active Kafka
  transaction (there's no consumer offset to tie it to) — this permits that one path to send
  without needing an ambient transaction, while listener-driven sends still use their
  container-managed transaction.
- The DB write and the Kafka produce inside a listener are **not** chained into one atomic
  transaction (no `ChainedKafkaTransactionManager`) — that mechanism is deprecated and only
  best-effort, not truly atomic. Any rare divergence is handled the idiomatic saga way: via the
  compensating events already in the flow (`PaymentFailedEvent`, `ProductReservationFailedEvent`,
  `ProductReservationCancelledEvent`).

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
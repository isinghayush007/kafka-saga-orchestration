# Saga Orchestration

### Coordinating a business transaction across services, without pretending the network is a database

> One order. Three services. Three databases. One business outcome. This guide is about the
> pattern that keeps that outcome consistent when no single database transaction can reach
> across the network — and about what you give up in return.
>
> The ideas here are general. The examples come from a small companion project,
> [kafka-saga-orchestration](https://github.com/isinghayush007/kafka-saga-orchestration),
> which you can run on a laptop in a few minutes. Read the chapters in order, then do the
> labs at the end.
>
> **A note on type:** GitHub does not let a Markdown file set its own font. If you want the
> look of the original PDF field guide (Liberation Mono), read the
> [HTML edition](saga-orchestration.html) instead.

---

## 1. A transaction is a promise

When a customer says **“place an order”**, they mean one indivisible thing: the stock is
reserved, the card is charged, and the order is approved — or none of it happened.

Inside one service this is a solved problem. You wrap the work in a database transaction and
let ACID do its job. If any statement fails, the database rolls back, and it is as if the
transaction never existed.

The trouble starts when the promise spans services. In our example:

- `orders-service` owns the order — database one
- `products-service` owns stock — database two
- `payments-service` owns payments — database three, plus a call to an external card processor

One business transaction, made of three local transactions:

```mermaid
flowchart LR
    C[Client] -->|POST /orders| O["orders-service<br/>order row"]
    O -->|"reserve stock"| P["products-service<br/>stock + reservation"]
    O -->|"charge card"| Pay["payments-service<br/>payment row"]
    P -.->|"own DB"| DB1[("products DB")]
    Pay -.->|"own DB"| DB2[("payments DB")]
    O -.->|"own DB"| DB3[("orders DB")]
```

Each database can keep its own promise. None of them can keep the whole promise. If the stock
reservation succeeds and the payment fails, the stock stays reserved unless something
explicitly gives it back. **There is no `ROLLBACK` for a network call.** A reserved item is a
fact in the world; you can only undo its *business effect* with another fact.

## 2. Why not a distributed transaction?

The classic answer is **two-phase commit (2PC)**. A coordinator asks every participant to
*prepare*. If all answer “yes”, it tells them to *commit*. If anyone says “no”, it tells them
all to *abort*.

It works the way a committee works: everyone must be present, everyone must agree, and while
 they wait, nobody leaves the room.

- **Participants block.** From `prepare` until the final decision, each participant holds
  locks and waits. If the coordinator dies mid-protocol, participants are stuck *in doubt*.
- **Everyone must speak the protocol.** Your inventory database, a payment provider’s HTTP
  API, and a Kafka topic do not share a common transaction coordinator.
- **Availability suffers.** The transaction succeeds only if every participant is up at the
  same instant. A design meant to survive partial failure turns partial failure into total
  failure.

For a business process whose steps may take seconds, minutes, or a human, holding distributed
locks is a non-starter. So we trade the thing 2PC sells — one atomic instant — for something
cheaper and more robust: **a structure for recovery**.

## 3. The saga idea

A **saga** (Garcia-Molina & Salem, 1987) splits one long-lived transaction into a sequence of
local transactions `T1 … Tn`. Each `Ti` commits in its own database and triggers the next
step. Each `Ti` has a **compensating transaction** `Ci` that undoes its *business effect*.

If step `k` fails, the saga runs the compensations for the steps that already completed, in
reverse order: `C(k-1) … C1`.

The important word is *business effect*. A compensation is not a database rollback. The
original work committed and may already have been observed. A compensation is a new,
forward-moving action that makes the business state right again:

| You cannot… | So instead you… |
|---|---|
| un-reserve stock | release the reservation (quantity goes back, reservation marked `CANCELLED`) |
| un-send an email | send a follow-up correction |
| un-charge a card | issue a refund |

Because compensations are ordinary transactions, they obey the ordinary rules of distributed
systems: they can be retried, they can arrive twice, and they must be **idempotent**.

A saga also gives up **isolation**. Between `T1` and `Tn`, the system sits in intermediate
states that other readers can see — “stock reserved, payment pending”. You can soften this
with *countermeasures*: semantic locks (an order stays `CREATED` until the saga ends),
commutative updates (adding a quantity back), and re-reading state before acting. What you
cannot do is pretend the intermediate state does not exist.

## 4. Two ways to run a saga

Once a saga has steps, someone has to decide what happens next.

**Choreography** — no one decides. Each service reacts to events and emits its own; the
workflow emerges from the chain. This is pleasant for short, stable flows. As steps multiply,
the “workflow” exists only as the sum of every service’s subscriptions: hard to see, hard to
change, and prone to accidental cycles.

**Orchestration** — one component, the **saga orchestrator**, owns the decision table.
Participants do what they are told (**commands**) and report what happened (**events**). The
workflow lives in one file: one place to read it, one place to add a step, one place to look
when it misbehaves.

| | Choreography | Orchestration |
|---|---|---|
| Decision logic | spread across services | one orchestrator |
| The workflow is… | emergent from the chain | explicit in one component |
| Best for | short, simple flows | multi-step, long-running, failure-heavy flows |
| Main risk | no one can read the whole flow | orchestrator grows business logic (keep it dispatch-only) |

The companion project uses orchestration. `OrdersKafkaConsumer` contains no business rules —
it maps incoming facts to outgoing commands. Products and payments own their data and their
rules. That division of labour is what keeps the orchestrator from becoming a god object.

The same flow looks different depending on who decides the next step. In both diagrams, `T` marks
a forward step and `C` a compensating step. Read the shaded failure branches as the price of not
having a global rollback.

**Choreography — the workflow is the chain.** No component holds the whole flow. Each service
reacts to a fact and publishes the next one:

```mermaid
sequenceDiagram
    participant O as Orders
    participant P as Products
    participant Pay as Payments

    O->>P: T1 · OrderCreatedEvent
    alt stock available
        P->>Pay: T2 · ProductReservedEvent
        alt payment succeeds
            Pay->>O: T3 · PaymentProcessedEvent
            Note over O: APPROVED
        else payment fails
            rect rgb(253, 245, 241)
            Pay->>P: PaymentFailedEvent
            P->>O: C1 · ProductReservationCancelledEvent (stock released)
            Note over O: REJECTED
            end
        end
    else stock unavailable
        rect rgb(253, 245, 241)
        P->>O: ProductReservationFailedEvent
        Note over O: REJECTED · no compensation needed
        end
    end
```

**Orchestration — the workflow is a decision table.** One component sends commands and
consumes the resulting facts:

```mermaid
sequenceDiagram
    participant O as Orders
    participant Orch as Saga orchestrator
    participant P as Products
    participant Pay as Payments

    O->>Orch: OrderCreatedEvent
    Orch->>P: T1 · ReserveProductCommand
    alt stock available
        P-->>Orch: ProductReservedEvent
        Orch->>Pay: T2 · ProcessPaymentCommand
        alt payment succeeds
            Pay-->>Orch: PaymentProcessedEvent
            Orch->>O: T3 · ApproveOrderCommand
            Note over O: APPROVED
        else payment fails
            rect rgb(253, 245, 241)
            Pay-->>Orch: PaymentFailedEvent
            Orch->>P: C1 · CancelProductReservationCommand
            P-->>Orch: ProductReservationCancelledEvent
            Orch->>O: RejectOrderCommand
            Note over O: REJECTED
            end
        end
    else stock unavailable
        rect rgb(253, 245, 241)
        P-->>Orch: ProductReservationFailedEvent
        Orch->>O: RejectOrderCommand
        Note over O: REJECTED · no compensation needed
        end
    end
```

## 5. The example: placing an order

Here is the happy path, end to end. The client gets its response after step 1; everything
else happens asynchronously.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant O as Orders service
    participant K as Kafka
    participant P as Products service
    participant Pay as Payments service

    C->>O: POST /orders
    O->>O: save order (CREATED)
    O->>K: OrderCreatedEvent
    O-->>C: 201 Created (orderId)
    K->>O: OrderCreatedEvent (orchestrator)
    O->>K: ReserveProductCommand
    K->>P: ReserveProductCommand
    P->>P: decrement stock + insert reservation (one local txn)
    P->>K: ProductReservedEvent (with price)
    K->>O: ProductReservedEvent (orchestrator)
    O->>K: ProcessPaymentCommand
    K->>Pay: ProcessPaymentCommand
    Pay->>Pay: charge card over HTTP, save payment row
    Pay->>K: PaymentProcessedEvent
    K->>O: PaymentProcessedEvent (orchestrator)
    O->>K: ApproveOrderCommand
    K->>O: ApproveOrderCommand
    O->>O: mark order APPROVED
    O->>K: OrderApprovedEvent
    K->>O: OrderApprovedEvent (orchestrator)
    O->>O: record APPROVED in order history
```

### Commands and events

The vocabulary matters:

- A **command** is a request to one named recipient — `ReserveProductCommand`,
  `ProcessPaymentCommand`, `CancelProductReservationCommand`. It can be rejected.
- An **event** is a fact in the past tense — `ProductReservedEvent`, `PaymentFailedEvent`.
  It already happened; anyone may listen.

The orchestrator consumes events and emits commands. Participants consume commands and emit
events. No service ever reads another service’s tables.

Every message is **keyed by `orderId`**, so all messages for one order land on the same Kafka
partition and are processed in order, even while different orders run in parallel.

### The orchestrator is a decision table

Strip away the framework and `OrdersKafkaConsumer` is a `switch` on payload type:

| Incoming fact | Outgoing command | Result |
|---|---|---|
| `OrderCreatedEvent` | `ReserveProductCommand` → products | saga starts |
| `ProductReservedEvent` | `ProcessPaymentCommand` → payments | payment in flight |
| `PaymentProcessedEvent` | `ApproveOrderCommand` → orders | order `APPROVED` |
| `PaymentFailedEvent` | `CancelProductReservationCommand` → products | compensation starts |
| `ProductReservationCancelledEvent` | `RejectOrderCommand` → orders | order `REJECTED` |
| `ProductReservationFailedEvent` | `RejectOrderCommand` → orders | order `REJECTED` |

The order’s status stays `CREATED` until the saga reaches a terminal step; the order history
records the orchestrator’s decisions along the way. The state machine is deliberately small:

```mermaid
stateDiagram-v2
    [*] --> CREATED: POST /orders
    CREATED --> APPROVED: payment processed
    CREATED --> REJECTED: reservation failed
    CREATED --> REJECTED: payment failed, stock released
    APPROVED --> [*]
    REJECTED --> [*]
```

## 6. When things go wrong

Two failure paths matter. They are different in kind.

### Path A — the stock is not there

`products-service` cannot reserve the quantity and publishes
`ProductReservationFailedEvent`. Nothing downstream has happened yet, and no stock was
changed, so **no compensation is needed**. The orchestrator sends `RejectOrderCommand`; the
order becomes `REJECTED`.

This is the cheap kind of failure: it happens at the first step, before any other promise was
made.

### Path B — the payment fails

The card processor is down, returns 5xx/429, or refuses the charge. The payment step did not
complete — but the *earlier* step did. The stock is reserved and must be given back:

```mermaid
sequenceDiagram
    autonumber
    participant O as Orders orchestrator
    participant K as Kafka
    participant P as Products service
    participant Pay as Payments service

    Pay->>K: PaymentFailedEvent
    K->>O: PaymentFailedEvent
    Note over O: stock was reserved earlier — compensate
    O->>K: CancelProductReservationCommand
    K->>P: CancelProductReservationCommand
    P->>P: add quantity back, mark reservation CANCELLED (one local txn)
    P->>K: ProductReservationCancelledEvent
    K->>O: ProductReservationCancelledEvent
    O->>K: RejectOrderCommand
    O->>O: record REJECTED in order history
```

Notice the shape of compensation:

- It runs **backwards through completed steps only**. If nothing had completed, there would
  be nothing to undo.
- It is a **normal command on a normal topic** — retried, deduplicated, and observable like
  any other step. There is no special rollback channel.
- It is **idempotent**. A retried `CancelProductReservationCommand` finds a reservation that
  is already `CANCELLED` and does nothing; stock is never added back twice.
- It is part of the **domain model**. “Release the reservation” is a business operation with
  a name, not an implementation detail hidden in a framework.

If a compensation genuinely cannot proceed — the reservation is missing, the data is
inconsistent — the saga is stuck mid-flight. That is an operational event: retry with
bounded backoff, alert, and give a human a replay tool. It is not a case for silent failure.

## 7. Making it safe in an at-least-once world

Kafka gives **at-least-once** delivery. A consumer can process a record and crash before its
offset is committed; the record will be delivered again. Duplicates are not an edge case —
they are the default. The project defends itself in four ways.

**1. Idempotent consumers.**
`products-service` looks up the reservation by `orderId` first. If it exists and matches the
command, the service returns the existing reservation instead of decrementing stock again.
The stock decrement and the reservation insert commit in one local R2DBC transaction.
`payments-service` looks up the payment by `orderId` before charging, and order history is
protected by a uniqueness constraint. Processing the same command twice has the same effect
as processing it once.

**2. Kafka transactions around consume–transform–produce.**
Each consumer uses `receiveExactlyOnce` with a transactional producer: the consumer offsets
and the outgoing records commit in one Kafka transaction. All consumers read with
`isolation.level: read_committed`, so nothing downstream ever sees a record from an aborted
transaction. Producers are idempotent (`acks: all`, `enable.idempotence: true`).

**3. Dead-letter queues for poison messages.**
Unsupported payloads, deserialization failures, and permanent data errors are wrapped with
their original topic/partition/offset and sent to a `*-dlq` topic, so the batch can commit and
the poison record is not silently dropped. Transient errors abort the batch and retry. The
demo retries every second with no limit; production should use bounded retries with backoff
and an alert on DLQ growth.

**4. Ordering by key.**
Because every record is keyed by `orderId`, the per-order sequence — reserve, pay, approve —
is preserved within one partition, even with many orders in flight.

### The boundaries no framework can hide

Now the honest part. Three things in this system are **not** atomic, and no setting changes
that:

- **The database write and the Kafka publish are not one transaction.** The HTTP path saves
  the order and then publishes `OrderCreatedEvent`. A crash in between leaves an order stuck
  in `CREATED` with no saga running. The standard fix is a *transactional outbox*: write the
  event to an outbox table in the same database transaction, and relay it to Kafka separately.
- **The external charge is outside every transaction.** The card processor can accept the
  charge and then the payment row save can fail. A retry after that crash would charge again.
  The fix is a processor-supported idempotency key derived from the order, or reconciliation
  of charge attempts. An outbox does not make an HTTP call atomic.
- **Kafka transactions do not cover R2DBC.** Offsets and produced records commit atomically;
  the database write does not join that transaction. That is exactly why the idempotency
  checks in point 1 remain necessary even with exactly-once consume.

A saga does not remove these boundaries. It gives you a place to see them and a vocabulary
for handling them.

## 8. What you give up — and when not to use a saga

A saga is a trade. Be explicit about what is on the table:

- **Eventual consistency.** The order is `CREATED` for a while. APIs and UIs must represent
  “pending”, not just success and failure.
- **No isolation.** Other transactions can observe intermediate state. Countermeasures —
  semantic locks, commutative updates, re-reads — are your responsibility.
- **More moving parts.** Topics, DLQs, retries, idempotent consumers, monitoring, replay
  tooling, and tests for every compensation path.
- **Compensation is business logic.** It needs a name, an owner, and tests. A compensation
  nobody has exercised is a hope, not a plan.

So: **when one database can hold the invariant, use one local transaction.** Reach for a saga
when a business process genuinely spans services or teams and every step can be made
compensatable. If a step cannot be compensated — cash dispensed, an email sent — put it last,
or make the saga’s point of no return explicit.

## 9. Try it yourself

The companion project is a small, runnable version of everything above: Spring Boot WebFlux,
R2DBC with an H2 database per service, and a three-broker Kafka cluster in Docker Compose.

```bash
git clone https://github.com/isinghayush007/kafka-saga-orchestration.git
cd kafka-saga-orchestration
docker compose up -d          # 3-broker KRaft cluster
mvn -DskipTests package

java -jar credit-card-processor-service/target/credit-card-processor-service-1.0.0.jar &
java -jar products-service/target/product-service-1.0.0.jar &
java -jar payments-service/target/payments-service-1.0.0.jar &
java -jar orders-service/target/orders-service-1.0.0.jar &
```

Create a product, then place an order with the returned `productId`:

```bash
curl -X POST http://localhost:8081/products -H "Content-Type: application/json" \
  -d '{"name": "Wireless Mouse", "price": 29.99, "quantity": 100}'

curl -X POST http://localhost:8080/orders -H "Content-Type: application/json" \
  -d '{"customerId": "3fa85f64-5717-4562-b3fc-2c963f66afa6", "productId": "<product-id>", "productQuantity": 2}'

curl http://localhost:8080/orders/<order-id>/history
```

Then run the three experiments that make the pattern click:

1. **Happy path.** Watch the history go `CREATED → APPROVED`. You have just watched three
   local transactions add up to one business outcome.
2. **Stock failure.** Order more than the available quantity. The history goes
   `CREATED → REJECTED`, no reservation row exists, and no compensation ran — the saga failed
   at its first step.
3. **Payment failure and compensation.** Stop the `credit-card-processor-service` process and
   place a valid order. The connection failure becomes `PaymentFailedEvent`; watch the
   products log release the stock; the history ends at `REJECTED`. Restart the processor and
   the same order flow ends `APPROVED`.

Finally, open
[`OrdersKafkaConsumer`](https://github.com/isinghayush007/kafka-saga-orchestration/blob/main/orders-service/src/main/java/com/appsdeveloperblog/orders/service/handler/OrdersKafkaConsumer.java)
and read `dispatch()` top to bottom. That one method is the whole saga.

---

## The short version

Split the transaction. Publish facts. Compensate deliberately. Make retries safe. Measure the
business outcome.

A saga does not make a distributed system atomic. It makes failure *legible*: every step is a
fact, every fact has a next decision, and every decision has a way back.

### Further reading

- Hector Garcia-Molina and Kenneth Salem, *Sagas* (1987) — the original paper.
- Martin Kleppmann, *Designing Data-Intensive Applications* — chapters on transactions and
  consistency; the isolation and failure-mode discussions behind this guide.

---

*[kafka-saga-orchestration](https://github.com/isinghayush007/kafka-saga-orchestration) ·
[HTML edition of this guide](saga-orchestration.html)*

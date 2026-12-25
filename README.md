# eventsource-rs

`eventsource-rs` is a Rust workspace for building event-sourced applications. It contains a small event-sourcing core, a MongoDB-backed event store, and an Axum example service that models orders and payments.

> **Project status:** The workspace is version `0.1.0` and includes an example implementation. Review the implementation notes below before using the MongoDB adapter or example as the basis for a production service.

## Contents

- [Workspace layout](#workspace-layout)
- [Event-sourcing model](#event-sourcing-model)
- [Crates](#crates)
- [Build and test](#build-and-test)
- [MongoDB-backed order example](#mongodb-backed-order-example)
- [HTTP API](#http-api)
- [Implementation notes](#implementation-notes)
- [License](#license)

## Workspace layout

```text
crates/
  core/                         Core traits and event-sourcing abstractions
  dashboard/                    Projection status and rebuild dashboard
  mongostore/                   MongoDB implementation of the event store
examples/
  rxconnect-order/              Axum order and payment service
```

The root `Cargo.toml` is a Cargo workspace using Rust edition 2024. The example is a workspace member, but is marked `publish = false` in its manifest.

## Event-sourcing model

The core separates domain behavior from persistence:

1. An application defines an aggregate model that implements `eventsource_core::Aggregate`. Its `apply` method evolves the model from an event; `event_type` and `category` identify its event stream.
2. `EventAggregate<A>` wraps the model with a stream ID, a version, and a list of uncommitted events. Calling `apply` updates the model, increments the version, and records the event for saving.
3. `Repository<A, S>` loads an aggregate by reading and replaying its stream. Saving wraps each uncommitted event in an event envelope and appends the batch through an `EventStore` implementation.
4. An `EventStore` reads individual streams or the global event sequence, reports stream versions, and appends events subject to an `ExpectedVersion` condition.

`ExpectedVersion` provides four write conditions:

| Condition | Meaning |
| --- | --- |
| `Any` | Accept any current stream version. |
| `NoStream` | The stream must not exist (its current version is zero). |
| `StreamExists` | The stream must already have a version greater than zero. |
| `Exact(n)` | The current stream version must equal `n`. |

An event envelope contains an event ID, event type, category, event payload, and correlation/causation metadata. When persisted, `StoredEvent<T>` adds the stream ID, per-stream version, global sequence, and recording timestamp. The repository currently generates event IDs and leaves both metadata IDs empty.

## Crates

### `eventsource-core`

The storage-independent core re-exports `Aggregate`, `EventAggregate`, `Event`, `StoredEvent`, `EventMetadata`, `EventStore`, `ExpectedVersion`, `Repository`, `Projection`, `ProjectionType`, and `Error`.

Aggregates are replayed by applying events in stream order. `Repository::load` returns `None` when a stream has no events; `Repository::save` clears the uncommitted-event list after a successful append. Aggregate event types must support serialization and deserialization for repository persistence.

### `eventsource-mongostore`

`MongoStore` implements the core `EventStore` trait. `MongoStoreBuilder` accepts a MongoDB connection URI and supports selecting a database, adding a collection-name prefix, and registering projections. It creates collections for events, streams, counters, and projections, and creates unique event indexes for `(stream_id, stream_version)` and `event_id`.

Appending a batch is performed in a MongoDB transaction with snapshot read concern and majority write concern. The adapter checks the expected stream version, increments the global event counter, updates the stream version, and inserts the stored events as one transaction. A batch must contain between 1 and 100 events.

### `eventsource-dashboard`

The dashboard crate provides a Topcoat router and an Axum router at `/eventsource`. It reports projection progress and supports rebuilding registered non-inline projections by deleting the read model and replaying the event log. Mount it only behind appropriate access controls; rebuilding can temporarily leave a read model incomplete.

### `rxconnect-order` example

The example defines separate order and payment aggregates and event streams. It demonstrates order placement and approval, change requests, delivery, payment requests and confirmations, asynchronous order/payment read models, and the projection dashboard. HTTP handlers and MongoDB store setup are in `examples/rxconnect-order/src/main.rs`.

## Build and test

Install a Rust toolchain that supports edition 2024, then run these commands from the workspace root:

```bash
cargo check --workspace
cargo test --workspace
```

`cargo test --workspace` runs the focused order and payment aggregate tests alongside each crate's test targets.

## MongoDB-backed order example

The example listens on `0.0.0.0:3000` and connects to MongoDB at startup. Set `MONGODB_URI` to configure its connection; by default it uses `mongodb://localhost:27017/eventstore?replicaSet=rs0`. MongoDB replica sets are required for the transactions used by the adapter.

The example selects database `eventstore` and uses the `rxconnect_` collection prefix. To start the service after configuring MongoDB:

```bash
cargo run -p rxconnect-order
```

The Mongo store builder creates missing collections and initializes indexes/counters, so it can be started again against an initialized database.

## HTTP API

The example mounts its routes under `/api/orders`:

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/api/orders` | Place an order. The order number is also used as its stream ID. |
| `GET` | `/api/orders/{id}` | Replay and return an order, including its ID and current version. |
| `POST` | `/api/orders/{id}/payments/request` | Request a payment against an existing order. |
| `POST` | `/api/orders/{id}/payments/confirm` | Record a received payment against an existing order. |
| `POST` | `/api/orders/{id}/approve` | Approve an order. |
| `POST` | `/api/orders/{id}/reject` | Reject an order with a reason. |
| `POST` | `/api/orders/{id}/change-requests` | Request item additions/removals. |
| `POST` | `/api/orders/{id}/change-requests/approve` | Approve the pending change request. |
| `POST` | `/api/orders/{id}/change-requests/reject` | Reject the pending change request. |
| `POST` | `/api/orders/{id}/delivery` | Mark an order as sent for delivery. |
| `POST` | `/api/orders/{id}/receive` | Confirm delivery receipt. |
| `GET` | `/api/payments/{id}` | Read a payment aggregate. |
| `POST` | `/api/payments/{id}/reject` | Reject a pending payment with a reason. |
| `GET` | `/eventsource` | View projection progress and rebuild asynchronous projections. |

Example order request:

```json
{
  "orderNumber": "ord-1001",
  "supplierId": "supplier-1",
  "supplierType": "Pharmaceutical",
  "customerId": "customer-1",
  "createdBy": "operator-1",
  "items": [
    {
      "productId": "product-1",
      "packetQuantity": 2,
      "price": 50.5
    }
  ]
}
```

Example payment request:

```json
{
  "amount": 40.0,
  "requestedBy": "operator-1"
}
```

Payment confirmation accepts `{"amount": 40.0}`. A successful order creation returns `201 Created`; a successful read returns `200 OK` with `id`, `version`, and `order`; a missing order read returns `404 Not Found`. The provided HTTP request examples are also in `examples/rxconnect-order/request.http`.

Payments use their own stream, keyed by payment ID, and link back to the order. Payment request and receipt handlers update both aggregates with expected-version checks; because these are separate event streams and are not saved in a distributed transaction, retries should use the same order/payment request and payment confirmation is idempotent for an already-recorded matching amount.

## Implementation notes

- The dashboard is unauthenticated in the example. Do not expose its rebuild action publicly.
- Rebuild is supported for registered asynchronous/live projections; inline projection rebuilds are intentionally not exposed.
- MongoDB persistence requires transactions, so a standalone MongoDB server is insufficient.
- In-tree tests cover selected order and payment aggregate transitions. Integration tests still require a replica-set MongoDB instance.

## License

This project is distributed under the Apache License, Version 2.0. See [`LICENSE`](LICENSE) for the full text.
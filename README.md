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

### `rxconnect-order` example

The example defines an order aggregate and its event model in `examples/rxconnect-order/src/order.rs` and `order_aggregate.rs`. It demonstrates order placement, order state reconstruction, change-request and delivery event types, and requesting or receiving payments. Its Axum handlers and MongoDB store setup are in `examples/rxconnect-order/src/main.rs`.

## Build and test

Install a Rust toolchain that supports edition 2024, then run these commands from the workspace root:

```bash
cargo check --workspace
cargo test --workspace
```

The repository currently has no in-tree automated test cases; `cargo test --workspace` still checks and runs the workspace's test targets.

## MongoDB-backed order example

The example listens on `0.0.0.0:3000` and connects to MongoDB at startup. Its connection URI is currently hard-coded in `examples/rxconnect-order/src/main.rs`; the program does not read it from an environment variable or command-line argument. Before running it, provision a MongoDB instance reachable at the configured address, with authentication and the `rs0` replica set expected by that URI. MongoDB replica sets are required for the transactions used by the adapter. Update the URI in `main.rs` if your local MongoDB setup uses different credentials, host, database, or replica-set configuration; do not use example credentials in a deployed service.

The example selects database `eventstore` and uses the `rxconnect_` collection prefix. To start the service after configuring MongoDB:

```bash
cargo run -p rxconnect-order
```

The Mongo store builder initializes collections and indexes during startup. As currently implemented, it calls `create_collection` without checking whether the collection already exists, so startup against a database that has already been initialized may fail with a MongoDB namespace-exists error. The initial setup is therefore suitable for a fresh database; make initialization idempotent before relying on repeated restarts against a persistent database.

## HTTP API

The example mounts its routes under `/api/orders`:

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/api/orders` | Place an order. The order number is also used as its stream ID. |
| `GET` | `/api/orders/{id}` | Replay and return an order, including its ID and current version. |
| `POST` | `/api/orders/{id}/payments/request` | Request a payment against an existing order. |
| `POST` | `/api/orders/{id}/payments/confirm` | Record a received payment against an existing order. |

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

The payment handlers load the aggregate, capture its current version, apply a domain event, and save with `ExpectedVersion::Exact(version)` to detect concurrent updates. The create handler saves with `ExpectedVersion::NoStream`.

## Implementation notes

- Although the core defines `Projection` and `ProjectionType`, and the Mongo builder accepts projections, the Mongo adapter currently only creates the associated collections during initialization; it does not dispatch appended events to projection implementations.
- The order HTTP handlers currently discard the `Result` returned by `Repository::save`. A failed persistence operation can therefore be followed by a success response. Treat write responses from this example cautiously until those handlers propagate save errors.
- The example is a demonstration, not a complete service template: its MongoDB connection string is embedded in source, and the HTTP API has no authentication or authorization layer.
- There are no in-tree tests at present. Add tests for aggregate transitions, event replay, concurrency conflicts, and persistence behavior when extending the project.

## License

This project is distributed under the Apache License, Version 2.0. See [`LICENSE`](LICENSE) for the full text.
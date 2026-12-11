# NanoCQRS — Zero-Dependency Node.js Event Sourcing & CQRS Engine

An event-sourced Command Query Responsibility Segregation (CQRS) state machine in pure Node.js featuring append-only event streams, optimistic version locking, invariant-enforcing command handlers, and point-in-time time-travel projections.

## Architecture & Modules
- **Event Store & Command/Query Engine (`cqrs.js`)**: `EventStore` with optimistic concurrency checks, `AccountCommandHandler` write model, and `projectAccount` deterministic read-model fold.
- **Automated Regression Suite (`cqrs.test.js`)**: `node:test` verification covering historical state replay, stale version rejection, overdraft protection, and frozen-account guards.

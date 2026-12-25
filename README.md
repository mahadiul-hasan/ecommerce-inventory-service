# inventory-service

Phase 2 service of the multi-vendor microservice e-commerce platform.
Independent repo / independent database / independent deploy.

## Responsibilities
- Per-store stock per product variant: `onHand`, `reserved`, and
  `available = onHand - reserved`.
- **Reservations with expiry**: checkout/order holds stock
  (`reserve`), then either `confirm` (goods leave: `onHand` and
  `reserved` both drop), `release` (hold cancelled), or the hold
  auto-expires after `RESERVATION_TTL_MINUTES` (default 15) and
  releases itself via a periodic sweep.
- **No overselling, ever**: Postgres reserve is a conditional
  `UPDATE ... WHERE on_hand - reserved >= qty` in one transaction with
  the reservation, ledger entry and outbox events; DB CHECK constraints
  (`reserved <= on_hand`) are the last line of defense. The in-memory
  store runs guard + mutation in one synchronous critical section.
- **Movement audit ledger**: every change (`adjust` / `reserve` /
  `release` / `confirm` / `return`) is append-only recorded with
  reason, actor and before/after counters; listable per store/product.
- **Low stock**: per-item threshold, low-stock query per store, and a
  `stock.low` event when availability crosses the threshold downward.
- Events via transactional outbox: `stock.reserved`, `stock.released`,
  `stock.confirmed`, `stock.low`.

## Authorization
Seller endpoints (read, adjust, return, threshold) require store
membership with `inventory:read` / `inventory:adjust` /
`inventory:threshold:update` — staff of store A can never touch store
B (see `src/rbac/permissions.ts`). Reserve/release/confirm are
internal order-service calls, authorized by service identity at the
transport layer, not seller membership.

## Storage modes
| Env | Mode | Notes |
| --- | --- | --- |
| `DATABASE_URL` set | Postgres | Durable; own database; outbox events. Run `migrations/001_init.sql`. |
| unset | In-memory | Standalone/dev boot only; data lost on restart, not shared between replicas. Never use in production. |

## Run locally
```bash
cp .env.example .env   # optional: with no DATABASE_URL it boots in-memory
npm install
npm run dev            # health: GET http://localhost:8087/healthz
npm test               # unit tests (node:test via tsx)
npm run typecheck
```

Ports: health `8087` (`HEALTH_PORT`), gRPC `50057` (`GRPC_PORT`,
`platform.v1.InventoryService` from `contracts/inventory.proto`,
vendored from master — see `contracts/README.md`). The HTTP server
serves only `/health`, `/healthz`, `/readyz`. Postgres mode also needs
`migrations/002_reservation_idempotency.sql`.

## gRPC + events
- Caller identity via metadata: `x-user-id`, `x-permissions`
  (comma-separated), `x-store-ids`, `x-roles`. Seller operations
  (list/adjust/movements/low-stock) require the store in `x-store-ids`
  plus `inventory:read`/`inventory:adjust` (admin/super_admin bypass
  store scope). Reserve/release/confirm are internal order-service
  calls: a permission set, when sent, must contain `inventory:reserve`.
- `ReserveStock` is all-or-nothing across items and idempotent on
  `idempotency_key`. Release/confirm accept a `reservation_id` (domain
  semantics: unknown = NOT_FOUND, already-final = FAILED_PRECONDITION)
  or an `order_id` (release is idempotent incl. unknown orders; confirm
  replays safely). A positive first `AdjustStock` creates the stock
  record (there is no CreateStock rpc).
- Events: `stock.reserved` / `stock.released` / `stock.confirmed` /
  `stock.low` to RabbitMQ topic exchange `platform.events` (routing key
  = event type, persistent, envelope
  `{eventId,eventType,occurredAt,version,producer,payload}` matching the
  master event schemas). Postgres mode publishes via the transactional
  outbox relay (`OUTBOX_POLL_MS`, default 2000); in-memory mode
  publishes directly. With `RABBITMQ_URL` unset, events are logged and
  dropped and the service still boots.
- Consumer (only when `RABBITMQ_URL` is set): durable queue
  `inventory-service.order-events` bound to `order.status_changed`;
  a cancelled order releases its active reservations (idempotent).

## Rules
- Parameterized SQL only (`$1` placeholders).
- Domain logic is pure and transport-independent
  (`src/domain/inventory.ts`); the service layer
  (`src/service/inventory-service.ts`) runs it over either storage
  implementation, with atomicity guaranteed by the store layer.
- No secrets in code; configuration via environment only.

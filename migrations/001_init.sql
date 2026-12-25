-- inventory-service initial schema. Own database; store_id / product_id /
-- variant_id / order_id reference other services, with no cross-service
-- foreign keys.
--
-- Stock model: available = on_hand - reserved. The CHECK constraints make
-- overselling impossible at the database level as a last line of defense;
-- the repository's conditional UPDATE is the primary guard.
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS stock_items (
  id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  store_id            UUID NOT NULL,
  product_id          UUID NOT NULL,
  variant_id          UUID,  -- NULL = product without variants
  on_hand             INTEGER NOT NULL DEFAULT 0 CHECK (on_hand >= 0),
  reserved            INTEGER NOT NULL DEFAULT 0
                      CHECK (reserved >= 0 AND reserved <= on_hand),
  low_stock_threshold INTEGER NOT NULL DEFAULT 5
                      CHECK (low_stock_threshold >= 0),
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- One stock record per store + product + variant (NULL variant coalesced).
CREATE UNIQUE INDEX IF NOT EXISTS uq_stock_items_key
  ON stock_items (store_id, product_id,
                  COALESCE(variant_id, '00000000-0000-0000-0000-000000000000'::uuid));
CREATE INDEX IF NOT EXISTS idx_stock_items_store ON stock_items (store_id);
-- Low-stock scan: available at/below threshold.
CREATE INDEX IF NOT EXISTS idx_stock_items_available
  ON stock_items ((on_hand - reserved));

CREATE TABLE IF NOT EXISTS reservations (
  id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  stock_item_id UUID NOT NULL REFERENCES stock_items(id),
  store_id      UUID NOT NULL,
  product_id    UUID NOT NULL,
  variant_id    UUID,
  quantity      INTEGER NOT NULL CHECK (quantity >= 1),
  status        TEXT NOT NULL DEFAULT 'active'
                CHECK (status IN ('active', 'released', 'confirmed', 'expired')),
  order_id      UUID,  -- order-service reference, no cross-service FK
  expires_at    TIMESTAMPTZ NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_reservations_stock ON reservations (stock_item_id, status);
-- Expiry sweep scans only active reservations past their deadline.
CREATE INDEX IF NOT EXISTS idx_reservations_expiry
  ON reservations (expires_at) WHERE status = 'active';

-- Append-only audit ledger: every stock change with reason, actor and
-- before/after counters. Rows are never updated or deleted.
CREATE TABLE IF NOT EXISTS stock_movements (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  stock_item_id   UUID NOT NULL REFERENCES stock_items(id),
  store_id        UUID NOT NULL,
  product_id      UUID NOT NULL,
  variant_id      UUID,
  type            TEXT NOT NULL
                  CHECK (type IN ('adjust', 'reserve', 'release', 'confirm', 'return')),
  quantity        INTEGER NOT NULL CHECK (quantity >= 0),
  on_hand_before  INTEGER NOT NULL,
  on_hand_after   INTEGER NOT NULL,
  reserved_before INTEGER NOT NULL,
  reserved_after  INTEGER NOT NULL,
  reason          TEXT NOT NULL,
  actor_id        TEXT NOT NULL,  -- user id or service name
  reservation_id  UUID REFERENCES reservations(id),
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_movements_stock
  ON stock_movements (stock_item_id, created_at);
CREATE INDEX IF NOT EXISTS idx_movements_store
  ON stock_movements (store_id, created_at);

-- Transactional outbox (see src/events/outbox.ts).
CREATE TABLE IF NOT EXISTS outbox_events (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  event_type   TEXT NOT NULL,
  aggregate_id TEXT NOT NULL,
  payload      JSONB NOT NULL,
  occurred_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
  ON outbox_events (occurred_at) WHERE published_at IS NULL;

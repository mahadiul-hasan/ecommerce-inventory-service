-- inventory-service migration 002: idempotent multi-item reservations.
-- ReserveStock carries an idempotency_key (order-service retries must not
-- double-reserve). One key covers one reserve call, which may create
-- several reservation rows (one per stock item), so the unique index is
-- per (key, stock item), not per key alone.
ALTER TABLE reservations ADD COLUMN IF NOT EXISTS idempotency_key TEXT;

CREATE INDEX IF NOT EXISTS idx_reservations_idempotency
  ON reservations (idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_reservations_idempotency_item
  ON reservations (idempotency_key, store_id, product_id,
                   COALESCE(variant_id, '00000000-0000-0000-0000-000000000000'::uuid))
  WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_reservations_order
  ON reservations (order_id) WHERE order_id IS NOT NULL;

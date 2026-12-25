import { randomUUID } from "node:crypto";
import type pg from "pg";
import {
  InventoryError,
  applyAdjust,
  applyConfirm,
  applyRelease,
  applyReturn,
  assertValidQuantity,
  assertValidThreshold,
  isReservationExpired,
  type Reservation,
  type StockItem,
  type StockMovement,
} from "../domain/inventory.js";
import { publishEvent } from "../events/outbox.js";
import {
  buildMovement,
  lowStockEvent,
  stockEventPayload,
  type AdjustStockInput,
  type CreateStockInput,
  type InventoryStore,
  type MovementFilter,
  type ReservationResult,
  type ReserveInput,
  type ReturnStockInput,
  type StockChangeResult,
  type StockKey,
} from "./inventory-store.js";

// Postgres repository: parameterized SQL only ($1, $2, ...), never
// interpolation. Every mutation runs in ONE transaction that writes the
// stock counters + the append-only movement ledger entry + outbox events
// together, so balances, audit trail and events can never diverge.
//
// NO-OVERSELL GUARANTEE: reserve() uses a conditional UPDATE
//   UPDATE stock_items SET reserved = reserved + $qty
//    WHERE id = $id AND on_hand - reserved >= $qty
// The availability check and the increment are a single atomic statement:
// under any concurrency, reserved can never exceed on_hand. (The row is
// also SELECT ... FOR UPDATE first to capture before-values for the
// ledger; the conditional UPDATE remains the actual guard.)

type Row = Record<string, unknown>;

const STOCK_COLUMNS =
  "id, store_id, product_id, variant_id, on_hand, reserved, " +
  "low_stock_threshold, created_at, updated_at";
const RESERVATION_COLUMNS =
  "id, stock_item_id, store_id, product_id, variant_id, quantity, status, " +
  "order_id, expires_at, created_at, updated_at";
const MOVEMENT_COLUMNS =
  "id, stock_item_id, store_id, product_id, variant_id, type, quantity, " +
  "on_hand_before, on_hand_after, reserved_before, reserved_after, reason, " +
  "actor_id, reservation_id, created_at";

function toStockItem(r: Row): StockItem {
  return {
    id: r.id as string,
    storeId: r.store_id as string,
    productId: r.product_id as string,
    variantId: (r.variant_id as string | null) ?? null,
    onHand: Number(r.on_hand),
    reserved: Number(r.reserved),
    lowStockThreshold: Number(r.low_stock_threshold),
    createdAt: r.created_at as Date,
    updatedAt: r.updated_at as Date,
  };
}

function toReservation(r: Row): Reservation {
  return {
    id: r.id as string,
    stockItemId: r.stock_item_id as string,
    storeId: r.store_id as string,
    productId: r.product_id as string,
    variantId: (r.variant_id as string | null) ?? null,
    quantity: Number(r.quantity),
    status: r.status as Reservation["status"],
    orderId: (r.order_id as string | null) ?? null,
    expiresAt: r.expires_at as Date,
    createdAt: r.created_at as Date,
    updatedAt: r.updated_at as Date,
  };
}

function toMovement(r: Row): StockMovement {
  return {
    id: r.id as string,
    stockItemId: r.stock_item_id as string,
    storeId: r.store_id as string,
    productId: r.product_id as string,
    variantId: (r.variant_id as string | null) ?? null,
    type: r.type as StockMovement["type"],
    quantity: Number(r.quantity),
    onHandBefore: Number(r.on_hand_before),
    onHandAfter: Number(r.on_hand_after),
    reservedBefore: Number(r.reserved_before),
    reservedAfter: Number(r.reserved_after),
    reason: r.reason as string,
    actorId: r.actor_id as string,
    reservationId: (r.reservation_id as string | null) ?? null,
    createdAt: r.created_at as Date,
  };
}

async function insertMovement(client: pg.PoolClient, m: StockMovement): Promise<void> {
  await client.query(
    `INSERT INTO stock_movements
       (id, stock_item_id, store_id, product_id, variant_id, type, quantity,
        on_hand_before, on_hand_after, reserved_before, reserved_after,
        reason, actor_id, reservation_id, created_at)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)`,
    [
      m.id, m.stockItemId, m.storeId, m.productId, m.variantId, m.type,
      m.quantity, m.onHandBefore, m.onHandAfter, m.reservedBefore,
      m.reservedAfter, m.reason, m.actorId, m.reservationId, m.createdAt,
    ],
  );
}

export class PostgresInventoryRepository implements InventoryStore {
  constructor(private readonly pool: pg.Pool) {}

  /** Run `fn` in a transaction; commit on success, roll back on throw. */
  private async tx<T>(fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const result = await fn(client);
      await client.query("COMMIT");
      return result;
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }

  private async selectStockForUpdate(
    client: pg.PoolClient,
    key: StockKey,
  ): Promise<StockItem> {
    const { rows } = await client.query(
      `SELECT ${STOCK_COLUMNS} FROM stock_items
        WHERE store_id = $1 AND product_id = $2
          AND variant_id IS NOT DISTINCT FROM $3::uuid
        FOR UPDATE`,
      [key.storeId, key.productId, key.variantId ?? null],
    );
    if (!rows[0]) {
      throw new InventoryError("STOCK_NOT_FOUND", "No stock record for this item");
    }
    return toStockItem(rows[0] as Row);
  }

  private async writeCounters(client: pg.PoolClient, item: StockItem): Promise<void> {
    await client.query(
      `UPDATE stock_items
          SET on_hand = $2, reserved = $3, updated_at = $4
        WHERE id = $1`,
      [item.id, item.onHand, item.reserved, item.updatedAt],
    );
  }

  async createStockItem(input: CreateStockInput, now: Date): Promise<StockItem> {
    if (!Number.isInteger(input.onHand) || input.onHand < 0) {
      throw new InventoryError("INVALID_QUANTITY", "Initial onHand must be a non-negative integer");
    }
    assertValidThreshold(input.lowStockThreshold);
    const item: StockItem = {
      id: randomUUID(),
      storeId: input.storeId,
      productId: input.productId,
      variantId: input.variantId ?? null,
      onHand: input.onHand,
      reserved: 0,
      lowStockThreshold: input.lowStockThreshold,
      createdAt: now,
      updatedAt: now,
    };
    return this.tx(async (client) => {
      const { rows } = await client.query(
        `INSERT INTO stock_items
           (id, store_id, product_id, variant_id, on_hand, reserved,
            low_stock_threshold, created_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, 0, $6, $7, $7)
         ON CONFLICT (store_id, product_id,
                      COALESCE(variant_id, '00000000-0000-0000-0000-000000000000'::uuid))
         DO NOTHING
         RETURNING id`,
        [item.id, item.storeId, item.productId, item.variantId, item.onHand, item.lowStockThreshold, now],
      );
      if (!rows[0]) {
        throw new InventoryError("STOCK_ALREADY_EXISTS", "Stock record already exists for this item");
      }
      await insertMovement(
        client,
        buildMovement({ ...item, onHand: 0 }, item, "adjust", input.onHand,
          input.reason ?? "initial_stock", input.actorId, null, now),
      );
      return item;
    });
  }

  async getStock(key: StockKey): Promise<StockItem | null> {
    const { rows } = await this.pool.query(
      `SELECT ${STOCK_COLUMNS} FROM stock_items
        WHERE store_id = $1 AND product_id = $2
          AND variant_id IS NOT DISTINCT FROM $3::uuid`,
      [key.storeId, key.productId, key.variantId ?? null],
    );
    return rows[0] ? toStockItem(rows[0] as Row) : null;
  }

  async listStockByStore(storeId: string, limit: number, offset: number): Promise<StockItem[]> {
    const { rows } = await this.pool.query(
      `SELECT ${STOCK_COLUMNS} FROM stock_items
        WHERE store_id = $1 ORDER BY created_at ASC LIMIT $2 OFFSET $3`,
      [storeId, Math.min(limit, 50), Math.max(offset, 0)],
    );
    return rows.map((r) => toStockItem(r as Row));
  }

  async listLowStock(storeId?: string): Promise<StockItem[]> {
    const { rows } = storeId
      ? await this.pool.query(
          `SELECT ${STOCK_COLUMNS} FROM stock_items
            WHERE store_id = $1 AND on_hand - reserved <= low_stock_threshold
            ORDER BY on_hand - reserved ASC`,
          [storeId],
        )
      : await this.pool.query(
          `SELECT ${STOCK_COLUMNS} FROM stock_items
            WHERE on_hand - reserved <= low_stock_threshold
            ORDER BY on_hand - reserved ASC`,
        );
    return rows.map((r) => toStockItem(r as Row));
  }

  async setLowStockThreshold(
    key: StockKey,
    threshold: number,
    _actorId: string,
    now: Date,
  ): Promise<StockItem> {
    assertValidThreshold(threshold);
    const { rows } = await this.pool.query(
      `UPDATE stock_items SET low_stock_threshold = $4, updated_at = $5
        WHERE store_id = $1 AND product_id = $2
          AND variant_id IS NOT DISTINCT FROM $3::uuid
        RETURNING ${STOCK_COLUMNS}`,
      [key.storeId, key.productId, key.variantId ?? null, threshold, now],
    );
    if (!rows[0]) {
      throw new InventoryError("STOCK_NOT_FOUND", "No stock record for this item");
    }
    return toStockItem(rows[0] as Row);
  }

  async adjustStock(input: AdjustStockInput, now: Date): Promise<StockChangeResult> {
    return this.tx(async (client) => {
      const before = await this.selectStockForUpdate(client, input);
      const after = applyAdjust(before, input.delta, now);
      await this.writeCounters(client, after);
      const movement = buildMovement(before, after, "adjust", Math.abs(input.delta),
        input.reason, input.actorId, null, now);
      await insertMovement(client, movement);
      const low = lowStockEvent(before, after);
      if (low) await publishEvent(client, low);
      return { item: after, movement };
    });
  }

  async returnStock(input: ReturnStockInput, now: Date): Promise<StockChangeResult> {
    return this.tx(async (client) => {
      const before = await this.selectStockForUpdate(client, input);
      const after = applyReturn(before, input.quantity, now);
      await this.writeCounters(client, after);
      const movement = buildMovement(before, after, "return", input.quantity,
        input.reason, input.actorId, null, now);
      await insertMovement(client, movement);
      return { item: after, movement };
    });
  }

  async reserve(input: ReserveInput, now: Date): Promise<ReservationResult> {
    assertValidQuantity(input.quantity);
    return this.tx(async (client) => {
      const before = await this.selectStockForUpdate(client, input);
      // Atomic guard: check-and-increment in ONE statement. If another
      // transaction took the last units first, this matches 0 rows.
      const { rows } = await client.query(
        `UPDATE stock_items
            SET reserved = reserved + $2, updated_at = $3
          WHERE id = $1 AND on_hand - reserved >= $2
          RETURNING ${STOCK_COLUMNS}`,
        [before.id, input.quantity, now],
      );
      if (!rows[0]) {
        throw new InventoryError(
          "INSUFFICIENT_STOCK",
          `Requested ${input.quantity} but only ${before.onHand - before.reserved} available`,
        );
      }
      const after = toStockItem(rows[0] as Row);
      const reservation: Reservation = {
        id: randomUUID(),
        stockItemId: after.id,
        storeId: after.storeId,
        productId: after.productId,
        variantId: after.variantId,
        quantity: input.quantity,
        status: "active",
        orderId: input.orderId ?? null,
        expiresAt: new Date(now.getTime() + input.ttlMs),
        createdAt: now,
        updatedAt: now,
      };
      await client.query(
        `INSERT INTO reservations
           (id, stock_item_id, store_id, product_id, variant_id, quantity,
            status, order_id, expires_at, created_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, 'active', $7, $8, $9, $9)`,
        [
          reservation.id, reservation.stockItemId, reservation.storeId,
          reservation.productId, reservation.variantId, reservation.quantity,
          reservation.orderId, reservation.expiresAt, now,
        ],
      );
      await insertMovement(
        client,
        buildMovement(before, after, "reserve", input.quantity,
          "reservation_created", input.actorId, reservation.id, now),
      );
      await publishEvent(client, {
        type: "stock.reserved",
        aggregateId: after.id,
        payload: {
          ...stockEventPayload(after),
          reservationId: reservation.id,
          quantity: input.quantity,
          orderId: reservation.orderId,
          expiresAt: reservation.expiresAt.toISOString(),
        },
      });
      const low = lowStockEvent(before, after);
      if (low) await publishEvent(client, low);
      return { reservation, item: after };
    });
  }

  /** Release path shared by explicit release, confirm-on-expired, expiry. */
  private async releaseInTx(
    client: pg.PoolClient,
    reservation: Reservation,
    status: "released" | "expired",
    reason: string,
    actorId: string,
    now: Date,
  ): Promise<ReservationResult> {
    const { rows } = await client.query(
      `SELECT ${STOCK_COLUMNS} FROM stock_items WHERE id = $1 FOR UPDATE`,
      [reservation.stockItemId],
    );
    const before = toStockItem(rows[0] as Row);
    const after = applyRelease(before, reservation.quantity, now);
    await this.writeCounters(client, after);
    await client.query(
      `UPDATE reservations SET status = $2, updated_at = $3 WHERE id = $1`,
      [reservation.id, status, now],
    );
    await insertMovement(
      client,
      buildMovement(before, after, "release", reservation.quantity,
        reason, actorId, reservation.id, now),
    );
    await publishEvent(client, {
      type: "stock.released",
      aggregateId: after.id,
      payload: {
        ...stockEventPayload(after),
        reservationId: reservation.id,
        quantity: reservation.quantity,
        reason,
      },
    });
    return { reservation: { ...reservation, status, updatedAt: now }, item: after };
  }

  private async selectReservationForUpdate(
    client: pg.PoolClient,
    reservationId: string,
  ): Promise<Reservation> {
    const { rows } = await client.query(
      `SELECT ${RESERVATION_COLUMNS} FROM reservations WHERE id = $1 FOR UPDATE`,
      [reservationId],
    );
    if (!rows[0]) {
      throw new InventoryError("RESERVATION_NOT_FOUND", "Reservation not found");
    }
    return toReservation(rows[0] as Row);
  }

  async releaseReservation(
    reservationId: string,
    reason: string,
    actorId: string,
    now: Date,
  ): Promise<ReservationResult> {
    let expired = false;
    const result = await this.tx(async (client) => {
      const reservation = await this.selectReservationForUpdate(client, reservationId);
      if (reservation.status !== "active") {
        throw new InventoryError(
          "RESERVATION_NOT_ACTIVE",
          `Reservation is ${reservation.status}, cannot release`,
        );
      }
      if (isReservationExpired(reservation, now)) {
        // Auto-release commits, then the caller still sees EXPIRED.
        expired = true;
        return this.releaseInTx(client, reservation, "expired", "reservation_expired", actorId, now);
      }
      return this.releaseInTx(client, reservation, "released", reason, actorId, now);
    });
    if (expired) {
      throw new InventoryError("RESERVATION_EXPIRED", "Reservation already expired and was auto-released");
    }
    return result;
  }

  async confirmReservation(
    reservationId: string,
    actorId: string,
    now: Date,
  ): Promise<ReservationResult> {
    let expired = false;
    const result = await this.tx(async (client) => {
      const reservation = await this.selectReservationForUpdate(client, reservationId);
      if (reservation.status !== "active") {
        throw new InventoryError(
          "RESERVATION_NOT_ACTIVE",
          `Reservation is ${reservation.status}, cannot confirm`,
        );
      }
      if (isReservationExpired(reservation, now)) {
        expired = true;
        return this.releaseInTx(client, reservation, "expired", "reservation_expired", actorId, now);
      }
      const { rows } = await client.query(
        `SELECT ${STOCK_COLUMNS} FROM stock_items WHERE id = $1 FOR UPDATE`,
        [reservation.stockItemId],
      );
      const before = toStockItem(rows[0] as Row);
      const after = applyConfirm(before, reservation.quantity, now);
      await this.writeCounters(client, after);
      await client.query(
        `UPDATE reservations SET status = 'confirmed', updated_at = $2 WHERE id = $1`,
        [reservation.id, now],
      );
      await insertMovement(
        client,
        buildMovement(before, after, "confirm", reservation.quantity,
          "reservation_confirmed", actorId, reservation.id, now),
      );
      await publishEvent(client, {
        type: "stock.confirmed",
        aggregateId: after.id,
        payload: {
          ...stockEventPayload(after),
          reservationId: reservation.id,
          quantity: reservation.quantity,
          orderId: reservation.orderId,
        },
      });
      const low = lowStockEvent(before, after);
      if (low) await publishEvent(client, low);
      return {
        reservation: { ...reservation, status: "confirmed" as const, updatedAt: now },
        item: after,
      };
    });
    if (expired) {
      throw new InventoryError("RESERVATION_EXPIRED", "Reservation already expired and was auto-released");
    }
    return result;
  }

  async getReservation(reservationId: string): Promise<Reservation | null> {
    const { rows } = await this.pool.query(
      `SELECT ${RESERVATION_COLUMNS} FROM reservations WHERE id = $1`,
      [reservationId],
    );
    return rows[0] ? toReservation(rows[0] as Row) : null;
  }

  async expireReservations(now: Date): Promise<number> {
    return this.tx(async (client) => {
      // SKIP LOCKED: multiple replicas can sweep concurrently without
      // blocking each other; each expired reservation is taken once.
      const { rows } = await client.query(
        `SELECT ${RESERVATION_COLUMNS} FROM reservations
          WHERE status = 'active' AND expires_at <= $1
          ORDER BY stock_item_id, created_at
          FOR UPDATE SKIP LOCKED`,
        [now],
      );
      for (const row of rows) {
        await this.releaseInTx(
          client,
          toReservation(row as Row),
          "expired",
          "reservation_expired",
          "inventory-service",
          now,
        );
      }
      return rows.length;
    });
  }

  async listMovements(filter: MovementFilter): Promise<StockMovement[]> {
    const conditions: string[] = [];
    const params: unknown[] = [];
    if (filter.storeId !== undefined) {
      params.push(filter.storeId);
      conditions.push(`store_id = $${params.length}`);
    }
    if (filter.productId !== undefined) {
      params.push(filter.productId);
      conditions.push(`product_id = $${params.length}`);
    }
    if (filter.variantId !== undefined) {
      params.push(filter.variantId);
      conditions.push(`variant_id IS NOT DISTINCT FROM $${params.length}::uuid`);
    }
    params.push(Math.min(filter.limit, 50), Math.max(filter.offset, 0));
    const where = conditions.length ? `WHERE ${conditions.join(" AND ")}` : "";
    const { rows } = await this.pool.query(
      `SELECT ${MOVEMENT_COLUMNS} FROM stock_movements
        ${where}
        ORDER BY created_at ASC, id ASC
        LIMIT $${params.length - 1} OFFSET $${params.length}`,
      params,
    );
    return rows.map((r) => toMovement(r as Row));
  }

  async ping(): Promise<void> {
    await this.pool.query("SELECT 1");
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}

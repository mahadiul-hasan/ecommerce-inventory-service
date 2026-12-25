import { randomUUID } from "node:crypto";
import {
  InventoryError,
  applyAdjust,
  applyConfirm,
  applyRelease,
  applyReserve,
  applyReturn,
  assertValidQuantity,
  assertValidThreshold,
  availableOf,
  crossedLowStockThreshold,
  isLowStock,
  isReservationExpired,
  type Reservation,
  type StockItem,
  type StockMovement,
  type StockMovementType,
} from "../domain/inventory.js";
import type { DomainEvent } from "../events/outbox.js";

// Storage interface for inventory. Operations are deliberately coarse
// (reserve/release/confirm/adjust as single calls) so each implementation
// can make them atomic:
//   - Postgres: one transaction per operation; reserve uses a conditional
//     UPDATE ... WHERE on_hand - reserved >= qty, so concurrent checkouts
//     can never oversell.
//   - In-memory: guard + mutation run in one synchronous critical section
//     (no await in between), which is atomic within a single process.
// Every operation also appends a StockMovement ledger entry and emits
// domain events (outbox rows in Postgres, in-process list in memory).

export interface StockKey {
  storeId: string;
  productId: string;
  variantId?: string | null;
}

export interface CreateStockInput extends StockKey {
  onHand: number;
  lowStockThreshold: number;
  actorId: string;
  reason?: string;
}

export interface AdjustStockInput extends StockKey {
  /** Signed delta, e.g. +50 new shipment, -2 damaged. */
  delta: number;
  reason: string;
  actorId: string;
}

export interface ReturnStockInput extends StockKey {
  quantity: number;
  reason: string;
  actorId: string;
}

export interface ReserveInput extends StockKey {
  quantity: number;
  orderId?: string | null;
  ttlMs: number;
  actorId: string;
}

export interface MovementFilter {
  storeId?: string;
  productId?: string;
  variantId?: string | null;
  limit: number;
  offset: number;
}

export interface StockChangeResult {
  item: StockItem;
  movement: StockMovement;
}

export interface ReservationResult {
  reservation: Reservation;
  item: StockItem;
}

export interface InventoryStore {
  createStockItem(input: CreateStockInput, now: Date): Promise<StockItem>;
  getStock(key: StockKey): Promise<StockItem | null>;
  listStockByStore(storeId: string, limit: number, offset: number): Promise<StockItem[]>;
  /** Items at/below their low-stock threshold, optionally for one store. */
  listLowStock(storeId?: string): Promise<StockItem[]>;
  setLowStockThreshold(
    key: StockKey,
    threshold: number,
    actorId: string,
    now: Date,
  ): Promise<StockItem>;
  adjustStock(input: AdjustStockInput, now: Date): Promise<StockChangeResult>;
  returnStock(input: ReturnStockInput, now: Date): Promise<StockChangeResult>;
  /** Atomic no-oversell hold. Throws INSUFFICIENT_STOCK if unavailable. */
  reserve(input: ReserveInput, now: Date): Promise<ReservationResult>;
  releaseReservation(
    reservationId: string,
    reason: string,
    actorId: string,
    now: Date,
  ): Promise<ReservationResult>;
  confirmReservation(
    reservationId: string,
    actorId: string,
    now: Date,
  ): Promise<ReservationResult>;
  getReservation(reservationId: string): Promise<Reservation | null>;
  /** Auto-release every active reservation past its expiry. Returns count. */
  expireReservations(now: Date): Promise<number>;
  listMovements(filter: MovementFilter): Promise<StockMovement[]>;
  ping(): Promise<void>;
  close(): Promise<void>;
}

// --- Shared ledger/event builders (used by both implementations) ---

export function buildMovement(
  before: StockItem,
  after: StockItem,
  type: StockMovementType,
  quantity: number,
  reason: string,
  actorId: string,
  reservationId: string | null,
  now: Date,
): StockMovement {
  return {
    id: randomUUID(),
    stockItemId: after.id,
    storeId: after.storeId,
    productId: after.productId,
    variantId: after.variantId,
    type,
    quantity,
    onHandBefore: before.onHand,
    onHandAfter: after.onHand,
    reservedBefore: before.reserved,
    reservedAfter: after.reserved,
    reason,
    actorId,
    reservationId,
    createdAt: now,
  };
}

export function stockEventPayload(item: StockItem): Record<string, unknown> {
  return {
    stockItemId: item.id,
    storeId: item.storeId,
    productId: item.productId,
    variantId: item.variantId,
    onHand: item.onHand,
    reserved: item.reserved,
    available: availableOf(item),
  };
}

/** stock.low event when a change crosses the threshold downward, else null. */
export function lowStockEvent(before: StockItem, after: StockItem): DomainEvent | null {
  if (!crossedLowStockThreshold(before, after)) return null;
  return {
    type: "stock.low",
    aggregateId: after.id,
    payload: { ...stockEventPayload(after), lowStockThreshold: after.lowStockThreshold },
  };
}

function stockKeyId(key: StockKey): string {
  return `${key.storeId}|${key.productId}|${key.variantId ?? ""}`;
}

/**
 * In-memory fallback so the service boots standalone with no Postgres
 * (same pattern as the Phase 1 Go services). Data is lost on restart and
 * not shared between replicas - development/testing only.
 *
 * Atomicity: every method body is fully synchronous (no await between the
 * availability guard and the mutation), so concurrent async callers in
 * this process can never interleave inside an operation or oversell.
 */
export class InMemoryInventoryStore implements InventoryStore {
  private readonly stockByKey = new Map<string, StockItem>();
  private readonly reservations = new Map<string, Reservation>();
  private readonly movements: StockMovement[] = [];
  /** Events that Postgres mode would write to the outbox. */
  readonly events: DomainEvent[] = [];

  private requireStock(key: StockKey): StockItem {
    const item = this.stockByKey.get(stockKeyId(key));
    if (!item) throw new InventoryError("STOCK_NOT_FOUND", "No stock record for this item");
    return item;
  }

  private record(
    before: StockItem,
    after: StockItem,
    type: StockMovementType,
    quantity: number,
    reason: string,
    actorId: string,
    reservationId: string | null,
    now: Date,
  ): StockMovement {
    const movement = buildMovement(before, after, type, quantity, reason, actorId, reservationId, now);
    this.movements.push(movement);
    this.stockByKey.set(stockKeyId(after), { ...after });
    const low = lowStockEvent(before, after);
    if (low) this.events.push(low);
    return movement;
  }

  async createStockItem(input: CreateStockInput, now: Date): Promise<StockItem> {
    if (!Number.isInteger(input.onHand) || input.onHand < 0) {
      throw new InventoryError("INVALID_QUANTITY", "Initial onHand must be a non-negative integer");
    }
    assertValidThreshold(input.lowStockThreshold);
    const key = stockKeyId(input);
    if (this.stockByKey.has(key)) {
      throw new InventoryError("STOCK_ALREADY_EXISTS", "Stock record already exists for this item");
    }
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
    const empty = { ...item, onHand: 0 };
    this.record(empty, item, "adjust", input.onHand, input.reason ?? "initial_stock", input.actorId, null, now);
    return { ...item };
  }

  async getStock(key: StockKey): Promise<StockItem | null> {
    const item = this.stockByKey.get(stockKeyId(key));
    return item ? { ...item } : null;
  }

  async listStockByStore(storeId: string, limit: number, offset: number): Promise<StockItem[]> {
    return [...this.stockByKey.values()]
      .filter((i) => i.storeId === storeId)
      .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime())
      .slice(Math.max(offset, 0), Math.max(offset, 0) + Math.min(limit, 50))
      .map((i) => ({ ...i }));
  }

  async listLowStock(storeId?: string): Promise<StockItem[]> {
    return [...this.stockByKey.values()]
      .filter((i) => (storeId === undefined || i.storeId === storeId) && isLowStock(i))
      .map((i) => ({ ...i }));
  }

  async setLowStockThreshold(
    key: StockKey,
    threshold: number,
    _actorId: string,
    now: Date,
  ): Promise<StockItem> {
    assertValidThreshold(threshold);
    const item = this.requireStock(key);
    const updated = { ...item, lowStockThreshold: threshold, updatedAt: now };
    this.stockByKey.set(stockKeyId(key), updated);
    return { ...updated };
  }

  async adjustStock(input: AdjustStockInput, now: Date): Promise<StockChangeResult> {
    const before = this.requireStock(input);
    const after = applyAdjust(before, input.delta, now);
    const movement = this.record(before, after, "adjust", Math.abs(input.delta), input.reason, input.actorId, null, now);
    return { item: { ...after }, movement };
  }

  async returnStock(input: ReturnStockInput, now: Date): Promise<StockChangeResult> {
    const before = this.requireStock(input);
    const after = applyReturn(before, input.quantity, now);
    const movement = this.record(before, after, "return", input.quantity, input.reason, input.actorId, null, now);
    return { item: { ...after }, movement };
  }

  async reserve(input: ReserveInput, now: Date): Promise<ReservationResult> {
    assertValidQuantity(input.quantity);
    const before = this.requireStock(input);
    // Guard + mutation in one synchronous section: cannot oversell.
    const after = applyReserve(before, input.quantity, now);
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
    this.reservations.set(reservation.id, reservation);
    this.record(before, after, "reserve", input.quantity, "reservation_created", input.actorId, reservation.id, now);
    this.events.push({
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
    return { reservation: { ...reservation }, item: { ...after } };
  }

  private requireReservation(reservationId: string): Reservation {
    const reservation = this.reservations.get(reservationId);
    if (!reservation) {
      throw new InventoryError("RESERVATION_NOT_FOUND", "Reservation not found");
    }
    return reservation;
  }

  /** Shared release path for explicit release and expiry auto-release. */
  private releaseInternal(
    reservation: Reservation,
    status: "released" | "expired",
    reason: string,
    actorId: string,
    now: Date,
  ): ReservationResult {
    const before = this.requireStock(reservation);
    const after = applyRelease(before, reservation.quantity, now);
    const updated: Reservation = { ...reservation, status, updatedAt: now };
    this.reservations.set(reservation.id, updated);
    this.record(before, after, "release", reservation.quantity, reason, actorId, reservation.id, now);
    this.events.push({
      type: "stock.released",
      aggregateId: after.id,
      payload: {
        ...stockEventPayload(after),
        reservationId: reservation.id,
        quantity: reservation.quantity,
        reason,
      },
    });
    return { reservation: { ...updated }, item: { ...after } };
  }

  async releaseReservation(
    reservationId: string,
    reason: string,
    actorId: string,
    now: Date,
  ): Promise<ReservationResult> {
    const reservation = this.requireReservation(reservationId);
    if (reservation.status !== "active") {
      throw new InventoryError(
        "RESERVATION_NOT_ACTIVE",
        `Reservation is ${reservation.status}, cannot release`,
      );
    }
    if (isReservationExpired(reservation, now)) {
      this.releaseInternal(reservation, "expired", "reservation_expired", actorId, now);
      throw new InventoryError("RESERVATION_EXPIRED", "Reservation already expired and was auto-released");
    }
    return this.releaseInternal(reservation, "released", reason, actorId, now);
  }

  async confirmReservation(
    reservationId: string,
    actorId: string,
    now: Date,
  ): Promise<ReservationResult> {
    const reservation = this.requireReservation(reservationId);
    if (reservation.status !== "active") {
      throw new InventoryError(
        "RESERVATION_NOT_ACTIVE",
        `Reservation is ${reservation.status}, cannot confirm`,
      );
    }
    if (isReservationExpired(reservation, now)) {
      this.releaseInternal(reservation, "expired", "reservation_expired", actorId, now);
      throw new InventoryError("RESERVATION_EXPIRED", "Reservation already expired and was auto-released");
    }
    const before = this.requireStock(reservation);
    const after = applyConfirm(before, reservation.quantity, now);
    const updated: Reservation = { ...reservation, status: "confirmed", updatedAt: now };
    this.reservations.set(reservation.id, updated);
    this.record(before, after, "confirm", reservation.quantity, "reservation_confirmed", actorId, reservation.id, now);
    this.events.push({
      type: "stock.confirmed",
      aggregateId: after.id,
      payload: {
        ...stockEventPayload(after),
        reservationId: reservation.id,
        quantity: reservation.quantity,
        orderId: reservation.orderId,
      },
    });
    return { reservation: { ...updated }, item: { ...after } };
  }

  async getReservation(reservationId: string): Promise<Reservation | null> {
    const reservation = this.reservations.get(reservationId);
    return reservation ? { ...reservation } : null;
  }

  async expireReservations(now: Date): Promise<number> {
    let expired = 0;
    for (const reservation of [...this.reservations.values()]) {
      if (isReservationExpired(reservation, now)) {
        this.releaseInternal(reservation, "expired", "reservation_expired", "inventory-service", now);
        expired += 1;
      }
    }
    return expired;
  }

  async listMovements(filter: MovementFilter): Promise<StockMovement[]> {
    return this.movements
      .filter(
        (m) =>
          (filter.storeId === undefined || m.storeId === filter.storeId) &&
          (filter.productId === undefined || m.productId === filter.productId) &&
          (filter.variantId === undefined || m.variantId === filter.variantId),
      )
      .slice(Math.max(filter.offset, 0), Math.max(filter.offset, 0) + Math.min(filter.limit, 50))
      .map((m) => ({ ...m }));
  }

  async ping(): Promise<void> {
    // Always ready: no external dependency.
  }

  async close(): Promise<void> {
    this.stockByKey.clear();
    this.reservations.clear();
  }
}

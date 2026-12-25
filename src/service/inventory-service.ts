import {
  InventoryError,
  availableOf,
  type Reservation,
  type StockItem,
  type StockMovement,
} from "../domain/inventory.js";
import {
  assertStoreScope,
  type StoreMembershipClaim,
} from "../rbac/permissions.js";
import type {
  InventoryStore,
  MovementFilter,
  ReservationResult,
  ReserveManyResult,
  StockChangeResult,
  StockKey,
  StockListFilter,
} from "../repository/inventory-store.js";

// Application service: seller-facing operations are store-scope checked
// here (actor memberships passed in context, verified by store-service /
// gateway claims); reserve/release/confirm are internal order-service
// calls with no seller membership. Transport (gRPC handlers, later)
// calls this layer only - never the store directly.

export interface SellerActor {
  actorId: string;
  memberships: readonly StoreMembershipClaim[];
}

export interface Availability {
  storeId: string;
  productId: string;
  variantId: string | null;
  onHand: number;
  reserved: number;
  available: number;
  lowStock: boolean;
}

export interface InventoryOptions {
  reservationTtlMs: number;
  defaultLowStockThreshold: number;
}

export class InventoryService {
  constructor(
    private readonly store: InventoryStore,
    private readonly opts: InventoryOptions,
    private readonly clock: () => Date = () => new Date(),
  ) {}

  // --- Seller-facing (store-scope checked) ---

  async createStockItem(
    actor: SellerActor,
    input: StockKey & { onHand: number; lowStockThreshold?: number },
  ): Promise<StockItem> {
    assertStoreScope(actor.memberships, input.storeId, "inventory:adjust");
    return this.store.createStockItem(
      {
        ...input,
        lowStockThreshold: input.lowStockThreshold ?? this.opts.defaultLowStockThreshold,
        actorId: actor.actorId,
      },
      this.clock(),
    );
  }

  async adjustStock(
    actor: SellerActor,
    input: StockKey & { delta: number; reason: string },
  ): Promise<StockChangeResult> {
    assertStoreScope(actor.memberships, input.storeId, "inventory:adjust");
    return this.store.adjustStock({ ...input, actorId: actor.actorId }, this.clock());
  }

  async returnStock(
    actor: SellerActor,
    input: StockKey & { quantity: number; reason: string },
  ): Promise<StockChangeResult> {
    assertStoreScope(actor.memberships, input.storeId, "inventory:adjust");
    return this.store.returnStock({ ...input, actorId: actor.actorId }, this.clock());
  }

  async setLowStockThreshold(
    actor: SellerActor,
    key: StockKey,
    threshold: number,
  ): Promise<StockItem> {
    assertStoreScope(actor.memberships, key.storeId, "inventory:threshold:update");
    return this.store.setLowStockThreshold(key, threshold, actor.actorId, this.clock());
  }

  async listStoreStock(
    actor: SellerActor,
    storeId: string,
    limit: number,
    offset: number,
  ): Promise<StockItem[]> {
    assertStoreScope(actor.memberships, storeId, "inventory:read");
    return this.store.listStockByStore(storeId, limit, offset);
  }

  async listLowStock(actor: SellerActor, storeId: string): Promise<StockItem[]> {
    assertStoreScope(actor.memberships, storeId, "inventory:read");
    return this.store.listLowStock(storeId);
  }

  async listMovements(actor: SellerActor, filter: MovementFilter): Promise<StockMovement[]> {
    if (!filter.storeId) {
      throw new InventoryError("STOCK_NOT_FOUND", "storeId is required to list movements");
    }
    assertStoreScope(actor.memberships, filter.storeId, "inventory:read");
    return this.store.listMovements(filter);
  }

  /** Paged seller stock list (ListStock rpc). */
  async listStockPage(
    actor: SellerActor,
    storeId: string,
    limit: number,
    offset: number,
    filter?: StockListFilter,
  ): Promise<{ items: StockItem[]; total: number }> {
    assertStoreScope(actor.memberships, storeId, "inventory:read");
    const [items, total] = await Promise.all([
      this.store.listStockByStore(storeId, limit, offset, filter),
      this.store.countStockByStore(storeId, filter),
    ]);
    return { items, total };
  }

  /** Paged low-stock list (ListLowStock rpc). */
  async listLowStockPage(
    actor: SellerActor,
    storeId: string,
    limit: number,
    offset: number,
  ): Promise<{ items: StockItem[]; total: number }> {
    assertStoreScope(actor.memberships, storeId, "inventory:read");
    const all = await this.store.listLowStock(storeId);
    return { items: all.slice(offset, offset + limit), total: all.length };
  }

  /** Paged movement ledger (ListStockMovements rpc). */
  async listMovementsPage(
    actor: SellerActor,
    filter: MovementFilter,
  ): Promise<{ movements: StockMovement[]; total: number }> {
    if (!filter.storeId) {
      throw new InventoryError("STOCK_NOT_FOUND", "storeId is required to list movements");
    }
    assertStoreScope(actor.memberships, filter.storeId, "inventory:read");
    const [movements, total] = await Promise.all([
      this.store.listMovements(filter),
      this.store.countMovements(filter),
    ]);
    return { movements, total };
  }

  // --- Internal (order-service / gateway; no seller membership) ---

  /** Availability for product pages and checkout pre-checks. */
  async getAvailability(key: StockKey): Promise<Availability | null> {
    const item = await this.store.getStock(key);
    if (!item) return null;
    const available = availableOf(item);
    return {
      storeId: item.storeId,
      productId: item.productId,
      variantId: item.variantId,
      onHand: item.onHand,
      reserved: item.reserved,
      available,
      lowStock: available <= item.lowStockThreshold,
    };
  }

  /**
   * Hold stock for a checkout/order. Atomic no-oversell (see repository):
   * throws INSUFFICIENT_STOCK when fewer than `quantity` are available.
   * The hold auto-expires after the reservation TTL unless confirmed.
   */
  async reserve(
    input: StockKey & { quantity: number; orderId?: string | null; ttlMs?: number },
  ): Promise<ReservationResult> {
    return this.store.reserve(
      {
        ...input,
        ttlMs: input.ttlMs ?? this.opts.reservationTtlMs,
        actorId: "order-service",
      },
      this.clock(),
    );
  }

  async releaseReservation(reservationId: string, reason = "order_cancelled"): Promise<ReservationResult> {
    return this.store.releaseReservation(reservationId, reason, "order-service", this.clock());
  }

  async confirmReservation(reservationId: string): Promise<ReservationResult> {
    return this.store.confirmReservation(reservationId, "order-service", this.clock());
  }

  /** Full stock record for GetStock; null when no record exists. */
  async getStockItem(key: StockKey): Promise<StockItem | null> {
    return this.store.getStock(key);
  }

  /**
   * All-or-nothing multi-item reserve for one order (ReserveStock rpc).
   * Idempotent on idempotencyKey: a replay returns the original
   * reservations without holding stock twice.
   */
  async reserveMany(input: {
    orderId: string;
    items: Array<StockKey & { quantity: number }>;
    ttlMs?: number;
    idempotencyKey?: string | null;
  }): Promise<ReserveManyResult> {
    return this.store.reserveMany(
      {
        orderId: input.orderId,
        items: input.items,
        ttlMs: input.ttlMs ?? this.opts.reservationTtlMs,
        idempotencyKey: input.idempotencyKey ?? null,
        actorId: "order-service",
      },
      this.clock(),
    );
  }

  /** Release every active reservation for an order; idempotent. */
  async releaseReservationsByOrder(
    orderId: string,
    reason = "order_cancelled",
  ): Promise<Reservation[]> {
    return this.store.releaseReservationsByOrder(
      orderId,
      reason,
      "order-service",
      this.clock(),
    );
  }

  /** Confirm every active reservation for an order; replay-safe. */
  async confirmReservationsByOrder(orderId: string): Promise<Reservation[]> {
    return this.store.confirmReservationsByOrder(orderId, "order-service", this.clock());
  }

  async getReservation(reservationId: string): Promise<Reservation | null> {
    return this.store.getReservation(reservationId);
  }

  /** Periodic sweep: auto-release reservations past their expiry. */
  async expireReservations(): Promise<number> {
    return this.store.expireReservations(this.clock());
  }
}

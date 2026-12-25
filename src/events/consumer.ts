import amqp from "amqplib";
import type { InventoryService } from "../service/inventory-service.js";
import { EVENTS_EXCHANGE, type EventEnvelope } from "./publisher.js";

// Consumer for order.status_changed: when an order is cancelled, release
// every active stock reservation held for it. The handler is idempotent
// (unknown orders and already-released reservations are ignored), because
// RabbitMQ delivery is at-least-once and order-service may also call
// ReleaseReservation directly.
//
// Only started when RABBITMQ_URL is set. Durable queue
// "inventory-service.order-events" bound to the platform.events topic
// exchange with routing key "order.status_changed".

export const ORDER_EVENTS_QUEUE = "inventory-service.order-events";
export const ORDER_STATUS_CHANGED = "order.status_changed";

export interface OrderStatusChangedPayload {
  orderId: string;
  storeId?: string;
  customerUserId?: string;
  previousStatus?: string;
  newStatus: string;
  actorUserId?: string;
  reason?: string;
}

export interface HandleResult {
  /** Reservations released by this message (0 when ignored). */
  released: number;
  ignored: boolean;
}

/**
 * Pure handler logic, unit-tested with fake envelopes. Throws only on
 * malformed input or a real store failure (caller decides ack/nack).
 */
export async function handleOrderStatusChanged(
  envelope: Partial<EventEnvelope> & { payload?: Partial<OrderStatusChangedPayload> },
  service: Pick<InventoryService, "releaseReservationsByOrder">,
): Promise<HandleResult> {
  if (envelope.eventType !== ORDER_STATUS_CHANGED) {
    return { released: 0, ignored: true };
  }
  const payload = envelope.payload;
  if (!payload || typeof payload.orderId !== "string" || payload.orderId.length === 0) {
    throw new Error("order.status_changed payload is missing orderId");
  }
  if (payload.newStatus !== "cancelled") {
    return { released: 0, ignored: true };
  }
  const released = await service.releaseReservationsByOrder(
    payload.orderId,
    "order_cancelled",
  );
  return { released: released.length, ignored: false };
}

/** Minimal channel seam so tests can drive the consumer with a fake. */
export interface ConsumerChannel {
  assertExchange(exchange: string, type: string, options?: object): Promise<unknown>;
  assertQueue(queue: string, options?: object): Promise<unknown>;
  bindQueue(queue: string, exchange: string, routingKey: string): Promise<unknown>;
  prefetch(count: number): Promise<unknown> | unknown;
  consume(
    queue: string,
    onMessage: (msg: ConsumerMessage | null) => void,
    options?: object,
  ): Promise<unknown>;
  ack(msg: ConsumerMessage): void;
  nack(msg: ConsumerMessage, allUpTo?: boolean, requeue?: boolean): void;
}

export interface ConsumerMessage {
  content: Buffer;
  fields: { redelivered?: boolean; routingKey?: string };
}

/**
 * Wire a channel (real amqplib or fake) to the handler. Ack policy:
 *  - success / ignored / malformed JSON (poison): ack
 *  - handler failure: nack with requeue once, then drop (no DLQ configured
 *    yet; the failure is logged) so a bad message cannot loop forever.
 */
export async function startConsumerOnChannel(
  channel: ConsumerChannel,
  service: Pick<InventoryService, "releaseReservationsByOrder">,
  logger: Pick<Console, "log" | "error"> = console,
): Promise<void> {
  await channel.assertExchange(EVENTS_EXCHANGE, "topic", { durable: true });
  await channel.assertQueue(ORDER_EVENTS_QUEUE, { durable: true });
  await channel.bindQueue(ORDER_EVENTS_QUEUE, EVENTS_EXCHANGE, ORDER_STATUS_CHANGED);
  await channel.prefetch(10);
  await channel.consume(ORDER_EVENTS_QUEUE, (msg) => {
    if (!msg) return;
    void (async () => {
      let envelope: EventEnvelope;
      try {
        envelope = JSON.parse(msg.content.toString("utf8")) as EventEnvelope;
      } catch {
        logger.error("[consumer] dropping malformed order event (not JSON)");
        channel.ack(msg);
        return;
      }
      try {
        const result = await handleOrderStatusChanged(envelope, service);
        if (!result.ignored) {
          logger.log(
            `[consumer] order ${envelope.payload?.orderId ?? "?"} cancelled: ` +
              `released ${result.released} reservation(s)`,
          );
        }
        channel.ack(msg);
      } catch (err) {
        logger.error("[consumer] order.status_changed handling failed", err);
        channel.nack(msg, false, !msg.fields.redelivered);
      }
    })();
  });
}

export interface RunningConsumer {
  close(): Promise<void>;
}

/** Connect to RabbitMQ and start consuming. Caller handles connect errors. */
export async function startOrderEventsConsumer(
  rabbitmqUrl: string,
  service: Pick<InventoryService, "releaseReservationsByOrder">,
  logger: Pick<Console, "log" | "error"> = console,
): Promise<RunningConsumer> {
  const connection = await amqp.connect(rabbitmqUrl);
  const channel = await connection.createChannel();
  await startConsumerOnChannel(channel as unknown as ConsumerChannel, service, logger);
  logger.log(
    `[consumer] ${ORDER_EVENTS_QUEUE} bound to ${EVENTS_EXCHANGE} (${ORDER_STATUS_CHANGED})`,
  );
  return {
    close: async () => {
      await channel.close().catch(() => undefined);
      await connection.close().catch(() => undefined);
    },
  };
}

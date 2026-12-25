// Environment configuration. No secrets in code: every value comes from the
// environment (see .env.example).
//
// DATABASE_URL is OPTIONAL: without it the service boots on an in-memory
// store for standalone local development (same pattern as the Phase 1 Go
// services). Production must set DATABASE_URL - in-memory stock data is
// lost on restart and not shared between replicas.
export type StorageMode = "postgres" | "memory";

export interface Config {
  serviceName: string;
  port: number;
  grpcPort: number;
  databaseUrl: string | null;
  rabbitmqUrl: string | null;
  outboxPollMs: number;
  storageMode: StorageMode;
  reservationTtlMs: number;
  defaultLowStockThreshold: number;
}

function positiveNumber(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return fallback;
  const value = Number(raw);
  if (!Number.isFinite(value) || value <= 0) {
    throw new Error(`Environment variable ${name} must be a positive number`);
  }
  return value;
}

export function loadConfig(serviceName: string, defaultPort: number, defaultGrpcPort: number): Config {
  const databaseUrl = process.env.DATABASE_URL || null;
  return {
    serviceName,
    port: Number(process.env.HEALTH_PORT ?? process.env.PORT ?? defaultPort),
    grpcPort: Number(process.env.GRPC_PORT ?? defaultGrpcPort),
    databaseUrl,
    rabbitmqUrl: process.env.RABBITMQ_URL || null,
    outboxPollMs: Math.floor(positiveNumber("OUTBOX_POLL_MS", 2000)),
    storageMode: databaseUrl ? "postgres" : "memory",
    reservationTtlMs: positiveNumber("RESERVATION_TTL_MINUTES", 15) * 60 * 1000,
    defaultLowStockThreshold: Math.floor(positiveNumber("DEFAULT_LOW_STOCK_THRESHOLD", 5)),
  };
}

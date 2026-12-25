// Store-scoped RBAC for seller-facing inventory endpoints. Permissions are
// "resource:action" strings held by store roles. The scope check is the
// security core of multi-tenancy: being staff of store A grants NOTHING
// in store B. (Duplicated small helper, mirroring store-service's
// assertStoreScope - services never share files, only contracts.)
//
// Reserve/release/confirm are internal service-to-service calls from
// order-service and are NOT seller endpoints; they carry no store
// membership and are authorized by service identity at the transport
// layer instead. Seller reads/adjustments always go through this check.

export type StoreRole = "owner" | "manager" | "staff" | "delivery";

export interface StoreMembershipClaim {
  storeId: string;
  role: StoreRole;
}

export type InventoryPermission =
  | "inventory:read"
  | "inventory:adjust"
  | "inventory:threshold:update";

const ROLE_PERMISSIONS: Record<StoreRole, readonly InventoryPermission[]> = {
  owner: ["inventory:read", "inventory:adjust", "inventory:threshold:update"],
  manager: ["inventory:read", "inventory:adjust", "inventory:threshold:update"],
  staff: ["inventory:read"],
  // Delivery never sees or touches stock levels.
  delivery: [],
};

export class ForbiddenError extends Error {
  readonly code = "FORBIDDEN";
  constructor(message = "Forbidden") {
    super(message);
    this.name = "ForbiddenError";
  }
}

/**
 * Store-scope check. `memberships` are the actor's verified store
 * memberships (verified by store-service, carried as gateway-signed
 * claims). Throws FORBIDDEN unless the actor belongs to `storeId` with a
 * role holding `permission`.
 */
export function assertStoreScope(
  memberships: readonly StoreMembershipClaim[],
  storeId: string,
  permission: InventoryPermission,
): StoreMembershipClaim {
  const member = memberships.find((m) => m.storeId === storeId);
  if (!member) {
    throw new ForbiddenError("Actor is not a member of this store");
  }
  if (!ROLE_PERMISSIONS[member.role].includes(permission)) {
    throw new ForbiddenError(
      `Store role '${member.role}' lacks permission '${permission}'`,
    );
  }
  return member;
}

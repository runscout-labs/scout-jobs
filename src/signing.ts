import { createHash, createHmac, timingSafeEqual } from "node:crypto";

/**
 * Every request between scout-jobs and the Scout backend, in both directions,
 * carries these two headers. The signature covers the timestamp, method, path
 * (with query string) and a hash of the exact body bytes, so a captured request
 * can't be replayed later, sent to another endpoint, or altered.
 *
 *   x-scout-timestamp: <unix seconds>
 *   x-scout-signature: v1=<hex HMAC-SHA256(secret, canonical string)>
 *
 * canonical string = timestamp + "\n" + METHOD + "\n" + path + "\n" + hex(SHA-256(body))
 */
export const TIMESTAMP_HEADER = "x-scout-timestamp";
export const SIGNATURE_HEADER = "x-scout-signature";
/** Requests older or newer than this are rejected. */
export const MAX_SKEW_SECONDS = 300;

export type SignedRequest = {
  method: string;
  /** Path including any query string, e.g. "/v1/jobs?x=1". */
  path: string;
  /** Unix seconds, as sent in the timestamp header. */
  timestamp: string;
  body: string;
};

export function canonicalString(request: SignedRequest) {
  const bodyHash = createHash("sha256").update(request.body, "utf8").digest("hex");
  return [request.timestamp, request.method.toUpperCase(), request.path, bodyHash].join("\n");
}

export function sign(secret: string, request: SignedRequest) {
  return `v1=${createHmac("sha256", secret).update(canonicalString(request), "utf8").digest("hex")}`;
}

/** Headers to attach to an outgoing signed request. */
export function signedHeaders(secret: string, request: Omit<SignedRequest, "timestamp">, now = new Date()) {
  const timestamp = String(Math.floor(now.getTime() / 1000));
  return {
    [TIMESTAMP_HEADER]: timestamp,
    [SIGNATURE_HEADER]: sign(secret, { ...request, timestamp }),
  };
}

export type VerifyResult = { ok: true } | { ok: false; reason: "missing" | "stale" | "invalid" };

export function verify(
  secret: string,
  request: Omit<SignedRequest, "timestamp"> & { timestamp: string | undefined; signature: string | undefined },
  now = new Date(),
): VerifyResult {
  const { timestamp, signature } = request;
  if (!timestamp || !signature) return { ok: false, reason: "missing" };
  if (!/^\d{1,12}$/.test(timestamp)) return { ok: false, reason: "invalid" };
  const age = Math.abs(now.getTime() / 1000 - Number(timestamp));
  if (age > MAX_SKEW_SECONDS) return { ok: false, reason: "stale" };
  const expected = Buffer.from(sign(secret, { ...request, timestamp }), "utf8");
  const received = Buffer.from(signature, "utf8");
  if (expected.length !== received.length || !timingSafeEqual(expected, received)) return { ok: false, reason: "invalid" };
  return { ok: true };
}

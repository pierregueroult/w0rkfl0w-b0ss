import { createHash, timingSafeEqual } from "node:crypto";

const MIN_TOKEN_LENGTH = 16;

function digest(value: string): Buffer {
  return createHash("sha256").update(value).digest();
}

/**
 * Whether the request carries `Authorization: Bearer <APPROVER_TOKEN>`.
 * `resumeHook` does not authenticate its caller: this check is the only thing
 * that stops anyone who can guess a request id from deciding it. Without a
 * configured token of at least 16 characters, every request is refused.
 */
export function isApprover(request: Request): boolean {
  const expected = process.env.APPROVER_TOKEN ?? "";
  if (expected.length < MIN_TOKEN_LENGTH) return false;
  const header = request.headers.get("authorization") ?? "";
  const match = /^Bearer (.+)$/.exec(header);
  if (!match?.[1]) return false;
  return timingSafeEqual(digest(match[1]), digest(expected));
}

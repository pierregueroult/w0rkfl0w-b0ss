const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const RUN_ID = /^wrun_[0-9A-Za-z]{1,64}$/;

export const isRequestId = (value: string): boolean => UUID.test(value);
export const isRunId = (value: string): boolean => RUN_ID.test(value);

/** A trimmed string of 1 to `max` characters, or undefined. */
export function boundedText(value: unknown, max: number): string | undefined {
  if (typeof value !== "string") return undefined;
  const text = value.trim();
  return text.length > 0 && text.length <= max ? text : undefined;
}

export async function readJson(request: Request): Promise<Record<string, unknown> | undefined> {
  const body: unknown = await request.json().catch(() => undefined);
  if (typeof body !== "object" || body === null) return undefined;
  const entries: [string, unknown][] = Object.entries(body);
  return Object.fromEntries(entries);
}

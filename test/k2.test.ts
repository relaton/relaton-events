import { describe, expect, it } from "vitest";
import { k2RecordOf, produceToK2 } from "../src/k2";
import type { EventRow } from "../src/events";

// relaton-events#2: the K2 durable stream transport. The record shape and
// the failure contract (a K2 error never blocks the ingest response).

const ROW: EventRow = {
  id: 42,
  type: "record.changed",
  flavor: "iso",
  subject: "ISO 9001:2015",
  payload: '{"flavor":"iso","key":"ISO 9001:2015","reason":"updated"}',
  created_at: "2026-12-12 15:00:00",
};

describe("k2RecordOf", () => {
  it("carries the CloudEvents envelope in the headers and the payload as content", () => {
    const rec = k2RecordOf(ROW);
    expect(new TextDecoder().decode(rec.content)).toBe(ROW.payload);
    expect(rec.headers["ce-type"]).toBe("relaton.record.changed");
    expect(rec.headers["ce-source"]).toBe("https://events.relaton.org/iso");
    expect(rec.headers["ce-id"]).toBe("relaton-events:42");
    expect(rec.headers["ce-subject"]).toBe("ISO 9001:2015");
    expect(rec.headers["ce-time"]).toBe("2026-12-12T15:00:00.000Z");
  });
});

describe("produceToK2", () => {
  it("is a no-op without the binding or with no rows", async () => {
    expect(await produceToK2({} as never, [ROW])).toBe(true);
    expect(await produceToK2({ EVENTS: { send: async () => { throw new Error("unreachable"); } } } as never, [])).toBe(true);
  });

  it("reports success and failure from the binding result", async () => {
    const ok = { EVENTS: { send: async (records: unknown[]) => {
      expect(records).toHaveLength(1);
      return { success: true };
    } } };
    expect(await produceToK2(ok as never, [ROW])).toBe(true);

    const failed = { EVENTS: { send: async () => ({ success: false, error: { message: "overloaded", retryable: true } }) } };
    expect(await produceToK2(failed as never, [ROW])).toBe(false);
  });
});

// K2 durable stream transport (relaton-events#2). The stream is the event
// log of record: every accepted event is produced to it atomically beside
// the D1 insert, so webhook / SSE / feed consumers can replay from the
// log's offsets independently of the delivery cursors in D1. Delivery
// state per consumer still tracks its stream offset (deliver.ts), and a
// missed window replays from the log rather than re-reading D1 history.
// K2 is transport — invisible to the published AsyncAPI contract.
import type { Env } from "./env";
import type { EventRow } from "./events";

// One record per event: the CloudEvents envelope rides the record headers
// (the same envelope the webhook delivery carries), the typed payload is
// the record content.
export function k2RecordOf(row: EventRow): { content: Uint8Array; headers: Record<string, string> } {
  const encoder = new TextEncoder();
  return {
    content: encoder.encode(row.payload),
    headers: {
      "ce-specversion": "1.0",
      "ce-type": `relaton.${row.type}`,
      "ce-source": `https://events.relaton.org/${row.flavor}`,
      "ce-id": `relaton-events:${row.id}`,
      "ce-subject": row.subject,
      "ce-time": new Date(row.created_at + "Z").toISOString(),
      "content-type": "application/json",
    },
  };
}

// Produce the accepted events to the stream in ONE batch (atomic: all or
// none). A K2 failure never blocks the ingest response — the D1 rows are
// already durable and the delivery surfaces read D1 — but it is logged so
// the next ingest's produce covers the gap (the stream is a replay log,
// not the delivery path, so an ordering gap between D1 ids and stream
// offsets is benign for replay consumers: they tail the D1 cursor first).
export async function produceToK2(env: Env, rows: EventRow[]): Promise<boolean> {
  if (!env.EVENTS || rows.length === 0) return true;
  const result = await env.EVENTS.send(rows.map(k2RecordOf));
  if (!result.success) {
    console.error(`K2 produce failed: ${result.error?.message}`);
    return false;
  }
  return true;
}

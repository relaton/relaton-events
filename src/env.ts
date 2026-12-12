export interface Env {
  DB: D1Database;
  // K2 durable stream (relaton-events#2): the event log the delivery
  // surfaces replay from. Optional in the type so tests without the
  // binding typecheck; produceToK2 guards the absent binding.
  EVENTS?: {
    send(records: { content: Uint8Array | ArrayBuffer; headers?: Record<string, string> }[]):
      Promise<{ success: boolean; error?: { message: string; retryable?: boolean } }>;
  };
  ADMIN_TOKEN?: string;
}

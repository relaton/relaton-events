# ADR 0001: Event transport on K2 streams

- Status: Proposed
- Date: 2026-12-11
- Issue: relaton/relaton-events#2 (refines #1)

## Context

Issue #2 proposes to move the event plane transport onto Cloudflare K2. K2 is
a durable event stream on top of R2. It went into public beta on 2026-10-01.

The issue makes these assumptions:

1. The webhook dispatcher is a K2 consumer. Its delivery state tracks a stream
   offset.
2. Missed windows replay from the K2 log.
3. The SSE channel is a K2 consumer that tails the stream.
4. The subscription registry is in D1 or in a SQLite-backed Durable Object
   (DO). The issue asks for a decision.

We read the K2 documentation before we wrote code. Some of these assumptions
are not correct for K2 as it is today. This ADR records the K2 facts, a
corrected design, and the registry decision.

## K2 facts that constrain the design

Sources: [K2 announcement][blog], [K2 docs][docs], [Produce][produce],
[Consume][consume], [Limits][limits], and miniflare 4.173.1 with
`@cloudflare/workers-types` 5.20261209.1.

| Area | Fact |
| --- | --- |
| Plan | K2 is available on Workers Paid only. The account is on Workers Paid. |
| Binding | `"k2": [{ "binding": "EVENTS", "stream": "<32-hex stream id>" }]` in `wrangler.jsonc`. |
| Produce | `env.EVENTS.send([{ content, headers }])`. `content` is an `ArrayBuffer` or a `Uint8Array`. A batch is atomic. |
| Produce result | `{ success: true }`, or `{ success: false, error: { code, message, retryable } }`. `send()` does not throw. |
| Offsets | `send()` returns no offset. A consumed record has only `timestamp_ms`, `content` and `headers`. |
| Unknown outcome | Error `10212` means that K2 possibly stored the batch. K2 does not remove duplicates. |
| Consume | HTTP pull only, at `https://<stream>.k2.cloudflarestorage.com`, with an API token that has `K2 Consume`. A Worker-binding consumer and push consumers are on the roadmap. |
| Subscriptions | A subscription is a consumer group. It is immutable. `start_at` is `earliest` or `latest` only. There is no seek and no reset. |
| Delivery | At-least-once. Batches have a 5-minute lease, with `ack`, `nack` and `extend`. There is no order across workers that share a subscription. |
| Caps | 100 subscriptions for each stream. 128 active leases for each subscription. 20 streams for each account. |
| Retention | Default 7 days. Configurable from 1 hour to 30 days. |
| Size | 5 MB for each `send()`. About 1 MB for each record. A maximum of 32 headers for each record. |
| Local test | The Miniflare K2 binding is remote-only. It throws if no remote proxy is configured. `workers-types` has no K2 type. |
| Query | A K2 stream cannot be queried by key or by id. |

### Consequences of these facts

- An "offset" is not available to the producer or to the consumer. The
  delivery cursor cannot be a K2 offset.
- "Replay from the log" is not available as a seek. The only K2 replay is a
  new subscription from `earliest`, and it replays all retained records.
- One K2 subscription for each SSE connection is not possible. The cap is 100
  subscriptions, and each consumer needs an API token.
- The feeds (`/v1/feeds/*`) and `GET /v1/events/:id` need a queryable log.
  The D1 `events` table stays the system of record.

## Decision

The diagram shows the data flow. The sections after it give the rules for
each part.

```mermaid
flowchart LR
  Deploy[Deploy-completion workflow] -->|POST /admin/events| Ingest[Ingest route]
  Ingest -->|1. insert| D1[(D1 events log)]
  Ingest -->|2. send batch| K2[[K2 stream]]
  Cron[Cron dispatcher] -->|HTTP pull + ack| K2
  Cron -->|read subscribers| D1
  Cron --> SubDO[Subscriber DO<br/>delivery state + alarm]
  SubDO -->|signed POST| Hook[Webhook endpoint]
  Cron -->|forward batch| Hub[SSE hub DO]
  Hub -->|text/event-stream| Client[SSE client]
  Client -.->|Last-Event-ID replay| D1
  D1 --> Feeds[Atom / JSON feeds]
```

### 1. Producer: D1 first, then K2

The ingest route (`POST /admin/events` in `src/index.ts`) keeps the D1 insert.
The D1 `events.id` is the stable event identity. After the insert, the route
sends one K2 batch for the ingest:

- `content`: the payload bytes (`TextEncoder` over `events.payload`).
- `headers`: the CloudEvents headers from `eventHeaders()` in
  `src/events.ts`. `ce-id` is `relaton-events:<events.id>`.

If `error.retryable` is true, the producer retries with backoff. If the code
is `10212`, the producer sends the batch again. This is safe because each
consumer removes duplicates on `ce-id`.

### 2. Webhook dispatcher: one K2 consumer

- A cron trigger pulls one K2 subscription, `webhook-dispatcher`, with one
  `worker_id`. One worker keeps the stream order.
- For each record, the dispatcher reads `ce-id`, selects the matching
  subscribers, and writes the delivery state for each (event, subscriber).
- The dispatcher acks the K2 batch after the delivery state is stored. It does
  not wait for the webhook result.
- Webhook retries run from our delivery state, not from K2 redelivery. K2 has
  no per-record retry.
- Signing and the HTTP attempt stay as they are: `attemptDelivery()` and
  `hmacHex()` in `src/deliver.ts`.

### 3. Cursor and replay: the D1 event id

- The cursor for each subscriber is the highest D1 event id that is done for
  that subscriber.
- A missed window replays from the D1 `events` table, by id range.
- A new K2 subscription from `earliest` is a disaster-recovery path only. It
  works only inside the retention window.

### 4. SSE: a hub Durable Object, fed by the dispatcher

- The dispatcher forwards each consumed batch to one SSE hub DO.
- An SSE client connects to the hub. The hub writes each event to the open
  streams. This replaces the 5-second D1 poll in `src/stream.ts`.
- `Last-Event-ID` replay reads the D1 log, as `tail()` in `src/stream.ts`
  does today. Then the client continues on the live hub.

### 5. Subscription registry (issue #2, deliverable 4)

Decision: **D1 keeps the subscription list. A SQLite-backed DO keeps the
delivery state, one DO for each subscriber.**

Reasons:

- The dispatcher reads all active subscribers for each batch. That is a global
  read, so a list in D1 is the correct fit.
- The delivery state is per subscriber, with many small writes and a need for
  strong consistency. This is the access pattern that the issue gives for a DO.
- A DO alarm can schedule the next retry for its subscriber. This replaces the
  cron sweep `retryPending()` in `src/deliver.ts` and its fixed 1-minute
  backoff.
- One DO for each subscriber isolates a slow or failed endpoint from the other
  subscribers.

### 6. Laws

- The AsyncAPI 3.x document does not change. K2 is transport only, and it does
  not appear in `asyncapi.yaml`.
- Delivery stays idempotent. The key is `ce-id`, with the (event, subscriber)
  pair in the delivery state.
- There is no full-corpus sync. Events are incremental, one batch for each
  ingest.

## Cost and benefit

Benefits of K2:

- The producer and the consumers are decoupled. A slow webhook does not block
  ingest.
- The stream keeps records for up to 30 days, independently of D1.
- Push consumers and Kafka clients are on the K2 roadmap. The design can use
  them when they are available.

Costs of K2:

- A second store. D1 stays the system of record, so K2 does not remove D1.
- A new secret: an API token with `K2 Consume`, because consume is HTTP only.
- No local binding. Tests need a fake producer and an injected `fetch` for the
  consume API.
- Beta limits and beta stability.

At the current event volume, the D1 log alone gives ordered, replayable
events. K2 adds value when the volume grows or when push consumers ship.

## Prerequisites and open items

1. Create the stream: `cf k2 streams create --name relaton_events`. Set the
   retention to 30 days.
2. Add the `k2` binding to `wrangler.jsonc`. Add a fake to
   `wrangler.test.jsonc` or inject the producer in tests.
3. Add a minimal `K2Stream` type to `src/env.ts`, because `workers-types`
   has no K2 type.
4. Add the secret `K2_CONSUME_TOKEN`.
5. Create the `webhook-dispatcher` subscription with `start_at: latest`.
6. Add the SSE hub DO and the delivery DO, with a migration for the DO
   classes.
7. Look at this ADR again when K2 ships push consumers or a Worker-binding
   consumer.

[blog]: https://blog.cloudflare.com/cloudflare-k2-streams
[docs]: https://developers.cloudflare.com/k2/
[produce]: https://developers.cloudflare.com/k2/features/produce/
[consume]: https://developers.cloudflare.com/k2/features/consume/
[limits]: https://developers.cloudflare.com/k2/platform/limits/

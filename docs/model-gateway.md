# Model usage at the private gateway

The Worker calls the same OpenAI Responses endpoint with or without statistics. Managed Sessions opt in on a dedicated private CLIProxyAPI listener. Only authenticated, trusted Workers may use this listener. Anyone with the shared client key could otherwise claim an arbitrary platform identity. Keep authorization in the Worker. The plugin uses no PG connection and never grants access.

## Installation on Linux amd64

Use the official [CLIProxyAPI v8.1.25 release](https://github.com/router-for-me/CLIProxyAPI/releases/tag/v8.1.25), standard Linux amd64 archive, SHA-256 `491ffe7c70a6a1d37f640d77db8ae7c12c94f02ac07c8eae9e46d8b957fe24de`. The portable no-plugin build cannot load this library. Build the plugin with a C++17 compiler, GNU Make, Debian 13 `librdkafka-dev=2.8.0-1` and `libjson-c-dev=0.18+ds-1`. The service needs the corresponding runtime libraries.

```sh
make -C gateway
install -Dm755 gateway/pmausage.so /opt/pma/gateway/plugins/linux/amd64/pmausage.so
```

Keep the plugin tree read-only for the proxy account. Load only reviewed native libraries. Preserve the existing provider and account settings. Set this block in CPA's configuration, adjusting the directory to match the installation.

```yaml
plugins:
  enabled: true
  dir: /opt/pma/gateway/plugins
  configs:
    pmausage:
      enabled: true
```

1. Create a separate topic, for example `pma-model-usage-v1`, with replication factor three, minimum ISR two, delete retention and an explicit retention period. Do not target the Session log. Usage consumers have no authority over replay or the platform's Session retention job.
2. Give CPA `PMA_KAFKA_BROKERS` (comma-separated private broker endpoints) and `PMA_USAGE_TOPIC`. This client uses the same trusted private network assumption as the Session producer. The plugin uses an idempotent producer with all-ISR acknowledgements. Leave request logging, built-in usage export and management endpoints disabled. Check that CPA loads the standard plugin before enabling tagging.
3. On Workers using this gateway only, set `PMA_CPA_USAGE=true`. Keep `PMA_PROXY_BASE_URL` pointing at the private endpoint ending in `/v1`. The Worker tags access to that origin's `/responses` path and rejects redirects. Disable tagging before switching to another proxy or the portable binary. No database migration or Projector upgrade is needed.

To test with disposable brokers, set `PMA_TEST_CPA_BINARY` to the absolute path of the official standard binary and `PMA_TEST_KAFKA_BROKERS` to a disposable three-broker cluster. Run `npm test -- test/model-gateway.test.ts test/cli-proxy-usage.test.ts`. The integration test starts its own CPA, uses generated test keys, calls a synthetic loopback provider and removes its topic.

## Wire contract

After a [local lease check](adr/0008-local-model-admission.md), the Worker sets one private `X-Pma-Request` header containing four space-separated UUIDs in the order request, Session, tenant, assigned user, followed by purpose. The request ID is generated per HTTP send, including retries by the client. The pinned Worker image generates UUIDv7. Runtimes without native v7 support use UUIDv4. The pinned Pi Durable 1.10.0 generation path calls `streamSimple`. Compaction calls `completeSimple`. Other methods carry `unknown`. A contract test covers both native paths.

CPA's request interceptor omits the request body on both phases, removes the header before upstream selection and correlates usage and completion callbacks by CPA trace ID. The model provider's cache Session ID can change during compaction. The plugin ignores an absent or malformed header. It never copies arbitrary headers, errors, credentials, prompts or output into Kafka.

Each Kafka key is the platform request UUID. Values are JSON. The common fields are `version` (1), `type`, `observed_at_ms` (gateway observation time), `request_id`, `trace_id`, `session_id`, `tenant_id`, `user_id`, `purpose`, `outcome`, `usage`, and an optional `model`. Provider and response model names are optional. No event contains a price or eligibility decision.

| Type | Identity for deduplication | Contents |
|---|---|---|
| `model.attempt` | `execution_id` | One upstream execution reported by CPA. Outcome is `succeeded` or `failed`. Retries within CPA share one platform request ID and trace ID but have different execution IDs. |
| `model.interrupted` | `request_id` | The HTTP request ended as `canceled`, `failed` or `rejected`. This marker can arrive before or after an attempt. It never contributes tokens. |

An attempt can report `input`, `output`, `cached`, `cache_read`, `cache_write`, `reasoning` and `total` in `usage`. These are CPA's counters. In particular cached and reasoning tokens can already be included in other counters. Never sum every field. All-zero reports and missing counts are indistinguishable here, so they yield `usage: null`. A truncated answer may still have usage. A successful upstream attempt does not prove that Pi adopted its result.

The plugin keeps at most 131,072 trace associations for up to 15 minutes, expiring them on subsequent callbacks. Completion and successful usage release an association together. Its producer queue is limited to 8 MiB and 12,000 messages with a 15-second delivery timeout and a bounded shutdown flush. A crash, missing callback, full buffer or late event can lose statistics. Do not infer zero consumption from a gap or issue customer charges from this feed alone. See [decision 7](adr/0007-model-gateway.md).

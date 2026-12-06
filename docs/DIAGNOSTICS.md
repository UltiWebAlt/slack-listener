# Diagnostic Service Endpoints

Read-only HTTP endpoints available from the bridge host for diagnostic work.

## Lens

- Base URL: `http://127.0.0.1:4318/v1`
- This is the Lens API. It holds routing-decision telemetry, including
  confidence scores and escalation reasons.
- Authentication: `Authorization: Bearer $LITELLM_LENS_OPENCODE_API_KEY`.
  On December 6, 2026, this credential returned HTTP 401 on the fixed trace
  read route during a single GET using the synthetic acceptance trace ID.
  A read-scoped credential and a known existing trace are required to verify
  a successful response and confirm the live schema.
- The OpenTelemetry collector also listens on `127.0.0.1:4318`; the `/v1`
  prefix is the Lens API surface.
- Lens does not serve model listings. `GET /v1/models` on port 4318 is the
  wrong API and answers 401; model listing lives only on the LiteLLM gateway
  (port 4000).
- Write path: `POST /v1/traces` accepts OTLP spans (HTTP 200). The read path
  for routing decisions is not yet confirmed.
- The deterministic reader requires `summary.trace_id` to match the requested
  trace and `summary.span_count` to be a nonnegative integer.

## LiteLLM gateway

- Base URL: `http://127.0.0.1:4000/v1`
- Model listing: `GET /v1/models` with `Authorization: Bearer
  $LITELLM_OPENCODE_KEY` (HTTP 200). This is the only correct endpoint for
  models; `GET /v1/models` on Lens (port 4318) is the wrong API and returns 401.
- `/v1/telemetry` is not exposed (HTTP 404). Routing telemetry is expected in
  Lens, not the gateway.
- On December 6, 2026, the deterministic reader returned five validated visible
  models through the live gateway in approximately 30 ms.

## Switchyard

- No endpoint identified yet.

## Production enablement

Production diagnostic execution remains disabled. The two deterministic
readers use fixed loopback GET routes, a five-second maximum I/O deadline and a
256 KiB response cap. A diagnostic read error closes the collaboration with a
sanitized terminal reason. The direct OpenCode shell API permission bypass
remains unresolved, and OpenCode permissions are outside the reader's security
boundary.

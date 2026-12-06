# Diagnostic Service Endpoints

Read-only HTTP endpoints available from the bridge host for diagnostic work.

## Lens

- Base URL: `http://127.0.0.1:4318/v1`
- This is the Lens API. It holds routing-decision telemetry, including
  confidence scores and escalation reasons.
- Authentication: `Authorization: Bearer $LITELLM_LENS_OPENCODE_API_KEY`.
  The token currently in the bridge environment is rejected
  (`401 {"detail":"Invalid Lens credential"}`), so a token with the required
  scopes is needed.
- The OpenTelemetry collector also listens on `127.0.0.1:4318`; the `/v1`
  prefix is the Lens API surface.
- Lens does not serve model listings. `GET /v1/models` on port 4318 is the
  wrong API and answers 401; model listing lives only on the LiteLLM gateway
  (port 4000).
- Write path: `POST /v1/traces` accepts OTLP spans (HTTP 200). The read path
  for routing decisions is not yet confirmed.

## LiteLLM gateway

- Base URL: `http://127.0.0.1:4000/v1`
- Model listing: `GET /v1/models` with `Authorization: Bearer
  $LITELLM_OPENCODE_KEY` (HTTP 200). This is the only correct endpoint for
  models; `GET /v1/models` on Lens (port 4318) is the wrong API and returns 401.
- `/v1/telemetry` is not exposed (HTTP 404). Routing telemetry is expected in
  Lens, not the gateway.

## Switchyard

- No endpoint identified yet.

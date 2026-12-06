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

## LiteLLM gateway

- Base URL: `http://127.0.0.1:4000/v1`
- Model listing: `GET /v1/models` works with `Authorization: Bearer
  $LITELLM_OPENCODE_KEY` (HTTP 200).
- `/v1/telemetry` is not exposed (HTTP 404). Routing telemetry lives in Lens,
  not the gateway.

## Switchyard

- No endpoint identified yet.

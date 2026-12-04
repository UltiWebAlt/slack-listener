import type { Plugin } from "@opencode/plugin/tui"
import { connect } from "node:net"

export type ControlKind = "run" | "none" | "choose" | "error"

export interface ControlResponse {
  kind: ControlKind
  root_ts: string | null
  choices: string[]
}

export type ControlRequest = (threadTs: string | null) => Promise<ControlResponse>

type Toast = Plugin.Context["ui"]["toast"]
type ToastVariant = "info" | "success" | "error"

export interface RenderedOutcome {
  message: string
  variant: ToastVariant
}

export type ContinueRun = (input?: string) => Promise<0 | 1>

const MAX_RESPONSE_BYTES = 8192
const TIMEOUT_MS = 5000
const THREAD_TS = /^[0-9]{1,20}\.[0-9]{1,20}$/
const USAGE = "Usage: /continue [thread_ts]"

export function controlSocketPath(): string {
  return process.env.SLACK_BRIDGE_CONTROL_SOCKET ?? ".bridge/control.sock"
}

function responseError(message: string): Error {
  return new Error(message)
}

function validateResponse(value: unknown): ControlResponse {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw responseError("Invalid control response.")
  }
  const record = value as Record<string, unknown>
  if (!("root_ts" in record) || !("choices" in record)) {
    throw responseError("Invalid control response.")
  }
  const kind = record.kind
  if (kind !== "run" && kind !== "none" && kind !== "choose" && kind !== "error") {
    throw responseError("Invalid control response.")
  }
  const root = record.root_ts
  if (root !== null && typeof root !== "string") {
    throw responseError("Invalid control response.")
  }
  const choices = record.choices
  if (!Array.isArray(choices) || choices.some((choice) => typeof choice !== "string")) {
    throw responseError("Invalid control response.")
  }
  if (kind === "run" && (typeof root !== "string" || !THREAD_TS.test(root))) {
    throw responseError("Control response did not identify the continued thread.")
  }
  if (kind === "choose" && (choices.length === 0 || choices.some((choice) => !THREAD_TS.test(choice)))) {
    throw responseError("Control response did not identify paused threads.")
  }
  return { kind, root_ts: root, choices: choices as string[] }
}

export function requestControl(threadTs: string | null, socketPath = controlSocketPath()): Promise<ControlResponse> {
  return new Promise((resolve, reject) => {
    const socket = connect(socketPath)
    const chunks: Buffer[] = []
    let size = 0
    let settled = false
    const finish = (error?: Error, response?: ControlResponse) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      socket.destroy()
      if (error !== undefined) reject(error)
      else resolve(response as ControlResponse)
    }
    const timer = setTimeout(() => finish(responseError("Control socket timed out.")), TIMEOUT_MS)
    socket.setTimeout(TIMEOUT_MS, () => finish(responseError("Control socket timed out.")))
    socket.on("error", (error) => finish(responseError(`Control socket unavailable: ${error.message}`)))
    socket.on("connect", () => {
      socket.write(JSON.stringify({ thread_ts: threadTs }))
      socket.end()
    })
    socket.on("data", (chunk: Buffer) => {
      size += chunk.length
      if (size > MAX_RESPONSE_BYTES) {
        finish(responseError("Control response was too large."))
        return
      }
      chunks.push(chunk)
    })
    socket.on("end", () => {
      try {
        const parsed = JSON.parse(Buffer.concat(chunks).toString("utf8"))
        finish(undefined, validateResponse(parsed))
      } catch (error) {
        finish(error instanceof Error ? error : responseError("Invalid control response."))
      }
    })
  })
}

export function renderOutcome(response: ControlResponse): RenderedOutcome {
  if (response.kind === "run") {
    return { message: `Continued thread ${response.root_ts}.`, variant: "success" }
  }
  if (response.kind === "none") {
    return { message: "No paused threads to continue.", variant: "info" }
  }
  if (response.kind === "choose") {
    return {
      message: `Multiple threads are paused. Continue one by thread ID: ${response.choices.join(", ")}`,
      variant: "info",
    }
  }
  return { message: "The bridge rejected the continue request.", variant: "error" }
}

function parseThreadArgument(input?: string): string | null {
  if (input === undefined) return null
  if (typeof input !== "string") throw responseError(USAGE)
  const value = input.trim()
  if (value === "") return null
  if (/\s/.test(value) || !THREAD_TS.test(value)) throw responseError(USAGE)
  return value
}

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : "Unknown control failure."
}

export function createContinueCommand(request: ControlRequest, toast: Toast): ContinueRun {
  return async (input?: string): Promise<0 | 1> => {
    let threadTs: string | null
    try {
      threadTs = parseThreadArgument(input)
    } catch (error) {
      toast.show({ message: messageOf(error), variant: "error" })
      return 1
    }
    try {
      const outcome = renderOutcome(await request(threadTs))
      toast.show(outcome)
      return outcome.variant === "error" ? 1 : 0
    } catch (error) {
      toast.show({ message: `Continue failed: ${messageOf(error)}`, variant: "error" })
      return 1
    }
  }
}

export function createContinuePlugin(request: ControlRequest = (threadTs) => requestControl(threadTs)): Plugin.Definition {
  return {
    id: "slack-bridge.continue",
    setup(context) {
      const run = createContinueCommand(request, context.ui.toast)
      context.keymap.layer(() => ({
        mode: "global",
        priority: 10,
        commands: [
          {
            id: "slack-bridge.continue",
            title: "Continue paused Slack thread",
            group: "Slack bridge",
            palette: true,
            slash: { name: "continue", arguments: true },
            run: async (input?: string) => {
              await run(input)
            },
          },
        ],
        bindings: ["slack-bridge.continue"],
      }))
    },
  }
}

export default createContinuePlugin()

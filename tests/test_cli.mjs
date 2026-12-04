import assert from "node:assert/strict"
import { mkdtemp, rm } from "node:fs/promises"
import { createServer } from "node:net"
import { tmpdir } from "node:os"
import { join } from "node:path"
import test from "node:test"

import { createContinueCommand, createContinuePlugin, requestControl } from "../opencode_cli/index.ts"

function recordingToast() {
  const toasts = []
  return {
    toasts,
    show(entry) {
      toasts.push(entry)
    },
  }
}

function recordingRequest(response) {
  const calls = []
  return {
    calls,
    request(threadTs) {
      calls.push(threadTs)
      if (response instanceof Error) return Promise.reject(response)
      return Promise.resolve(response)
    },
  }
}

test("plain /continue passes null and reports the continued thread", async () => {
  const toast = recordingToast()
  const request = recordingRequest({ kind: "run", root_ts: "1.000001", choices: [] })
  const run = createContinueCommand(request.request, toast)
  const code = await run(undefined)
  assert.deepEqual(request.calls, [null])
  assert.equal(code, 0)
  assert.equal(toast.toasts.length, 1)
  assert.match(toast.toasts[0].message, /1\.000001/)
  assert.equal(toast.toasts[0].variant, "success")
})

test("/continue <thread_ts> sends the explicit thread id", async () => {
  const toast = recordingToast()
  const request = recordingRequest({ kind: "run", root_ts: "2.000001", choices: [] })
  const code = await createContinueCommand(request.request, toast)("  2.000001  ")
  assert.deepEqual(request.calls, ["2.000001"])
  assert.equal(code, 0)
  assert.match(toast.toasts[0].message, /2\.000001/)
})

test("multiple paused threads render exact thread ids", async () => {
  const toast = recordingToast()
  const request = recordingRequest({ kind: "choose", root_ts: null, choices: ["2.000001", "1.000001"] })
  const code = await createContinueCommand(request.request, toast)(undefined)
  assert.equal(code, 0)
  assert.match(toast.toasts[0].message, /2\.000001/)
  assert.match(toast.toasts[0].message, /1\.000001/)
  assert.equal(toast.toasts[0].variant, "info")
})

test("no paused thread is reported without a failure exit", async () => {
  const toast = recordingToast()
  const request = recordingRequest({ kind: "none", root_ts: null, choices: [] })
  const code = await createContinueCommand(request.request, toast)(undefined)
  assert.equal(code, 0)
  assert.match(toast.toasts[0].message, /No paused threads/)
  assert.equal(toast.toasts[0].variant, "info")
})

test("socket failure returns nonzero with the failure text", async () => {
  const toast = recordingToast()
  const request = recordingRequest(new Error("socket unavailable"))
  const code = await createContinueCommand(request.request, toast)(undefined)
  assert.equal(code, 1)
  assert.match(toast.toasts[0].message, /socket unavailable/)
  assert.equal(toast.toasts[0].variant, "error")
})

test("the plugin error path shows a toast and never submits a prompt", async () => {
  const toast = recordingToast()
  let promptCalls = 0
  const request = recordingRequest(new Error("socket unavailable"))
  const layers = []
  const plugin = createContinuePlugin(request.request)
  plugin.setup({
    keymap: {
      layer(factory) {
        layers.push(factory())
      },
    },
    ui: {
      toast,
      prompt() {
        promptCalls += 1
      },
    },
    client: {
      session: {
        prompt() {
          promptCalls += 1
        },
      },
    },
  })
  await layers[0].commands[0].run(undefined)
  assert.equal(promptCalls, 0)
  assert.equal(toast.toasts[0].variant, "error")
  assert.match(toast.toasts[0].message, /socket unavailable/)
})

test("a bridge error response returns nonzero with an error toast", async () => {
  const toast = recordingToast()
  const request = recordingRequest({ kind: "error", root_ts: null, choices: [] })
  const code = await createContinueCommand(request.request, toast)(undefined)
  assert.equal(code, 1)
  assert.equal(toast.toasts[0].variant, "error")
})

test("extra command arguments fail without contacting the socket", async () => {
  const toast = recordingToast()
  const request = recordingRequest({ kind: "none", root_ts: null, choices: [] })
  const code = await createContinueCommand(request.request, toast)("1.000001 extra")
  assert.deepEqual(request.calls, [])
  assert.equal(code, 1)
  assert.equal(toast.toasts[0].variant, "error")
})

test("the plugin registers the documented slash command and never submits a prompt", async () => {
  const toast = recordingToast()
  const request = recordingRequest({ kind: "run", root_ts: "1.000001", choices: [] })
  const layers = []
  let promptCalls = 0
  const context = {
    keymap: {
      layer(factory) {
        layers.push(factory())
      },
    },
    ui: {
      toast,
      prompt() {
        promptCalls += 1
      },
    },
    client: {
      session: {
        prompt() {
          promptCalls += 1
        },
      },
    },
  }
  const plugin = createContinuePlugin(request.request)
  assert.equal(plugin.id, "slack-bridge.continue")
  plugin.setup(context)
  assert.equal(layers.length, 1)
  const command = layers[0].commands[0]
  assert.equal(command.id, "slack-bridge.continue")
  assert.equal(command.slash.name, "continue")
  assert.equal(command.slash.arguments, true)
  await command.run(undefined)
  assert.deepEqual(request.calls, [null])
  assert.equal(toast.toasts.length, 1)
  assert.equal(promptCalls, 0)
})

test("requestControl sends the bounded request and parses the socket response", async () => {
  const directory = await mkdtemp(join(tmpdir(), "slack-bridge-cli-"))
  const socketPath = join(directory, "control.sock")
  const requests = []
  const server = createServer((socket) => {
    let data = ""
    socket.setEncoding("utf8")
    socket.on("data", (chunk) => {
      data += chunk
    })
    socket.on("end", () => {
      requests.push(JSON.parse(data))
      socket.end(JSON.stringify({ kind: "choose", root_ts: null, choices: ["2.000001", "1.000001"] }))
    })
  })
  await new Promise((resolve, reject) => {
    server.once("error", reject)
    server.listen(socketPath, resolve)
  })
  try {
    const response = await requestControl(null, socketPath)
    assert.deepEqual(requests, [{ thread_ts: null }])
    assert.deepEqual(response, { kind: "choose", root_ts: null, choices: ["2.000001", "1.000001"] })
  } finally {
    await new Promise((resolve) => server.close(resolve))
    await rm(directory, { recursive: true, force: true })
  }
})

test("requestControl rejects malformed socket responses", async () => {
  const directory = await mkdtemp(join(tmpdir(), "slack-bridge-cli-"))
  const socketPath = join(directory, "control.sock")
  const server = createServer((socket) => {
    socket.on("data", () => {})
    socket.on("end", () => socket.end("not json"))
  })
  await new Promise((resolve, reject) => {
    server.once("error", reject)
    server.listen(socketPath, resolve)
  })
  try {
    await assert.rejects(() => requestControl(null, socketPath))
  } finally {
    await new Promise((resolve) => server.close(resolve))
    await rm(directory, { recursive: true, force: true })
  }
})

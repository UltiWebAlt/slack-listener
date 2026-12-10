import { connect } from "node:net";
import { Plugin } from "@opencode/plugin";

const MAX_CHARS = 1500;
const SLACK_LIMIT = 39_000;
const PREFIX = "[slack-thread-relay]";

export function forward(path: string, call: object, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const socket = connect({ path, signal });
    let data = "";
    let settled = false;
    const finish = (error?: Error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      if (error) reject(error);
      else resolve();
    };
    const timer = setTimeout(() => finish(new Error("Slack bridge timed out")), 15_000);
    socket.setEncoding("utf8");
    socket.once("connect", () => socket.end(JSON.stringify(call)));
    socket.on("data", (chunk: string) => {
      data += chunk;
      if (data.length > 8192) finish(new Error("Invalid Slack bridge response"));
    });
    socket.once("error", (error) => finish(error));
    socket.once("close", () => {
      try {
        if (JSON.parse(data).ok === true) finish();
        else finish(new Error("Slack bridge rejected the forward"));
      } catch (error) {
        finish(error instanceof Error ? error : new Error("Invalid Slack bridge response"));
      }
    });
  });
}

function truncated(text: string) {
  const chars = [...text];
  if (chars.length <= SLACK_LIMIT) return text;
  const suffix = "\n\n[Truncated for Slack; see the full reply in OpenCode.]";
  return chars.slice(0, SLACK_LIMIT - [...suffix].length).join("") + suffix;
}

export default Plugin.define({
  id: "slack-thread-relay",
  setup(ctx) {
    const socket = ctx.options.socket;
    if (typeof socket !== "string" || !socket.startsWith("/")) {
      console.warn(`${PREFIX} Missing or invalid socket option`);
      return;
    }

    async function lastReply(sessionID: string) {
      const messages = await ctx.session.context({ sessionID });
      const idle = messages.at(-1);
      if (idle?.type !== "idle" || idle.outcome !== "succeeded") return;
      let text = "";
      let messageID: string | undefined;
      for (let i = messages.length - 2; i >= 0; i--) {
        const message = messages[i];
        if (message.type === "synthetic" && typeof message.metadata?.bridge_attempt === "string") return;
        if (message.type === "idle" || message.type === "user" || message.type === "synthetic") break;
        if (message.type !== "assistant" || messageID) continue;
        messageID = message.id;
        text = message.content.filter((part) => part.type === "text").map((part) => part.text).join("\n");
      }
      if (!messageID || [...text].length <= MAX_CHARS) return;
      return { text, messageID };
    }

    const controller = new AbortController();
    const { signal } = controller;
    const { directory } = ctx.location;
    const inflight = new Set<string>();

    async function handle(sessionID: string) {
      const session = await ctx.session.get({ sessionID });
      if (session.parentID) return;
      if (session.location.directory !== directory) return;
      const reply = await lastReply(sessionID);
      if (!reply || signal.aborted) return;
      const key = `forwarded:${sessionID}`;
      if (await ctx.storage.get(key) === reply.messageID) return;
      const text = truncated(reply.text);
      const title = (session.title || "Untitled session").replace(/\s+/g, " ").trim().slice(0, 120) || "Untitled session";
      await forward(socket, { session_id: sessionID, message_id: reply.messageID, text, title }, signal);
      await ctx.storage.set(key, reply.messageID);
      console.info(`${PREFIX} Forwarded a long reply to its Slack thread`);
    }

    async function listen() {
      for await (const event of ctx.event.subscribe({ types: ["session.execution.succeeded"], signal })) {
        if (signal.aborted) break;
        const { sessionID } = event.data;
        if (inflight.has(sessionID)) continue;
        inflight.add(sessionID);
        try {
          await handle(sessionID);
        } catch {
          if (!signal.aborted) console.warn(`${PREFIX} Could not forward the reply for ${sessionID}`);
        } finally {
          inflight.delete(sessionID);
        }
      }
    }

    void listen().catch(() => {
      if (!signal.aborted) console.error(`${PREFIX} Session event subscription stopped`);
    });
    return () => controller.abort();
  },
});

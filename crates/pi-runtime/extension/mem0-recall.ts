import { createHash } from "node:crypto";
import { open } from "node:fs/promises";

const TOOL = "mem0_recall";
const MAX_BYTES = 50 * 1024;

// Rust prepares the current task's bounded search results. Never load the store.
async function readRecords() {
  const path = process.env.PI_RUNTIME_MEM0_RECALL_FILE;
  if (!path) return [];
  let file;
  try {
    file = await open(path, "r");
    const buffer = Buffer.alloc(MAX_BYTES + 1);
    const { bytesRead } = await file.read(buffer, 0, buffer.length, 0);
    if (bytesRead > MAX_BYTES) return [];
    const text = buffer.subarray(0, bytesRead).toString("utf8");
    if (!text.trim()) return [];
    const records = JSON.parse(text);
    return Array.isArray(records) && records.every((record) => record && typeof record.text === "string")
      ? records : [];
  } catch (error) {
    if (error.code === "ENOENT" || error instanceof SyntaxError) return [];
    throw error;
  } finally {
    await file?.close();
  }
}

export default function mem0Recall(pi) {
  const tool = {
    name: TOOL,
    label: "Mem0 recall",
    description: "Read the current task's pre-retrieved historical memory records (at most 50 KiB).",
    parameters: { type: "object", properties: {}, additionalProperties: false },
    async execute() {
      const records = await readRecords();
      return {
        content: [{ type: "text", text: JSON.stringify(records) }],
        details: { source: "mem0", count: records.length },
      };
    },
  };
  pi.registerTool(tool);
  pi.on("session_start", () => {
    pi.setActiveTools([...new Set([...pi.getActiveTools(), TOOL])]);
  });

  // Automatic recall is a runtime-generated tool exchange, not model-authored
  // instructions. Project it into requests only; do not rewrite session history.
  pi.on("context", async ({ messages }, ctx) => {
    const userIndex = messages.findLastIndex((message) => message.role === "user");
    if (userIndex < 0 || !ctx.model) return;
    if (messages.some((message) => message.role === "toolResult" && message.toolName === TOOL && message.details?.automatic)) return;
    const result = await tool.execute();
    if (!result.details.count) return;
    const timestamp = messages[userIndex].timestamp;
    const id = "call_mem0_" + createHash("sha256")
      .update(process.env.PI_RUNTIME_MEM0_RECALL_FILE ?? "")
      .update(String(timestamp))
      .update(result.content[0].text)
      .digest("hex").slice(0, 24);
    const pair = [
      {
        role: "assistant",
        content: [{ type: "toolCall", id, name: TOOL, arguments: {} }],
        api: ctx.model.api,
        provider: ctx.model.provider,
        model: ctx.model.id,
        usage: {
          input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
          cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
        },
        stopReason: "toolUse",
        timestamp,
      },
      {
        role: "toolResult",
        toolCallId: id,
        toolName: TOOL,
        ...result,
        details: { ...result.details, automatic: true },
        isError: false,
        timestamp,
      },
    ];
    return {
      messages: [
        ...messages.slice(0, userIndex + 1),
        ...pair,
        ...messages.slice(userIndex + 1),
      ],
    };
  });
}

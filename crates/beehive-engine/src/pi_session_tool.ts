import { createConnection } from "node:net";

function invoke(params, signal?) {
  return new Promise<string>((resolve, reject) => {
    const socket = createConnection({ path: process.env.BEEHIVE_SESSION_SOCKET, signal });
    let response = "";
    socket.setEncoding("utf8");
    socket.once("connect", () => socket.end(JSON.stringify(params) + "\n"));
    socket.on("data", (chunk) => { response += chunk; });
    socket.once("end", () => resolve(response));
    socket.once("error", reject);
  });
}

export default function (pi) {
  // The worker must record the intent under its lease before Pi executes the
  // tool. A subsequent start/result event records what actually ran.
  pi.on("tool_call", async (event) => {
    try {
      const encodedInput = JSON.stringify(event.input);
      const response = await invoke({
        tool_intent: {
          toolName: event.toolName,
          toolCallId: event.toolCallId,
          args: encodedInput && Buffer.byteLength(encodedInput) <= 8192 ? event.input : undefined,
        },
      });
      if (JSON.parse(response).recorded === true) return;
    } catch { /* Stop the tool if the worker cannot acknowledge the intent. */ }
    return { block: true, reason: "Beehive could not record the tool intent." };
  });

  pi.registerTool({
    name: "beehive_session",
    label: "Beehive session",
    description: __BEEHIVE_TOOL_DESCRIPTION__,
    parameters: __BEEHIVE_TOOL_SCHEMA__,
    executionMode: "sequential",
    async execute(_id, params, signal) {
      const result = await invoke(params, signal);
      return { content: [{ type: "text", text: result }], details: {} };
    },
  });
}

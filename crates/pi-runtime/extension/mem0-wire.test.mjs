// Opt-in, credential-free wire tests against the installed real Pi CLI.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createServer } from "node:http";
import { mkdtemp, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import test from "node:test";

const execute = promisify(execFile);
const pi = process.env.PI_RUNTIME_REAL_PI_BIN;
const extension = fileURLToPath(new URL("./mem0-recall.ts", import.meta.url));
const marker = "MEM0_WIRE_REFERENCE_ONLY";

function sendEvents(response, events) {
  response.writeHead(200, { "Content-Type": "text/event-stream" });
  for (const [name, data] of events) {
    response.write(`${name ? "event: " + name + "\n" : ""}data: ${typeof data === "string" ? data : JSON.stringify(data)}\n\n`);
  }
  response.end();
}
function answer(response, api) {
  if (api === "openai-completions") {
    sendEvents(response, [
      [null, { id: "chatcmpl_fixture", object: "chat.completion.chunk", model: "mock", choices: [{ index: 0, delta: { role: "assistant", content: "WIRE_OK" }, finish_reason: null }] }],
      [null, { id: "chatcmpl_fixture", object: "chat.completion.chunk", model: "mock", choices: [{ index: 0, delta: {}, finish_reason: "stop" }], usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 } }],
      [null, "[DONE]"],
    ]);
  } else if (api === "anthropic-messages") {
    sendEvents(response, [
      ["message_start", { type: "message_start", message: { id: "msg_fixture", type: "message", role: "assistant", content: [], model: "mock", stop_reason: null, stop_sequence: null, usage: { input_tokens: 1, output_tokens: 0 } } }],
      ["content_block_start", { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } }],
      ["content_block_delta", { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "WIRE_OK" } }],
      ["content_block_stop", { type: "content_block_stop", index: 0 }],
      ["message_delta", { type: "message_delta", delta: { stop_reason: "end_turn", stop_sequence: null }, usage: { output_tokens: 1 } }],
      ["message_stop", { type: "message_stop" }],
    ]);
  } else {
    const item = { id: "msg_fixture", type: "message", role: "assistant", status: "completed", content: [{ type: "output_text", text: "WIRE_OK", annotations: [] }] };
    sendEvents(response, [
      ["response.created", { type: "response.created", response: { id: "resp_fixture", status: "in_progress", output: [] } }],
      ["response.output_item.added", { type: "response.output_item.added", output_index: 0, item: { ...item, status: "in_progress", content: [] } }],
      ["response.content_part.added", { type: "response.content_part.added", item_id: item.id, output_index: 0, content_index: 0, part: { type: "output_text", text: "", annotations: [] } }],
      ["response.output_text.delta", { type: "response.output_text.delta", item_id: item.id, output_index: 0, content_index: 0, delta: "WIRE_OK" }],
      ["response.output_text.done", { type: "response.output_text.done", item_id: item.id, output_index: 0, content_index: 0, text: "WIRE_OK" }],
      ["response.output_item.done", { type: "response.output_item.done", output_index: 0, item }],
      ["response.completed", { type: "response.completed", response: { id: "resp_fixture", status: "completed", output: [item], usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2, input_tokens_details: { cached_tokens: 0 } } } }],
    ]);
  }
}

for (const api of ["openai-completions", "openai-responses", "anthropic-messages"]) {
  test(`real Pi serializes recall only as ordinary tool data: ${api}`, { skip: !pi, timeout: 45000 }, async (t) => {
    const directory = await mkdtemp(join(tmpdir(), "mem0-wire-test-"));
    const captured = [];
    const server = createServer(async (request, response) => {
      let body = "";
      for await (const chunk of request) body += chunk;
      captured.push(JSON.parse(body));
      answer(response, api);
    });
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    t.after(async () => {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
      await rm(directory, { recursive: true, force: true });
    });
    const baseUrl = `http://127.0.0.1:${server.address().port}/v1`;
    await writeFile(join(directory, "models.json"), JSON.stringify({ providers: { "memory-wire-test": { api, apiKey: "local-fixture-not-a-real-credential", baseUrl, models: [{ id: "mock", name: "mock", reasoning: false, input: ["text"], cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }, contextWindow: 128000, maxTokens: 128 }] } } }), { mode: 0o600 });
    const recall = join(directory, "recall.json");
    await writeFile(recall, JSON.stringify([{ text: marker, source: "wire-test" }]), { mode: 0o600 });
    const pending = execute(pi, ["--print", "--mode", "json", "--offline", "--no-session", "--no-extensions", "--extension", extension, "--no-mcp", "--no-context-files", "--no-skills", "--no-prompt-templates", "--tools", "mem0_recall", "--provider", "memory-wire-test", "--model", "mock", "--thinking", "off", "WIRE_TEST_CURRENT_REQUEST"], { timeout: 40000, maxBuffer: 1024 * 1024, cwd: directory, env: { ...process.env, PI_CODING_AGENT_DIR: directory, PI_RUNTIME_MEM0_RECALL_FILE: recall, PI_OFFLINE: "1" } });
    pending.child.stdin.end();
    const result = await pending;
    assert(result.stdout.includes("WIRE_OK"), "the real CLI must complete the local mock request");
    assert.equal(captured.length, 1);
    const payload = captured[0];
    assert.equal(JSON.stringify(payload.system ?? payload.instructions ?? "").includes(marker), false);
    assert(payload.tools.some((tool) => (tool.name ?? tool.function?.name) === "mem0_recall"));
    if (api === "openai-completions") {
      assert.equal(payload.messages.filter((m) => ["system", "developer", "user"].includes(m.role) && JSON.stringify(m.content).includes(marker)).length, 0);
      const output = payload.messages.find((m) => m.role === "tool" && JSON.stringify(m.content).includes(marker));
      assert(output);
      assert(payload.messages.some((m) => m.tool_calls?.some((call) => call.id === output.tool_call_id && call.function.name === "mem0_recall")));
    } else if (api === "openai-responses") {
      const output = payload.input.find((item) => item.type === "function_call_output" && JSON.stringify(item.output).includes(marker));
      assert(output);
      assert(payload.input.some((item) => item.type === "function_call" && item.call_id === output.call_id && item.name === "mem0_recall"));
      assert.equal(payload.input.filter((item) => ["system", "developer", "user"].includes(item.role) && JSON.stringify(item.content).includes(marker)).length, 0);
    } else {
      const blocks = payload.messages.flatMap((m) => Array.isArray(m.content) ? m.content : []);
      const output = blocks.find((item) => item.type === "tool_result" && JSON.stringify(item.content).includes(marker));
      assert(output);
      assert(blocks.some((item) => item.type === "tool_use" && item.id === output.tool_use_id && item.name === "mem0_recall"));
    }
  });
}

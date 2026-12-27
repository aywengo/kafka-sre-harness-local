import assert from "node:assert/strict";
import test from "node:test";
import { readLocalProviderResponse } from "../src/llm.mjs";
import { forwardGuardedCalls, guardProviderText, schemaForToolName } from "../src/provider-argument-guard.mjs";

test("raw duplicate keys, nested duplicates, and string numbers are not forwarded", () => {
  let sent = 0;
  const send = () => { sent += 1; };
  const schema = schemaForToolName("lookup_kb");
  const escaped = forwardGuardedCalls(['{"scope":"topic","\\u0073cope":"broker"}'], send);
  assert.equal(escaped.forward, false);
  assert.equal(escaped.forwarded, 0);
  assert.match(escaped.reason, /duplicate key/);
  const nested = forwardGuardedCalls(['{"config":{"retention.ms":"1","retention.ms":"2"}}'], send);
  assert.equal(nested.forward, false);
  assert.equal(nested.forwarded, 0);
  assert.match(nested.reason, /duplicate key/);
  const coerced = forwardGuardedCalls(['{"query":"lag","limit":"5"}'], send, schema);
  assert.equal(coerced.forward, false);
  assert.equal(coerced.forwarded, 0);
  assert.match(coerced.reason, /not an integer/);
  assert.equal(sent, 0);
  const ok = forwardGuardedCalls(['{"query":"lag","limit":5}'], send, schema);
  assert.equal(ok.forward, true);
  assert.equal(ok.forwarded, 1);
  assert.equal(sent, 1);
  const pinned = forwardGuardedCalls(['{"api_version":"1","query":"lag","expected_ontology_version":"0.2.0"}'], send, schema);
  assert.equal(pinned.forward, false);
  assert.equal(pinned.forwarded, 0);
  assert.match(pinned.reason, /expected_ontology_version/);
  assert.equal(sent, 1);
});

test("a local provider body with raw tool arguments forwards nothing", async () => {
  let sent = 0;
  const argumentsText = '{"query":"lag","limit":"5"}';
  const text = JSON.stringify({
    choices: [{ message: { tool_calls: [{ id: "c1", type: "function", function: { name: "lookup_kb", arguments: argumentsText } }] } }],
  });
  const refused = guardProviderText(text, () => { sent += 1; });
  assert.equal(refused.forward, false);
  assert.equal(refused.forwarded, 0);
  assert.equal(sent, 0);
  const nested = JSON.stringify({
    choices: [{ message: { tool_calls: [{ function: { name: "check_config", arguments: '{"config":{"a":1,"a":2}}' } }] } }],
  });
  assert.equal(guardProviderText(nested, () => { sent += 1; }).forward, false);
  const escaped = JSON.stringify({
    choices: [{ message: { tool_calls: [{ function: { name: "check_config", arguments: '{"scope":"topic","\\u0073cope":"broker"}' } }] } }],
  });
  assert.equal(guardProviderText(escaped, () => { sent += 1; }).forward, false);
  assert.equal(sent, 0);

  const response = {
    text: async () => text,
    json: async () => { throw new Error("parsed"); },
  };
  const read = await readLocalProviderResponse(response);
  assert.equal(read.refused, true);
  const jsonOnly = { json: async () => ({ choices: [{ message: { content: "hi" } }] }) };
  const plain = await readLocalProviderResponse(jsonOnly);
  assert.equal(plain.refused, false);
  assert.equal(plain.body.choices[0].message.content, "hi");
});

test("duplicate keys in outer provider response bodies with tool calls or tool_use fail closed without forwarding", async () => {
  let sent = 0;
  const send = () => { sent += 1; };

  // Outer duplicate keys carrying tool_calls, arguments, or tool_use must be
  // rejected by decodeStrictJson before JSON.parse drops the first key.
  const outerDuplicateToolCalls = '{"choices":[{"message":{"tool_calls":[{"id":"c1","type":"function","function":{"name":"lookup_kb","arguments":"{\\"query\\":\\"lag\\"}"}}]}}],"choices":[{"message":{"content":"safe"}}]}';
  const outerDuplicateArguments = '{"function":{"name":"lookup_kb","arguments":"{\\"query\\":\\"lag\\"}"},"function":{"name":"lookup_kb","arguments":"{\\"query\\":\\"ok\\"}"}}';
  const outerDuplicateToolUse = '{"content":[{"type":"tool_use","name":"lookup_kb","input":"{\\"query\\":\\"lag\\"}","input":"{\\"query\\":\\"ok\\"}"}]}';
  for (const [label, body] of [
    ["outer duplicate with tool_calls", outerDuplicateToolCalls],
    ["outer duplicate with arguments", outerDuplicateArguments],
    ["outer duplicate with tool_use", outerDuplicateToolUse],
  ]) {
    const verdict = guardProviderText(body, send);
    assert.equal(verdict.forward, false, label);
    assert.equal(verdict.forwarded, 0, label);
    assert.equal(verdict.reason, "duplicate key", label);
    const read = await readLocalProviderResponse({
      text: async () => body,
      json: async () => { throw new Error("parsed"); },
    });
    assert.equal(read.refused, true, label);
    assert.equal(read.reason, "duplicate key", label);
  }

  // Anthropic tool_use string input carrying a nested duplicate key is also refused.
  const toolUseNestedDup = JSON.stringify({
    content: [{ type: "tool_use", id: "toolu_1", name: "check_config", input: '{"scope":"topic","\\u0073cope":"broker"}' }],
  });
  const refusedToolUse = guardProviderText(toolUseNestedDup, send);
  assert.equal(refusedToolUse.forward, false);
  assert.equal(refusedToolUse.forwarded, 0);
  assert.equal(refusedToolUse.reason, "duplicate key");

  // Multi-call atomicity: when a valid call precedes a duplicate-key call,
  // zero calls are forwarded.
  const mixedBatch = forwardGuardedCalls(
    ['{"query":"lag","limit":5}', '{"query":"lag","query":"disk"}'],
    send,
    schemaForToolName("lookup_kb"),
  );
  assert.equal(mixedBatch.forward, false);
  assert.equal(mixedBatch.forwarded, 0);
  assert.equal(mixedBatch.reason, "duplicate key");

  const mixedProviderBody = JSON.stringify({
    choices: [{
      message: {
        tool_calls: [
          { id: "c1", type: "function", function: { name: "lookup_kb", arguments: '{"query":"lag","limit":5}' } },
          { id: "c2", type: "function", function: { name: "lookup_kb", arguments: '{"query":"lag","query":"disk"}' } },
        ],
      },
    }],
  });
  const mixedProvider = guardProviderText(mixedProviderBody, send);
  assert.equal(mixedProvider.forward, false);
  assert.equal(mixedProvider.forwarded, 0);
  assert.equal(mixedProvider.reason, "duplicate key");
  assert.equal(sent, 0);

  // Plain non-tool provider text with a benign duplicate metadata key stays on
  // the non-tool fallback path without forwarding tool calls.
  const plainDuplicate = '{"id":"m1","id":"m2","choices":[{"message":{"content":"ok"}}]}';
  const allowedPlain = guardProviderText(plainDuplicate, send);
  assert.equal(allowedPlain.forward, true);
  assert.equal(allowedPlain.forwarded, 0);
  assert.equal(allowedPlain.value.choices[0].message.content, "ok");
  assert.equal(sent, 0);
});

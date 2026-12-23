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

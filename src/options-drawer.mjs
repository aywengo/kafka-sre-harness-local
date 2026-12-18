// The dashboard's option comparison: what POST /api/options checks and
// answers, and the drawer the page shows it in. src/dashboard.mjs owns the
// route and puts the drawer on the page.
//
// One request is one question: an environment, one to five candidate options,
// and optionally the JSON of a diagnose run. Every option goes through the
// write gate and the loopback verifier, and is scored, exactly as the options
// command does it (src/ask-options.mjs). Nothing here runs a command, starts a
// process, or writes a file: no action row, no trace line, no audit record, no
// lock and no index. Memory is read when its folder is already there, and is
// never created.
//
// No field of a request says what was observed. The receipts of the diagnose
// run it carries are checked again here, and each option is credited only with
// the reads that are evidence for what that option names. The receipt hashes
// carry no key, so a run written whole by hand with its hashes worked out again
// is not caught: a score is advice to the operator at the page and grants nothing. A request never names a
// file: the diagnose run comes as JSON in the body, and an option that names a
// manifest or config file is refused, because the server reads no file for it.

import { stat } from "node:fs/promises";
import path from "node:path";
import { ASK_OPTIONS_FORBIDDEN_KEYS, askOptionsJson, BLOCKED_MARK, evaluateAskOptions, MAX_ASK_OPTIONS, validateAskOptions } from "./ask-options.mjs";
import { loadJson, resolveCluster } from "./clusters.mjs";
import { verifyDiagnoseEvidence } from "./diagnose.mjs";
import { listEnvironments } from "./environments.mjs";
import { loadOptionEvalConfig, resolveOptionScorerOptions } from "./option-eval-config.mjs";
import { clampClusterTrust } from "./sandbox.mjs";
import { scrubText } from "./scrub.mjs";
import { resolveVerifierUrl } from "./verifier.mjs";

export const OPTIONS_ROUTE = "/api/options";
export const OPTIONS_BODY_KEYS = Object.freeze(["cluster", "question", "symptom", "requiredCollectors", "options", "diagnose", "noLlm"]);

const RESERVED_KEYS = new Set(["__proto__", "constructor", "prototype"]);
const SAFE_DECISION_ID = /^DEC-\d{4}-\d{3,}$/;
const SAFE_INCIDENT_ID = /^inc_[A-Za-z0-9._-]{2,60}$/;

function refusal(status, code, reason) {
  return { ok: false, status, code, reason };
}

function strings(value) {
  return (Array.isArray(value) ? value : []).filter((item) => typeof item === "string" && item !== "");
}

// The body of POST /api/options, checked before anything is looked up:
// { ok: true, value: { cluster, noLlm, diagnose, request } } or { ok: false,
// status: 400, code, reason }. The body is a plain JSON object with the seven
// known fields and no others. Its fields are read from their descriptors, so
// no getter is called. No reason repeats anything the body held.
export function validateOptionsBody(body) {
  if (body === null || typeof body !== "object" || Array.isArray(body) || Object.getPrototypeOf(body) !== Object.prototype) {
    return refusal(400, "malformed-body", "The request body must be a plain JSON object.");
  }
  const fields = {};
  for (const key of Reflect.ownKeys(body)) {
    if (typeof key !== "string" || RESERVED_KEYS.has(key)) return refusal(400, "malformed-body", "The request body has a field name that is not allowed.");
    const d = Object.getOwnPropertyDescriptor(body, key);
    if (!d || d.get !== undefined || d.set !== undefined || !Object.hasOwn(d, "value") || !d.enumerable) {
      return refusal(400, "malformed-body", "Every field of the request body must be a plain value.");
    }
    if (ASK_OPTIONS_FORBIDDEN_KEYS.includes(key)) {
      return refusal(400, "forbidden-field", "The request carries a field only the harness may set. What was observed, the gate word of an option and what is read-only are worked out here.");
    }
    if (!OPTIONS_BODY_KEYS.includes(key)) return refusal(400, "unknown-field", `The request has a field that is not one of: ${OPTIONS_BODY_KEYS.join(", ")}.`);
    fields[key] = d.value;
  }
  if (typeof fields.cluster !== "string" || fields.cluster.trim() === "" || fields.cluster.length > 200) return refusal(400, "malformed-body", '"cluster" must be the name of an environment.');
  if (fields.noLlm !== undefined && typeof fields.noLlm !== "boolean") return refusal(400, "malformed-body", '"noLlm" must be true or false.');
  let diagnose = null;
  if (fields.diagnose !== undefined && fields.diagnose !== null) {
    if (typeof fields.diagnose !== "object" || Array.isArray(fields.diagnose)) {
      return refusal(400, "malformed-body", '"diagnose" must be the JSON object diagnose --json printed. The server reads no file for it.');
    }
    diagnose = fields.diagnose;
  }
  const block = {};
  for (const key of ["question", "symptom", "requiredCollectors", "options"]) {
    if (fields[key] !== undefined) block[key] = fields[key];
  }
  const checked = validateAskOptions(block);
  if (!checked.ok) return refusal(400, checked.code, scrubText(checked.reason));
  return { ok: true, value: { cluster: fields.cluster, noLlm: fields.noLlm === true, diagnose, request: checked.request } };
}

// An option may name a manifest or a config file. The server opens none.
const refuseFile = async () => {
  throw new Error("POST /api/options reads no file an option names");
};

async function isDirectory(dir) {
  if (typeof dir !== "string" || dir === "") return false;
  try {
    return (await stat(dir)).isDirectory();
  } catch {
    return false;
  }
}

// One option of the answer: what askOptionsJson gives, and what the drawer
// shows beside it. shows is "" for a refused option, so its command or
// manifest is never sent to the page.
function drawerOption(base, entry) {
  const score = entry.score ?? {};
  return {
    ...base,
    shows: entry.blocked === true ? "" : scrubText(String(entry.shows ?? "")),
    decision_ids: strings(score.decisionIds).filter((id) => SAFE_DECISION_ID.test(id)),
    incident_ids: strings(score.incidentIds).filter((id) => SAFE_INCIDENT_ID.test(id)),
    info_gain_percent: score.solvesBand === "INFO GAIN" ? score.solvesPercent : null,
    // What this one option was credited with, which can be less than the run observed. A
    // refused option was credited with nothing.
    observed_collectors: entry.blocked === true ? [] : strings(score.observed).map((id) => scrubText(id)),
    missing_collectors: strings(score.missing).map((id) => scrubText(id)),
  };
}

// Checks and scores a body validateOptionsBody accepted. settings:
// { paths, env, fetchImpl, now }. Returns { status, body }: 200 with the
// scored options, or a refusal. It never throws, runs nothing and writes nothing.
export async function scoreOptionsRequest(value, settings = {}) {
  const paths = settings.paths ?? {};
  const runtimeEnv = settings.env ?? process.env;
  const answer = (found) => ({ status: found.status, body: { ok: false, code: found.code, reason: found.reason } });
  try {
    let config;
    try {
      config = await loadJson(paths.configPath);
      if (runtimeEnv?.KAFKA_SRE_SANDBOX === "1") config = clampClusterTrust(config);
    } catch {
      return answer(refusal(400, "no-environments", "The environment config could not be read."));
    }
    let scoped;
    let environments;
    try {
      environments = listEnvironments(config);
      scoped = resolveCluster(config, value.cluster);
    } catch {
      return answer(refusal(400, "unknown-environment", "The environment is not in the config."));
    }

    // Only the receipts say what was observed, and only for this environment and namespace.
    let evidence = null;
    if (value.diagnose) {
      try {
        evidence = verifyDiagnoseEvidence(value.diagnose, { cluster: scoped.name, namespace: scoped.namespace, environment: scoped });
      } catch {
        return answer(refusal(400, "diagnose-refused", "The diagnose run was refused: it is not a live diagnose --json run of this environment and namespace whose receipts hold."));
      }
    }

    const evalFile = paths.optionEvalPath ?? (paths.configPath ? path.join(path.dirname(paths.configPath), "option-eval.json") : "");
    let evalConfig;
    try {
      evalConfig = await loadOptionEvalConfig(evalFile);
    } catch (error) {
      return answer(refusal(400, "option-eval-config", scrubText(String(error?.message ?? "The option-eval config could not be read."))));
    }
    if (evalConfig.enabled === false) {
      return answer(refusal(400, "scoring-off", 'Option scoring is turned off ("enabled": false in config/option-eval.json).'));
    }
    const scorerOptions = value.noLlm === true || evalConfig.backend === "deterministic"
      ? { enabled: true, backend: "deterministic", timeoutMs: evalConfig.timeoutMs }
      : { ...resolveOptionScorerOptions(evalConfig, runtimeEnv), ...(settings.fetchImpl ? { fetchImpl: settings.fetchImpl } : {}) };
    const verifierOptions = {
      baseUrl: resolveVerifierUrl({ baseUrl: runtimeEnv?.KAFKA_SRE_VERIFIER_URL })?.href ?? "http://invalid.invalid",
      ...(settings.fetchImpl ? { fetchImpl: settings.fetchImpl } : {}),
      statImpl: refuseFile,
      readFileImpl: refuseFile,
    };
    const result = await evaluateAskOptions(value.request, {
      environments,
      environmentName: scoped.name,
      now: settings.now instanceof Date ? settings.now : new Date(),
      verifierOptions,
      scorerOptions,
      observedCollectors: evidence ? evidence.observedCollectors : [],
      ...(evidence ? { observedScopes: evidence.collectorScopes, observedNamespace: evidence.namespace } : {}),
      // Memory is read when its folder is there. It is never made here.
      ...(await isDirectory(paths.memoryPath) ? { memoryDir: paths.memoryPath } : {}),
    });
    if (!result.ok) {
      // The verifier named no plan for the symptom, or was not reached: nothing is wrong with the request.
      return answer(refusal(result.code === "plan-unavailable" ? 503 : 400, String(result.code ?? "not-scored"), scrubText(String(result.reason ?? "The options could not be checked."))));
    }
    const json = askOptionsJson(result, { cluster: scoped.name });
    return {
      status: 200,
      body: { ok: true, ...json, options: json.options.map((base, position) => drawerOption(base, result.options[position])) },
    };
  } catch {
    return answer(refusal(400, "not-scored", "The options could not be checked."));
  }
}

// ---- the drawer -------------------------------------------------------------------------------------------

function escapeHtml(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

export const OPTIONS_DRAWER_STYLE = `
    .options-dialog { border: 1px solid var(--border); border-radius: 14px; padding: 1.1rem 1.25rem; width: min(1180px, calc(100vw - 2rem)); max-height: 92vh; overflow: auto; background: var(--surface); color: var(--text); box-shadow: var(--shadow); }
    .options-dialog::backdrop { background: rgba(10, 14, 22, .45); }
    .options-dialog h3 { margin: 0 0 .25rem; font-size: 1rem; text-transform: none; letter-spacing: 0; color: var(--text); }
    .options-form { display: grid; grid-template-columns: repeat(auto-fit, minmax(240px, 1fr)); gap: .6rem .9rem; margin-top: .6rem; }
    .options-form label, .opt-row label { display: flex; flex-direction: column; gap: .2rem; font-size: .8rem; color: var(--muted); }
    .options-form input, .options-form textarea, .opt-row input, .opt-row select, .opt-row textarea { font: inherit; font-size: .88rem; }
    .options-form .span { grid-column: 1 / -1; }
    .opt-row { display: grid; grid-template-columns: minmax(160px, 1.2fr) minmax(120px, .6fr) minmax(220px, 2fr) minmax(160px, 1fr) auto; gap: .5rem; align-items: start; margin-top: .5rem; }
    .opt-row textarea { min-height: 3.2rem; resize: vertical; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: .8rem; }
    .opt-cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: .7rem; margin-top: .8rem; align-items: stretch; }
    .opt-card { border: 1px solid var(--border); border-radius: 10px; padding: .7rem .8rem; display: flex; flex-direction: column; gap: .35rem; font-size: .85rem; min-width: 0; }
    .opt-card.blocked { opacity: .82; border-style: dashed; }
    .opt-card h4 { margin: 0; font-size: .92rem; overflow-wrap: anywhere; }
    .opt-meter { height: .5rem; border-radius: 999px; background: var(--border); overflow: hidden; }
    .opt-fill { height: 100%; border-radius: 999px; background: var(--muted); }
    .opt-fill.risk { background: #c2410c; }
    .opt-fill.solves { background: #15803d; }
    .opt-fill.info { background: #1d4ed8; }
    .opt-driver, .opt-line { color: var(--muted); font-size: .78rem; overflow-wrap: anywhere; }
    .opt-chips { display: flex; flex-wrap: wrap; gap: .3rem; }
    .opt-chip { border: 1px solid var(--border); border-radius: 999px; padding: .05rem .5rem; font-size: .74rem; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    .opt-shows { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: .74rem; overflow-wrap: anywhere; }
`;

// The button that opens the drawer, for the page header.
export const OPTIONS_OPEN_BUTTON = '<button type="button" id="options-open" class="meta options-open" title="Check and score up to five candidate options side by side. Each goes through the write gate and the verifier. Nothing is started from here.">Compare options</button>';

// The drawer: a form for one question and up to five options, and the place
// the scored options are drawn. It holds no button that starts anything on a
// cluster: the only actions are to add or remove a row, to ask for the scores,
// and to close. environments are the names the page knows, as suggestions.
export function renderOptionsDrawer(environments = []) {
  const names = [...new Set(strings(environments))];
  return `<dialog id="options-dialog" class="options-dialog" aria-labelledby="options-title">
    <h3 id="options-title">Compare options</h3>
    <p class="meta">Up to ${MAX_ASK_OPTIONS} candidate options are checked by the write gate and the loopback verifier, then scored by the harness. This is a comparison only: no option is started from this page, and nothing is written.</p>
    <form id="options-form" class="options-form">
      <label>Environment
        <input id="options-cluster" list="options-environments" required maxlength="200" autocomplete="off" value="${escapeHtml(names[0] ?? "")}">
        <datalist id="options-environments">${names.map((name) => `<option value="${escapeHtml(name)}"></option>`).join("")}</datalist>
      </label>
      <label>Symptom (optional)
        <input id="options-symptom" maxlength="120" autocomplete="off" placeholder="ksre:symptom/...">
      </label>
      <label>Required collectors (optional, one per line or comma separated)
        <input id="options-required" maxlength="1800" autocomplete="off" placeholder="ksre:collector/...">
      </label>
      <label class="span">Question
        <input id="options-question" maxlength="400" autocomplete="off" placeholder="What is being decided?">
      </label>
      <label class="span">Diagnose receipt (optional): paste the output of diagnose --json, or choose the file. It is read in this browser and its receipts are checked again by the harness.
        <textarea id="options-diagnose" rows="3" spellcheck="false" placeholder='{ "ok": true, "dryRun": false, "receipts": [ ... ] }'></textarea>
        <input type="file" id="options-diagnose-file" accept=".json,application/json">
      </label>
      <label class="span"><span><input type="checkbox" id="options-nollm"> Deterministic only (no model)</span></label>
    </form>
    <div id="options-list" aria-label="Candidate options"></div>
    <p class="meta" id="options-status" role="status"></p>
    <div class="note-actions">
      <button type="button" id="options-add">Add option</button>
      <span class="spacer"></span>
      <button type="button" id="options-close">Close</button>
      <button type="button" id="options-score" class="primary">Score options</button>
    </div>
    <div id="options-results" class="opt-cards" aria-live="polite"></div>
  </dialog>`;
}

// The drawer's script. Everything the server answered is put on the page with
// createElement and textContent, never as markup. It holds no template literal,
// so it can sit inside the page's own.
export const OPTIONS_DRAWER_SCRIPT = `
    (function () {
      var dialog = document.getElementById("options-dialog");
      var opener = document.getElementById("options-open");
      if (!dialog || !opener) return;
      var MAX = ${MAX_ASK_OPTIONS};
      var BLOCKED = ${JSON.stringify(BLOCKED_MARK)};
      var rows = document.getElementById("options-list");
      var statusLine = document.getElementById("options-status");
      var results = document.getElementById("options-results");
      var diagnoseText = document.getElementById("options-diagnose");
      function make(tag, className, text) {
        var node = document.createElement(tag);
        if (className) node.className = className;
        if (text !== undefined && text !== null) node.textContent = String(text);
        return node;
      }
      function field(caption, control) {
        var label = make("label", "", caption);
        label.appendChild(control);
        return label;
      }
      function addRow() {
        if (rows.children.length >= MAX) { statusLine.textContent = "At most " + MAX + " options are compared."; return; }
        var row = make("div", "opt-row");
        var label = make("input"); label.maxLength = 200; label.dataset.part = "label";
        var kind = make("select"); kind.dataset.part = "kind";
        [["command", "Command"], ["manifest_yaml", "Manifest (YAML)"], ["tool", "Tool call (JSON)"]].forEach(function (pair) {
          var choice = make("option", "", pair[1]); choice.value = pair[0]; kind.appendChild(choice);
        });
        var payload = make("textarea"); payload.dataset.part = "payload"; payload.spellcheck = false;
        var observes = make("input"); observes.dataset.part = "observes"; observes.maxLength = 1800; observes.placeholder = "ksre:collector/...";
        var remove = make("button", "", "Remove"); remove.type = "button";
        remove.addEventListener("click", function () { row.remove(); });
        row.appendChild(field("Label", label));
        row.appendChild(field("Kind", kind));
        row.appendChild(field("Command, manifest or tool call", payload));
        row.appendChild(field("Observes (a read only)", observes));
        row.appendChild(remove);
        rows.appendChild(row);
      }
      function idList(text) {
        return String(text || "").split(/[\\s,]+/).filter(function (item) { return item !== ""; });
      }
      function part(row, name) { return row.querySelector('[data-part="' + name + '"]'); }
      function collect() {
        var body = { cluster: document.getElementById("options-cluster").value.trim(), options: [] };
        var question = document.getElementById("options-question").value.trim();
        if (question) body.question = question;
        var symptom = document.getElementById("options-symptom").value.trim();
        if (symptom) body.symptom = symptom;
        var required = idList(document.getElementById("options-required").value);
        if (required.length) body.requiredCollectors = required;
        if (document.getElementById("options-nollm").checked) body.noLlm = true;
        var receipt = diagnoseText.value.trim();
        if (receipt) {
          try { body.diagnose = JSON.parse(receipt); } catch (error) { throw new Error("The diagnose receipt is not JSON."); }
        }
        Array.prototype.forEach.call(rows.children, function (row, index) {
          var option = { label: part(row, "label").value.trim() || "Option " + (index + 1) };
          var kind = part(row, "kind").value;
          var payload = part(row, "payload").value;
          if (kind === "tool") {
            try { option.tool = JSON.parse(payload); } catch (error) { throw new Error("Option " + (index + 1) + ": the tool call is not JSON of the shape { name, arguments }."); }
          } else if (kind === "manifest_yaml") option.manifest_yaml = payload;
          else option.command = payload.trim();
          var observes = idList(part(row, "observes").value);
          if (observes.length) option.observes = observes;
          body.options.push(option);
        });
        if (!body.options.length) throw new Error("Add at least one option.");
        return body;
      }
      function meter(caption, percent, band, driver, tone) {
        var box = make("div");
        box.appendChild(make("strong", "", caption + " " + percent + "% (" + band + ")"));
        var track = make("div", "opt-meter");
        track.setAttribute("role", "img");
        track.setAttribute("aria-label", caption + " " + percent + " percent, " + band);
        var fill = make("div", "opt-fill " + tone);
        fill.style.width = Math.max(0, Math.min(100, Number(percent) || 0)) + "%";
        track.appendChild(fill);
        box.appendChild(track);
        box.appendChild(make("div", "opt-driver", driver));
        return box;
      }
      function names(list) { return list && list.length ? list.join(", ") : "none"; }
      function card(option, result) {
        var node = make("article", "opt-card" + (option.blocked ? " blocked" : ""));
        node.appendChild(make("h4", "", option.rank + ". " + option.label));
        node.appendChild(make("span", "badge " + (option.blocked ? "badge-bad" : "badge-ok"), option.blocked ? BLOCKED : "Selectable"));
        if (option.summary) node.appendChild(make("div", "opt-line", option.summary));
        node.appendChild(meter("Risk", option.risk_percent, option.risk_band, option.risk_driver, "risk"));
        if (option.info_gain_percent !== null && option.info_gain_percent !== undefined) {
          node.appendChild(meter("INFO GAIN", option.info_gain_percent, option.solves_band, option.solves_driver, "info"));
        } else {
          node.appendChild(meter("Solves", option.solves_percent, option.solves_band, option.solves_driver, "solves"));
        }
        var chips = make("div", "opt-chips");
        (option.decision_ids || []).concat(option.incident_ids || []).forEach(function (id) { chips.appendChild(make("span", "opt-chip", id)); });
        if (chips.children.length) node.appendChild(chips);
        node.appendChild(make("div", "opt-line", "Gate: " + option.gate + (option.gate_reason ? ". " + option.gate_reason : "")));
        node.appendChild(make("div", "opt-line", option.verifier_checked ? "Verifier: answered for this option." : "Verifier: did not answer for this option (the write gate's rules alone)."));
        node.appendChild(make("div", "opt-line", "Required: " + names(result.required_collectors)));
        node.appendChild(make("div", "opt-line", "Observed for this option: " + names(option.observed_collectors)));
        if (!option.blocked && option.shows) node.appendChild(make("div", "opt-shows", option.shows));
        return node;
      }
      function draw(result) {
        results.replaceChildren();
        (result.options || []).slice(0, MAX).forEach(function (option) { results.appendChild(card(option, result)); });
      }
      opener.addEventListener("click", function () {
        if (!rows.children.length) addRow();
        if (typeof dialog.showModal === "function") dialog.showModal(); else dialog.setAttribute("open", "");
      });
      document.getElementById("options-add").addEventListener("click", addRow);
      document.getElementById("options-close").addEventListener("click", function () { dialog.close(); });
      document.getElementById("options-form").addEventListener("submit", function (event) { event.preventDefault(); });
      document.getElementById("options-diagnose-file").addEventListener("change", function (event) {
        var file = event.target.files && event.target.files[0];
        if (!file) return;
        if (file.size > 60000) { statusLine.textContent = "The receipt file is too large to send (60 kB at most)."; return; }
        var reader = new FileReader();
        reader.onload = function () { diagnoseText.value = String(reader.result || ""); };
        reader.readAsText(file);
      });
      document.getElementById("options-score").addEventListener("click", async function () {
        var body;
        try { body = collect(); } catch (error) { statusLine.textContent = error.message; return; }
        statusLine.textContent = "Checking and scoring. Nothing is started.";
        beginAction();
        try {
          var answer = await postJson("/api/options", body);
          if (!answer.response.ok || !answer.result.ok) {
            results.replaceChildren();
            statusLine.textContent = "Not scored. " + (answer.result.reason || "The request failed.");
            return;
          }
          statusLine.textContent = "Scored for " + answer.result.cluster + " with the " + answer.result.backend + " backend" + (answer.result.backend_used ? "." : " (no model was asked).");
          draw(answer.result);
        } catch (error) {
          statusLine.textContent = "Not scored. The request failed.";
        } finally {
          endAction();
        }
      });
    })();
`;

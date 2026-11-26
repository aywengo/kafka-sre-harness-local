import { readFile } from "node:fs/promises";

// Parts of the dashboard that are still being tried out. Each is off until
// config/dashboard.json turns it on, so a harness that has not asked for one never
// shows it and never calls the model for it:
//
//   { "features": { "knowledge": true } }
//
// A file that is missing means everything is off. One that is there but wrong
// turns everything off and says why, rather than failing the page.

export const FEATURES = {
  knowledge: "The Knowledge pane: recorded decisions and notes, flags and skill proposals, briefs, and the buttons that ask the model about them (curate, suggest a note, write a brief, tidy notes), and the note button on each finding.",
};

export const FEATURE_NAMES = Object.keys(FEATURES);

const off = () => Object.fromEntries(FEATURE_NAMES.map((name) => [name, false]));

export function normalizeFeatures(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error("dashboard config must be an object, such as { \"features\": { \"knowledge\": true } }.");
  const features = off();
  if (value.features === undefined) return features;
  if (!value.features || typeof value.features !== "object" || Array.isArray(value.features)) throw new Error('dashboard config "features" must be an object of true or false.');
  for (const [name, setting] of Object.entries(value.features)) {
    if (!FEATURE_NAMES.includes(name)) throw new Error(`dashboard config has no feature "${name}". Known: ${FEATURE_NAMES.join(", ")}.`);
    if (typeof setting !== "boolean") throw new Error(`dashboard config feature "${name}" must be true or false.`);
    features[name] = setting;
  }
  return features;
}

// { features, error }: never throws. A wrong file is all off, with its reason.
export async function loadFeatures(file) {
  if (!file) return { features: off(), error: "" };
  let raw;
  try {
    raw = await readFile(file, "utf8");
  } catch (error) {
    if (error?.code === "ENOENT") return { features: off(), error: "" };
    return { features: off(), error: `${file} could not be read.` };
  }
  try {
    return { features: normalizeFeatures(JSON.parse(raw)), error: "" };
  } catch (error) {
    return { features: off(), error: error instanceof SyntaxError ? `${file} is not valid JSON.` : error.message };
  }
}

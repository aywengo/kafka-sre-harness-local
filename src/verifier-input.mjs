// Strict MCP argument ingress. JSON.parse drops duplicate keys before a reviver
// runs, so this decoder is the only duplicate check. It inserts no defaults
// and coerces no types. The schema walker covers the keywords in the eight
// checked-in verifier input schemas.

const MAX_DEPTH = 64;
const ALIAS_PAIRS = [
  ["command", "argv"],
  ["scope", "kind"],
  ["manifest", "manifest_yaml"],
];

const ANNOTATIONS = new Set(["$schema", "$id", "$defs", "title", "description", "default", "$comment", "examples"]);

export function decodeStrictJson(text) {
  if (typeof text !== "string") return { ok: false, error: "malformed JSON" };
  const parser = new Parser(text);
  try {
    const value = parser.parseValue(0);
    parser.skip();
    if (!parser.done()) return { ok: false, error: "trailing data" };
    return { ok: true, value };
  } catch (error) {
    const message = error instanceof SyntaxError ? error.message : "malformed JSON";
    return { ok: false, error: message || "malformed JSON" };
  }
}

class Parser {
  constructor(text) {
    this.text = text;
    this.i = 0;
  }

  done() {
    return this.i >= this.text.length;
  }

  skip() {
    const text = this.text;
    while (this.i < text.length) {
      const ch = text[this.i];
      if (ch !== " " && ch !== "\n" && ch !== "\r" && ch !== "\t") break;
      this.i += 1;
    }
  }

  parseValue(depth) {
    if (depth > MAX_DEPTH) throw new SyntaxError("malformed JSON");
    this.skip();
    if (this.done()) throw new SyntaxError("malformed JSON");
    const ch = this.text[this.i];
    if (ch === "{") return this.parseObject(depth);
    if (ch === "[") return this.parseArray(depth);
    if (ch === "\"") return this.parseString();
    if (ch === "t") return this.literal("true", true);
    if (ch === "f") return this.literal("false", false);
    if (ch === "n") return this.literal("null", null);
    if (ch === "-" || (ch >= "0" && ch <= "9")) return this.parseNumber();
    throw new SyntaxError("malformed JSON");
  }

  literal(word, value) {
    if (this.text.slice(this.i, this.i + word.length) !== word) throw new SyntaxError("malformed JSON");
    this.i += word.length;
    return value;
  }

  parseObject(depth) {
    this.i += 1;
    // A null prototype so a "__proto__" key cannot be dropped or applied as
    // the object's prototype before schema validation rejects it.
    const object = Object.create(null);
    const seen = new Set();
    this.skip();
    if (this.text[this.i] === "}") {
      this.i += 1;
      return object;
    }
    while (this.i < this.text.length) {
      this.skip();
      if (this.text[this.i] !== "\"") throw new SyntaxError("malformed JSON");
      const key = this.parseString();
      if (key === "__proto__") throw new SyntaxError("forbidden key");
      if (seen.has(key)) throw new SyntaxError("duplicate key");
      seen.add(key);
      this.skip();
      if (this.text[this.i] !== ":") throw new SyntaxError("malformed JSON");
      this.i += 1;
      object[key] = this.parseValue(depth + 1);
      this.skip();
      const mark = this.text[this.i];
      if (mark === ",") {
        this.i += 1;
        continue;
      }
      if (mark === "}") {
        this.i += 1;
        return object;
      }
      throw new SyntaxError("malformed JSON");
    }
    throw new SyntaxError("malformed JSON");
  }

  parseArray(depth) {
    this.i += 1;
    const list = [];
    this.skip();
    if (this.text[this.i] === "]") {
      this.i += 1;
      return list;
    }
    while (this.i < this.text.length) {
      list.push(this.parseValue(depth + 1));
      this.skip();
      const mark = this.text[this.i];
      if (mark === ",") {
        this.i += 1;
        continue;
      }
      if (mark === "]") {
        this.i += 1;
        return list;
      }
      throw new SyntaxError("malformed JSON");
    }
    throw new SyntaxError("malformed JSON");
  }

  parseString() {
    this.i += 1;
    let out = "";
    const text = this.text;
    while (this.i < text.length) {
      const ch = text[this.i];
      if (ch === "\"") {
        this.i += 1;
        return out;
      }
      if (ch === "\\") {
        this.i += 1;
        const esc = text[this.i];
        this.i += 1;
        if (esc === "\"" || esc === "\\" || esc === "/") out += esc;
        else if (esc === "b") out += "\b";
        else if (esc === "f") out += "\f";
        else if (esc === "n") out += "\n";
        else if (esc === "r") out += "\r";
        else if (esc === "t") out += "\t";
        else if (esc === "u") out += this.unicode();
        else throw new SyntaxError("malformed JSON");
        continue;
      }
      if (ch < " ") throw new SyntaxError("malformed JSON");
      out += ch;
      this.i += 1;
    }
    throw new SyntaxError("malformed JSON");
  }

  unicode() {
    const unit = this.hex4();
    if (unit >= 0xd800 && unit <= 0xdbff) {
      if (this.text[this.i] !== "\\" || this.text[this.i + 1] !== "u") throw new SyntaxError("malformed JSON");
      this.i += 2;
      const pair = this.hex4();
      if (pair < 0xdc00 || pair > 0xdfff) throw new SyntaxError("malformed JSON");
      return String.fromCharCode(unit, pair);
    }
    if (unit >= 0xdc00 && unit <= 0xdfff) throw new SyntaxError("malformed JSON");
    return String.fromCharCode(unit);
  }

  hex4() {
    const hex = this.text.slice(this.i, this.i + 4);
    if (!/^[0-9a-fA-F]{4}$/.test(hex)) throw new SyntaxError("malformed JSON");
    this.i += 4;
    return Number.parseInt(hex, 16);
  }

  parseNumber() {
    const start = this.i;
    const text = this.text;
    if (text[this.i] === "-") this.i += 1;
    if (text[this.i] === "0") {
      this.i += 1;
    } else if (text[this.i] >= "1" && text[this.i] <= "9") {
      while (text[this.i] >= "0" && text[this.i] <= "9") this.i += 1;
    } else {
      throw new SyntaxError("malformed JSON");
    }
    if (text[this.i] === ".") {
      this.i += 1;
      if (!(text[this.i] >= "0" && text[this.i] <= "9")) throw new SyntaxError("malformed JSON");
      while (text[this.i] >= "0" && text[this.i] <= "9") this.i += 1;
    }
    if (text[this.i] === "e" || text[this.i] === "E") {
      this.i += 1;
      if (text[this.i] === "+" || text[this.i] === "-") this.i += 1;
      if (!(text[this.i] >= "0" && text[this.i] <= "9")) throw new SyntaxError("malformed JSON");
      while (text[this.i] >= "0" && text[this.i] <= "9") this.i += 1;
    }
    const value = Number(text.slice(start, this.i));
    if (!Number.isFinite(value)) throw new SyntaxError("non-finite number");
    return value;
  }
}

// Conflicting pins and legacy aliases. Equal or absent pins are not a conflict.
// An object `manifest` is the published field. A string `manifest` is the old alias.
export function canonicalArgumentError(args, pin) {
  if (!args || typeof args !== "object" || Array.isArray(args)) return "arguments are not an object";
  if (Object.hasOwn(args, "api_version") && args.api_version !== "1") return "conflicting api_version";
  if (Object.hasOwn(args, "expected_ontology_version") && args.expected_ontology_version !== pin?.version) {
    return "conflicting expected_ontology_version";
  }
  if (Object.hasOwn(args, "expected_bundle_digest") && args.expected_bundle_digest !== pin?.bundleDigest) {
    return "conflicting expected_bundle_digest";
  }
  for (const [left, right] of ALIAS_PAIRS) {
    if (Object.hasOwn(args, left) && Object.hasOwn(args, right)) return "ambiguous alias";
  }
  if (Object.hasOwn(args, "argv")) return "ambiguous alias";
  if (Object.hasOwn(args, "kind") && !Object.hasOwn(args, "scope")) return "ambiguous alias";
  if (typeof args.manifest === "string") return "ambiguous alias";
  return "";
}

export function validateSchema(instance, schema) {
  try {
    const error = check(instance, schema, schema, []);
    return error ? { ok: false, error } : { ok: true };
  } catch (error) {
    return { ok: false, error: error instanceof Error ? error.message : "malformed schema" };
  }
}

function check(instance, schema, base, stack) {
  if (schema === true) return "";
  if (schema === false) return "schema";
  if (!schema || typeof schema !== "object" || Array.isArray(schema)) return "malformed schema";
  const resource = schema.$id ? schema : base;
  if (typeof schema.$ref === "string") {
    const marker = `${schema.$ref}\n${resource.$id ?? ""}`;
    if (stack.includes(marker)) return "malformed schema";
    const target = resolveRef(schema.$ref, resource);
    if (!target || typeof target !== "object") return "malformed schema";
    const refError = check(instance, target, target.$id ? target : resource, stack.concat(marker));
    if (refError) return refError;
  }
  for (const key of Object.keys(schema)) {
    if (!ANNOTATIONS.has(key) && !APPLICATORS.has(key)) return "malformed schema";
  }
  if (Object.hasOwn(schema, "type") && !typeOk(instance, schema.type)) {
    return schema.type === "integer" ? "not an integer" : "type";
  }
  if (Object.hasOwn(schema, "const") && !sameJson(instance, schema.const)) return "const";
  if (Object.hasOwn(schema, "enum") && !schema.enum.some((item) => sameJson(instance, item))) return "enum";
  if (typeof instance === "number") {
    if (typeof schema.minimum === "number" && instance < schema.minimum) return "minimum";
    if (typeof schema.maximum === "number" && instance > schema.maximum) return "maximum";
  }
  if (typeof instance === "string") {
    const length = [...instance].length;
    if (typeof schema.minLength === "number" && length < schema.minLength) return "minLength";
    if (typeof schema.maxLength === "number" && length > schema.maxLength) return "maxLength";
    if (typeof schema.pattern === "string" && !new RegExp(schema.pattern).test(instance)) return "pattern";
  }
  if (Array.isArray(instance)) {
    if (typeof schema.minItems === "number" && instance.length < schema.minItems) return "minItems";
    if (typeof schema.maxItems === "number" && instance.length > schema.maxItems) return "maxItems";
    if (schema.items) {
      for (const item of instance) {
        const itemError = check(item, schema.items, resource, stack);
        if (itemError) return itemError;
      }
    }
  }
  if (plainObject(instance)) {
    const keys = Object.keys(instance);
    if (typeof schema.maxProperties === "number" && keys.length > schema.maxProperties) return "maxProperties";
    if (typeof schema.minProperties === "number" && keys.length < schema.minProperties) return "minProperties";
    if (schema.propertyNames) {
      for (const key of keys) {
        const nameError = check(key, schema.propertyNames, resource, stack);
        if (nameError) return nameError;
      }
    }
    if (schema.properties || Object.hasOwn(schema, "additionalProperties")) {
      const known = schema.properties ?? {};
      for (const key of keys) {
        if (Object.hasOwn(known, key)) {
          const propError = check(instance[key], known[key], resource, stack);
          if (propError) return propError;
        } else if (schema.additionalProperties === false) {
          return "unknown field";
        } else if (schema.additionalProperties && schema.additionalProperties !== true) {
          const extraError = check(instance[key], schema.additionalProperties, resource, stack);
          if (extraError) return extraError;
        }
      }
    }
    if (Array.isArray(schema.required)) {
      for (const key of schema.required) {
        if (!Object.hasOwn(instance, key)) return "missing required";
      }
    }
    if (schema.dependentRequired && typeof schema.dependentRequired === "object") {
      for (const [key, needs] of Object.entries(schema.dependentRequired)) {
        if (!Object.hasOwn(instance, key)) continue;
        for (const need of needs) {
          if (!Object.hasOwn(instance, need)) return "missing required";
        }
      }
    }
  } else if (Array.isArray(schema.required) && schema.required.length > 0) {
    return "missing required";
  }
  if (schema.not) {
    if (!check(instance, schema.not, resource, stack)) return "not";
  }
  if (Array.isArray(schema.allOf)) {
    for (const sub of schema.allOf) {
      const allError = check(instance, sub, sub?.$id ? sub : resource, stack);
      if (allError) return allError;
    }
  }
  if (Array.isArray(schema.anyOf)) {
    if (!schema.anyOf.some((sub) => !check(instance, sub, sub?.$id ? sub : resource, stack))) return "anyOf";
  }
  if (Array.isArray(schema.oneOf)) {
    let matches = 0;
    for (const sub of schema.oneOf) {
      if (!check(instance, sub, sub?.$id ? sub : resource, stack)) matches += 1;
    }
    if (matches !== 1) return "oneOf";
  }
  return "";
}

const APPLICATORS = new Set([
  "$ref",
  "type",
  "const",
  "enum",
  "minimum",
  "maximum",
  "minLength",
  "maxLength",
  "pattern",
  "minItems",
  "maxItems",
  "items",
  "maxProperties",
  "minProperties",
  "propertyNames",
  "properties",
  "additionalProperties",
  "required",
  "dependentRequired",
  "not",
  "allOf",
  "anyOf",
  "oneOf",
]);

function typeOk(instance, type) {
  const types = Array.isArray(type) ? type : [type];
  return types.some((one) => {
    if (one === "object") return plainObject(instance);
    if (one === "array") return Array.isArray(instance);
    if (one === "string") return typeof instance === "string";
    if (one === "boolean") return typeof instance === "boolean";
    if (one === "null") return instance === null;
    if (one === "integer") return typeof instance === "number" && Number.isInteger(instance);
    if (one === "number") return typeof instance === "number" && Number.isFinite(instance);
    return false;
  });
}

function plainObject(value) {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function sameJson(left, right) {
  if (left === right) return true;
  return JSON.stringify(left) === JSON.stringify(right);
}

function resolveRef(ref, resource) {
  if (!ref.startsWith("#")) return null;
  if (ref === "#") return resource;
  let node = resource;
  const parts = ref.slice(1).split("/").slice(1);
  for (const part of parts) {
    if (!node || typeof node !== "object") return null;
    const key = part.replaceAll("~1", "/").replaceAll("~0", "~");
    if (!Object.hasOwn(node, key)) return null;
    node = node[key];
  }
  return node;
}

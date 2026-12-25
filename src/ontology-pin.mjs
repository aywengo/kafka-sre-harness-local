// The ontology the verifier and this harness both refuse to drift from.
// kafka-sre-ontology 0.4.0, pinned as the release v0.4.0: the version,
// the commit, the pin status, the release tag, and the bundle digest
// move together. A 0.3.x or 0.2.x pin is not accepted.

export const ONTOLOGY_PIN = Object.freeze({
  package: "ksre",
  repository: "https://github.com/aywengo/kafka-sre-ontology",
  version: "0.4.0",
  git_commit: "97b7c5fec8ea7598efd30608c633089a6e914057",
  release_tag: "v0.4.0",
  bundle_digest: "sha256:df2764d9596b00a80bcd1347d3dcd929ff0ae953e5c356889e0a408fcee91232",
  pin_status: "release",
});

// 0.4.0, 0.4.1, and the rest of that minor line. 0.3.0, 0.2.0, 0.40.0, and 0.4 are not.
export function isOntologyLine(version) {
  return typeof version === "string" && /^0\.4\.\d+$/.test(version);
}

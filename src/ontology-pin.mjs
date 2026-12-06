// The ontology the verifier and this harness both refuse to drift from.
// kafka-sre-ontology 0.3.x, the merged commit, and the bundle digest published
// in that commit. A 0.2.x pin is not accepted. Move the three together.

export const ONTOLOGY_PIN = Object.freeze({
  package: "ksre",
  repository: "https://github.com/aywengo/kafka-sre-ontology",
  version: "0.3.0",
  git_commit: "a0c74966ec2e931f410a045b2c2f9f63d95a94c8",
  release_tag: null,
  bundle_digest: "sha256:5fb38c3104aa19e13382ae2af10bc25f3cc06dfbc8562e3ac277d0a18829242a",
  pin_status: "unreleased-commit",
});

// 0.3.0, 0.3.1, and the rest of that minor line. 0.2.0, 0.30.0, and 0.3 are not.
export function isOntologyLine(version) {
  return typeof version === "string" && /^0\.3\.\d+$/.test(version);
}

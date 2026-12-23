// Where a path leads once every symbolic link in it is followed. A leaf module.

import { lstat, readlink } from "node:fs/promises";
import path from "node:path";

// As many as Linux follows.
const MAX_SYMLINK_HOPS = 40;

// Walk each path component. A symlink, including a dangling one, is read with
// readlink and the walk starts again so ancestor links such as /var are the
// same on both sides. The file and its folder do not have to exist yet, so the
// first write through a link and the first write to its target agree on one
// name. Hop count is bounded, which also ends a loop. The walk follows those
// ancestors and does not reject them. Any other error is thrown, and a caller
// must not go on with the path it was given: that would be a second name for
// one file, with a lock of its own.
export async function canonicalPath(file, hops = 0, given = file) {
  if (hops > MAX_SYMLINK_HOPS) throw new Error(`The path ${given} has too many symlinks, or symlinks that lead in a circle.`);
  const absolute = path.resolve(file);
  const root = path.parse(absolute).root;
  const segments = absolute.slice(root.length).split(path.sep).filter(Boolean);
  let current = root;
  for (let index = 0; index < segments.length; index += 1) {
    current = path.join(current, segments[index]);
    let stat;
    try {
      stat = await lstat(current);
    } catch (error) {
      if (error?.code === "ENOENT") return path.join(current, ...segments.slice(index + 1));
      throw error;
    }
    if (!stat.isSymbolicLink()) continue;
    const target = path.resolve(path.dirname(current), await readlink(current));
    const rest = segments.slice(index + 1);
    return canonicalPath(rest.length ? path.join(target, ...rest) : target, hops + 1, given);
  }
  return current;
}

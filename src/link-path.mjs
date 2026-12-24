// Where a path leads once every symbolic link in it is followed. A leaf module.

import { lstat, readlink } from "node:fs/promises";
import path from "node:path";

// As many as Linux follows.
const MAX_SYMLINK_HOPS = 40;

const segmentsOf = (file) => file.split(path.sep === "\\" ? /[\\/]+/ : /\/+/).filter((part) => part && part !== ".");

// Walk each path component as the system does. A symlink, including a dangling
// one, is read with readlink and its target is walked in its place, so ancestor
// links such as /var are the same on both sides. ".." is taken from the folder a
// link led to, so the path must not be normalized first. The file and its folder
// do not have to exist yet, so the first write through a link and the first write
// to its target agree on one name. Hop count is bounded, which also ends a loop.
// The walk follows ancestor links and does not reject them. Any other error is
// thrown, and a caller must not go on with the path it was given: that would be a
// second name for one file, with a lock of its own.
export async function canonicalPath(file) {
  const rootOf = (value) => path.parse(value).root;
  let current = path.isAbsolute(file) ? rootOf(path.resolve(file)) : rootOf(process.cwd());
  let left = path.isAbsolute(file) ? segmentsOf(file.slice(rootOf(file).length)) : segmentsOf(path.join(process.cwd().slice(current.length), ".")).concat(segmentsOf(file));
  let hops = 0;
  while (left.length > 0) {
    const segment = left.shift();
    if (segment === "..") {
      current = path.dirname(current);
      continue;
    }
    const next = path.join(current, segment);
    let found = null;
    try {
      found = await lstat(next);
    } catch (error) {
      if (error?.code !== "ENOENT") throw error;
    }
    if (!found?.isSymbolicLink()) {
      // The system does not go on from a file, also not with "..".
      if (left.length > 0 && found && !found.isDirectory()) throw Object.assign(new Error(`ENOTDIR: not a directory, ${next} in the path ${file}`), { code: "ENOTDIR" });
      current = next;
      continue;
    }
    hops += 1;
    if (hops > MAX_SYMLINK_HOPS) throw new Error(`The path ${file} has too many symlinks, or symlinks that lead in a circle.`);
    const target = await readlink(next);
    if (path.isAbsolute(target)) current = rootOf(path.resolve(target));
    left = segmentsOf(target.slice(path.isAbsolute(target) ? rootOf(target).length : 0)).concat(left);
  }
  return current;
}

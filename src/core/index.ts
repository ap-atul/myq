import { createHash } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";

const sha1 = (content: string) => {
  const hash = createHash("sha1");
  hash.update(content);
  return hash.digest("hex");
};

export type Scripts = {
  shas: Record<string, string>;
  scripts: Record<string, string>;
};

// reads the lua scripts from disk. they are not sent to redis here: the first
// EVALSHA of each gets NOSCRIPT and falls back to EVAL, which caches it. so a
// redis that is down at startup, restarts or flushes its scripts is all fine
export const loadScripts = async (): Promise<Scripts> => {
  const shas = {} as Record<string, string>;
  const scripts = {} as Record<string, string>;

  const files = await readdir(__dirname, { encoding: "utf-8" });
  for (const file of files) {
    if (file.endsWith(".lua")) {
      const name = file.slice(0, -4);
      const content = await readFile(join(__dirname, file), "utf-8");

      scripts[name] = content;
      shas[name] = sha1(content);
    }
  }

  // .lua files are not compiled by tsc, the build script copies them here
  if (!Object.keys(scripts).length)
    throw new Error(
      `myq: no .lua scripts found in ${__dirname}, run \`npm run build\``,
    );

  console.log("myq: all scripts are loaded");
  return { shas, scripts };
};

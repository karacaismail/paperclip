import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { chmodSync, copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test } from "node:test";

const version = "2026.1117.0";
const args = ["-y", "--prefer-offline", `paperclipai@${version}`, "run"];

function fixture(t) {
  const dir = mkdtempSync(join(tmpdir(), "paperclip local release "));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const launcher = join(dir, "local-release-npx.sh");
  copyFileSync(new URL("./local-release-npx.sh", import.meta.url), launcher);
  chmodSync(launcher, 0o755);
  const packageDir = join(dir, "node_modules", "paperclipai");
  const manifest = join(packageDir, "package.json");
  const entry = join(packageDir, "dist", "index.js");
  mkdirSync(dirname(entry), { recursive: true });
  writeFileSync(manifest, JSON.stringify({ name: "paperclipai", version }));
  writeFileSync(entry, `
    console.log(JSON.stringify({ pid: process.pid, args: process.argv.slice(2) }));
    if (process.env.FIXTURE_WAIT) setInterval(() => {}, 1000);
    else process.exitCode = 23;
  `);
  const env = { ...process.env, PAPERCLIP_NODE: process.execPath };
  delete env.NODE_OPTIONS;
  delete env.FIXTURE_WAIT;
  return { launcher, manifest, entry, env };
}

test("execs the adjacent entry with run and preserves its exit code", (t) => {
  const { launcher, env } = fixture(t);
  const result = spawnSync(launcher, args, { env, cwd: tmpdir(), encoding: "utf8" });
  assert.equal(result.status, 23, result.stderr);
  assert.deepEqual(JSON.parse(result.stdout).args, ["run"]);
});

test("uses node from PATH when no explicit node is set", (t) => {
  const { launcher, env } = fixture(t);
  delete env.PAPERCLIP_NODE;
  env.PATH = [dirname(process.execPath), env.PATH].join(":");
  const result = spawnSync(launcher, args, { env, encoding: "utf8" });
  assert.equal(result.status, 23, result.stderr);
});

test("rejects unsupported arguments without starting the entry", (t) => {
  const { launcher, env } = fixture(t);
  for (const invalid of [
    [],
    args.slice(1),
    [...args, "--help"],
    [args[0], args[1], "paperclipai@latest", args[3]],
    [args[0], args[1], `another-package@${version}`, args[3]],
    [...args.slice(0, -1), "start"],
  ]) {
    const result = spawnSync(launcher, invalid, { env, encoding: "utf8" });
    assert.notEqual(result.status, 0);
    assert.equal(result.stdout, "");
    assert.match(result.stderr, /local-release-npx/);
  }
});

test("fails closed when the installed version or package files do not match", (t) => {
  const { launcher, manifest, entry, env } = fixture(t);
  function assertRefused() {
    const result = spawnSync(launcher, args, { env, encoding: "utf8" });
    assert.notEqual(result.status, 0);
    assert.equal(result.stdout, "");
    assert.match(result.stderr, /local-release-npx/);
  }

  writeFileSync(manifest, JSON.stringify({ name: "paperclipai", version: "2026.1116.0" }));
  assertRefused();
  writeFileSync(manifest, "{");
  assertRefused();
  rmSync(manifest);
  assertRefused();
  writeFileSync(manifest, JSON.stringify({ name: "paperclipai", version }));
  rmSync(entry);
  assertRefused();
});

test("keeps the same process ID and delivers termination to Node", { timeout: 10_000 }, async (t) => {
  const { launcher, env } = fixture(t);
  const child = spawn(launcher, args, { env: { ...env, FIXTURE_WAIT: "1" } });
  t.after(() => {
    if (child.exitCode === null && child.signalCode === null) child.kill();
  });
  const closed = once(child, "close");
  let stdout = "";
  for await (const chunk of child.stdout) {
    stdout += chunk;
    if (stdout.includes("\n")) {
      assert.equal(JSON.parse(stdout).pid, child.pid);
      child.kill("SIGTERM");
      break;
    }
  }
  assert.deepEqual(await closed, [null, "SIGTERM"]);
});

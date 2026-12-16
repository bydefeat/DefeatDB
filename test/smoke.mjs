import assert from "node:assert/strict"
import { mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { Container, compile, DefeatClient, run } from "@bydefeat/defeatscript"
import { defeatDB } from "../dist/index.js"

if (!globalThis.Deno)
  assert.deepEqual(
    process.moduleLoadList.filter((m) => m.includes("sqlite")),
    [],
  )

const targets = [
  ["sqlite", { path: ":memory:" }],
  ["postgres", process.env.DEFEATDB_PG_URL && { url: process.env.DEFEATDB_PG_URL }],
  ["mysql", process.env.DEFEATDB_MYSQL_URL && { url: process.env.DEFEATDB_MYSQL_URL }],
  ["mariadb", process.env.DEFEATDB_MARIADB_URL && { url: process.env.DEFEATDB_MARIADB_URL }],
  ["libsql", { url: `file:${join(mkdtempSync(join(tmpdir(), "defeatdb-smoke-")), "smoke.db").replaceAll("\\", "/")}` }],
  ["libsql-remote", process.env.DEFEATDB_LIBSQL_URL && { url: process.env.DEFEATDB_LIBSQL_URL }],
  ["mongodb", process.env.DEFEATDB_MONGO_URL && { url: process.env.DEFEATDB_MONGO_URL }],
  ["redis", process.env.DEFEATDB_REDIS_URL && { url: process.env.DEFEATDB_REDIS_URL }],
  ["denokv", { url: `denokv:${join(mkdtempSync(join(tmpdir(), "defeatdb-smoke-")), "smoke.kv")}` }],
].filter(([, options]) => options)

for (const [label, options] of targets) {
  const ext = defeatDB({ ...options, variables: { coins: 0 } })
  await ext.db.wipe()
  const client = new DefeatClient({ token: "t", extensions: [ext] })
  await ext.setup(client)
  const message = { id: "m1", channel_id: "c1", guild_id: "g1", author: { id: "u1" } }
  const exec = async (code) =>
    run(compile(code, client.registry), { data: { client, container: new Container(), message, args: [] } })

  assert.equal(await exec("$getUserVar[coins]"), "0")
  assert.equal(await exec("$incrementVar[user;coins;5]$incrementVar[user;coins;5]"), "510")
  await exec('$setVar[profile;x;{"a":1}]$bulkSetVar[user;coins;{"u2":50,"u3":1}]')
  assert.equal(await exec("$userLeaderboard[coins]"), "1. u2 ~ 50\n2. u1 ~ 10\n3. u3 ~ 1")
  assert.equal(await exec("$getUserLeaderboardPosition[coins]"), "2")
  const backup = await ext.db.export()
  await exec("$wipeDB")
  assert.equal(await ext.db.import(backup), 4)
  assert.equal(await exec("$getUserVar[coins]"), "10")
  if (label === "sqlite") assert.equal(ext.db.get("user", "coins", "u1"), 10)
  assert.equal((await ext.db.find({ value: "10" })).length, 1)
  assert.equal(await ext.db.deleteWhere({ value: "10" }), 1)
  await exec("$wipeDB")
  await ext.db.close()
  console.log(`${globalThis.Deno ? `deno ${Deno.version.deno}` : `node ${process.version}`} ${label} smoke ok`)
}

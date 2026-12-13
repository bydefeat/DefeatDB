import assert from "node:assert/strict"
import { Container, compile, DefeatClient, run } from "@bydefeat/defeatscript"
import { defeatDB } from "../dist/index.js"

const ext = defeatDB({ path: ":memory:", variables: { coins: 0 } })
const client = new DefeatClient({ token: "t", extensions: [ext] })
await ext.setup(client)
const message = { id: "m1", channel_id: "c1", guild_id: "g1", author: { id: "u1" } }
const exec = (code) =>
  run(compile(code, client.registry), { data: { client, container: new Container(), message, args: [] } })

assert.equal(exec("$getUserVar[coins]"), "0")
assert.equal(exec("$incrementVar[user;coins;5]$incrementVar[user;coins;5]"), "510")
exec('$setVar[profile;x;{"a":1}]$bulkSetVar[user;coins;{"u2":50,"u3":1}]')
assert.equal(exec("$userLeaderboard[coins]"), "1. u2 ~ 50\n2. u1 ~ 10\n3. u3 ~ 1")
assert.equal(exec("$getUserLeaderboardPosition[coins]"), "2")
const backup = ext.db.export()
exec("$wipeDB")
assert.equal(ext.db.import(backup), 4)
assert.equal(exec("$getUserVar[coins]"), "10")
ext.db.close()
console.log(`node ${process.version} smoke ok`)

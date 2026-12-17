import { Database } from "bun:sqlite"
import { afterEach, describe, expect, setSystemTime, test } from "bun:test"
import { AsyncLocalStorage, AsyncResource } from "node:async_hooks"
import { mkdirSync, mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import {
  arg,
  type Command,
  Container,
  compile,
  currentTenant,
  DefeatClient,
  defineFunction,
  run,
  type Tenant,
  type Value,
  withTenant,
} from "@bydefeat/defeatscript"
import {
  DefeatDB,
  type DefeatDBOptions,
  defeatDB,
  MongoBackend,
  RedisBackend,
  SqlBackend,
  SqliteBackend,
} from "@/index"

const MSG = { id: "m1", channel_id: "c1", guild_id: "g1", author: { id: "u1", username: "alice" } }
const opened: DefeatDB[] = []
const dirs: string[] = []
afterEach(async () => {
  for (const db of opened.splice(0)) await db.close()
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
})

const tempPath = () => {
  const dir = mkdtempSync(join(tmpdir(), "defeatdb-"))
  dirs.push(dir)
  return join(dir, "test.sqlite")
}

const fails = (f: () => unknown) => expect(Promise.resolve().then(f)).rejects

const BACKENDS: [string, string | undefined][] = [
  ["sqlite", ":memory:"],
  ["postgres", process.env.DEFEATDB_PG_URL],
  ["mysql", process.env.DEFEATDB_MYSQL_URL],
  ["mariadb", process.env.DEFEATDB_MARIADB_URL],
  ["libsql", `file:${join(mkdtempSync(join(tmpdir(), "defeatdb-libsql-")), "test.db").replaceAll("\\", "/")}`],
  ["libsql-remote", process.env.DEFEATDB_LIBSQL_URL],
  ["mongodb", process.env.DEFEATDB_MONGO_URL],
  ["redis", process.env.DEFEATDB_REDIS_URL],
  ["denokv", `denokv:${join(mkdtempSync(join(tmpdir(), "defeatdb-denokv-")), "test.kv")}`],
]

for (const [label, target] of BACKENDS) {
  const base: DefeatDBOptions = label === "sqlite" ? { path: target } : { url: target }
  const remote = label !== "sqlite"

  const fresh = async (options: DefeatDBOptions = {}) => {
    const db = new DefeatDB({ ...base, ...options })
    opened.push(db)
    await db.wipe()
    return db
  }

  const setup = async (options: DefeatDBOptions = {}, commands: Command[] = []) => {
    const seen: Value[][] = []
    const ext = defeatDB({ ...base, ...options })
    opened.push(ext.db)
    await ext.db.wipe()
    const client = new DefeatClient({
      token: "t",
      extensions: [ext],
      commands,
      functions: [defineFunction({ name: "$record", args: [arg.any().rest()], run: (_c, a) => void seen.push(a) })],
    })
    await ext.setup?.(client)
    const exec = async (code: string, message: object | undefined = MSG) =>
      run(compile(code, client.registry), {
        data: { client, container: new Container(), message, event: message, args: [] },
      })
    return { db: ext.db, client, exec, seen }
  }

  describe.skipIf(!target)(label, () => {
    describe("variables", () => {
      test("registers every function without clashing with core built-ins", async () => {
        const { client } = await setup()
        for (const name of [
          "$setMemberVar",
          "$getChannelVar",
          "$deleteRoleVar",
          "$setMessageVar",
          "$setServerVar",
          "$setVar",
          "$userLeaderboard",
          "$serverLeaderboard",
          "$getMemberLeaderboardPosition",
          "$searchRecords",
          "$clearDB",
          "$dbTransaction",
          "$dbExport",
          "$incrementVar",
        ])
          expect(client.registry.get(name)).toBeDefined()
      })

      test("scoped set/get/delete for member, channel, role, message, server and custom", async () => {
        const { exec, db } = await setup()
        await exec("$setMemberVar[lvl;3]$setChannelVar[topic;hi]$setRoleVar[perm;yes;r1]$setMessageVar[votes;7]")
        await exec("$setServerVar[motto;go]$setVar[x;abc;9]")
        expect(await exec("$getMemberVar[lvl]|$getChannelVar[topic]|$getRoleVar[perm;r1]|$getMessageVar[votes]")).toBe(
          "3|hi|yes|7",
        )
        expect(await exec("$getServerVar[motto]|$getGuildVar[motto]|$getVar[x;abc]")).toBe("go|go|9")
        expect(await db.get("member", "lvl", "u1", "g1")).toBe(3)
        expect(await db.get("role", "perm", "r1", "g1")).toBe("yes")
        expect(await exec("$getMemberVar[lvl;u2;g1;none]|$getVar[x;zzz;fallback]")).toBe("none|fallback")
        expect(await exec("$getUserVar[nope;;a]|$getGuildVar[nope;;b]|$getGlobalVar[nope;c]")).toBe("a|b|c")
        expect(await exec("$deleteMemberVar[lvl]$deleteVar[x;abc]$getMemberVar[lvl]|$getVar[x;abc]")).toBe("truetrue|")
      })

      test("core user/guild/global vars persist through the DefeatDB store", async () => {
        const { exec, db } = await setup()
        await exec("$setUserVar[coins;5]$setGuildVar[coins;8]$setGlobalVar[open;true]")
        expect(await db.get("user", "coins", "u1")).toBe(5)
        expect(await db.get("guild", "coins", "g1")).toBe(8)
        expect(await db.get("global", "open")).toBe(true)
        expect(await exec("$getUserVar[coins]|$hasVar[user;coins]|$deleteUserVar[coins]|$hasVar[user;coins]")).toBe(
          "5|true|true|false",
        )
      })

      test("typed round-trips keep numbers, strings, booleans, JSON and bigint", async () => {
        const { db, exec } = await setup()
        const values: Value[] = [42, 1.5, -0.1, "007", "", true, false, null, [1, "a"], { a: { b: [1] } }, 2n ** 70n]
        for (const [i, v] of values.entries()) await db.set("custom", "v", String(i), v)
        for (const [i, v] of values.entries()) expect(await db.get("custom", "v", String(i))).toEqual(v)
        await exec("$setVar[t;1;007]$setVar[t;2;5]")
        expect(await db.get("custom", "t", "1")).toBe("007")
        expect(await db.get("custom", "t", "2")).toBe(5)
      })

      test("declared variables: defaults, coercion and startup validation", async () => {
        const { db, exec } = await setup({
          variables: { coins: 100, profile: { type: "json", default: { bio: "" } }, name: { type: "string" } },
        })
        expect(await exec("$getUserVar[coins]|$getMemberVar[coins]|$getVar[profile;x]")).toBe('100|100|{"bio":""}')
        await exec('$setVar[profile;x;{"bio":"hey"}]$setVar[name;x;12]$setUserVar[coins;250]')
        expect(await db.get("custom", "profile", "x")).toEqual({ bio: "hey" })
        expect(await db.get("custom", "name", "x")).toBe("12")
        expect(await db.get("user", "coins", "u1")).toBe(250)
        await fails(() => exec("$setUserVar[coins;lots]")).toThrow("expects number, got lots")
        expect(() => new DefeatDB({ ...base, variables: { a: { type: "number", default: "x" } } })).toThrow(
          "invalid variables",
        )
        const fn = await fresh({ variables: { seed: { type: "number", default: () => 7 } } })
        expect(await fn.get("user", "seed", "u")).toBe(7)
      })

      test("data persists across reopen", async () => {
        const options = remote ? {} : { path: tempPath() }
        const a = await fresh(options)
        await a.set("user", "coins", "u1", 9)
        await a.store.set("cd:x", 123, 60_000)
        await a.close()
        opened.splice(opened.indexOf(a), 1)
        const b = new DefeatDB({ ...base, ...options })
        opened.push(b)
        expect(await b.get("user", "coins", "u1")).toBe(9)
        expect(await b.store.get("cd:x")).toBe(123)
      })
    })

    describe("atomic operations", () => {
      test("$incrementVar uses defaults and refuses non-numbers", async () => {
        const { exec, db } = await setup({ variables: { xp: 10 } })
        expect(await exec("$incrementVar[user;xp]|$incrementVar[user;xp;5]|$incrementVar[member;xp;-2.5]")).toBe(
          "11|16|7.5",
        )
        await db.set("custom", "s", "a", "text")
        await fails(() => db.increment("custom", "s", "a")).toThrow("does not hold a number")
        expect(await db.get("custom", "s", "a")).toBe("text")
        const typed = await fresh({ variables: { j: { type: "json" } } })
        expect(() => typed.increment("user", "j")).toThrow("cannot be incremented")
      })

      test.skipIf(!remote)("concurrent increments from several connections never lose updates", async () => {
        const dbs = [await fresh(), new DefeatDB(base), new DefeatDB(base), new DefeatDB(base)]
        opened.push(...dbs.slice(1))
        await Promise.all(dbs.flatMap((db) => Array.from({ length: 25 }, () => db.increment("user", "hits", "shared"))))
        expect(await dbs[0]?.get("user", "hits", "shared")).toBe(100)
      })

      test("increment rejects non-finite amounts and resets the kind of an expired value", async () => {
        const db = await fresh()
        expect(() => db.increment("user", "n", "a", Number.NaN)).toThrow("Cannot increment")
        expect(() => db.increment("user", "n", "a", Number.POSITIVE_INFINITY)).toThrow("Cannot increment")
        await db.set("custom", "b", "x", 5n, "", 1)
        await Bun.sleep(5)
        expect(await db.increment("custom", "b", "x")).toBe(1)
        expect(await db.get("custom", "b", "x")).toBe(1)
      })

      test("transactions roll back data and queued events", async () => {
        const { exec, db, seen } = await setup({}, [{ type: "variableCreate", code: "$record[$data[name]]" }])
        await fails(() => exec("$dbTransaction[$setVar[a;1;1]$setVar[b;1;x]$incrementVar[custom;b;1;1]]")).toThrow()
        const rollsBack = (db.backend as { transactions?: boolean }).transactions !== false
        if (rollsBack) expect(await db.has("custom", "a", "1")).toBe(false)
        await Bun.sleep(10)
        const stayed = rollsBack ? [] : [["a"], ["b"]]
        expect(seen).toEqual(stayed)
        await exec("$dbTransaction[$setVar[c;1;1]]")
        await Bun.sleep(10)
        expect(seen).toEqual([...stayed, ["c"]])
      })

      test.skipIf(!remote || ["mongodb", "redis", "denokv"].includes(label))(
        "nested transactions roll back only the inner part",
        async () => {
          const db = await fresh()
          await db.transaction(async () => {
            await db.set("custom", "outer", "1", 1)
            await fails(() =>
              db.transaction(async () => {
                await db.set("custom", "inner", "1", 1)
                throw new Error("inner")
              }),
            ).toThrow("inner")
          })
          expect(await db.has("custom", "outer", "1")).toBe(true)
          expect(await db.has("custom", "inner", "1")).toBe(false)
        },
      )

      test("deleting found records leaves one changed since the search", async () => {
        const db = await fresh()
        const remove = db.backend.removeRows?.bind(db.backend)
        if (!remove) return
        await db.set("custom", "s", "a", 1)
        await db.set("custom", "s", "b", "x")
        const rows = await db.backend.find({ name: "s" }, Date.now())
        await db.set("custom", "s", "b", "y")
        expect((await remove(rows, Date.now())).map((r) => r.id)).toEqual(["a"])
        expect(await db.get("custom", "s", "b")).toBe("y")
      })

      test.skipIf(label !== "denokv")("deletes and wipes that need several atomic commits", async () => {
        const db = await fresh()
        const entries = Array.from({ length: 700 }, (_, i): [string, Value] => [`u${i}`, i])
        await db.bulkSet("user", "coins", entries)
        await db.bulkSet("user", "gems", entries.slice(0, 250))
        expect(await db.deleteWhere({ name: "gems" })).toBe(250)
        expect(await db.count("user", "coins")).toBe(700)
        await db.wipe()
        expect(await db.find()).toEqual([])
      })

      test("bulk set and bulk delete", async () => {
        const { exec, db } = await setup()
        expect(await exec('$bulkSetVar[user;coins;{"a":1,"b":2,"c":3}]')).toBe("3")
        expect(await db.count("user", "coins")).toBe(3)
        expect(await exec("$deleteRecords[coins;;user]")).toBe("3")
        expect(await db.count("user", "coins")).toBe(0)
      })
    })

    describe("leaderboards", () => {
      const seed = async (db: DefeatDB) => {
        await db.bulkSet("user", "coins", [
          ["a", 50],
          ["b", 10],
          ["c", 30],
          ["d", 30],
          ["e", "not a number"],
        ])
        await db.bulkSet(
          "member",
          "coins",
          [
            ["u1", 5],
            ["u2", 7],
          ],
          "g1",
        )
        await db.bulkSet("member", "coins", [["u3", 100]], "g2")
      }

      test("ranked pages, positions, IDs and lengths", async () => {
        const { exec, db } = await setup()
        await seed(db)
        expect(await exec("$userLeaderboard[coins]")).toBe("1. a ~ 50\n2. d ~ 30\n3. c ~ 30\n4. b ~ 10")
        expect(await exec("$userLeaderboard[coins;asc;2;2;, ]")).toBe("3. d ~ 30, 4. a ~ 50")
        expect(await exec("$getUserLeaderboardValue[coins;;d]|$getUserLeaderboardPosition[coins;asc;d]")).toBe("2|3")
        expect(
          await exec(
            "$getUserLeaderboardID[coins;;1]|$getUserLeaderboardID[coins;asc;1]|$getUserLeaderboardID[coins;;9]",
          ),
        ).toBe("a|b|")
        expect(
          await exec(
            "$getUserLeaderboardLength[coins]|$getUserLeaderboardLength[coins;3]|$getUserLeaderboardLength[coins;3;true]",
          ),
        ).toMatch(/^4\|2\|1\.33/)
        expect(await exec("$getUserLeaderboardValue[coins;;e]")).toBe("0")
      })

      test("member leaderboards are per guild and custom row code sees env vars", async () => {
        const { exec, db } = await setup()
        await seed(db)
        expect(await exec("$memberLeaderboard[coins]")).toBe("1. u2 ~ 7\n2. u1 ~ 5")
        expect(await exec("$memberLeaderboard[coins;g2]")).toBe("1. u3 ~ 100")
        expect(await exec("$getMemberLeaderboardValue[coins]|$getMemberLeaderboardID[coins;;1;g2]")).toBe("2|u3")
        expect(await exec("$memberLeaderboard[coins;;;;;;r;p;#$get[p] $env[r;id]=$env[r;value]]")).toBe(
          "#1 u2=7\n#2 u1=5",
        )
        expect(await exec("$getMemberLeaderboardLength[coins;g1]")).toBe("2")
      })

      test("guild and channel leaderboards with aliases", async () => {
        const { exec, db } = await setup()
        await db.set("guild", "pts", "g1", 3)
        await db.set("guild", "pts", "g2", 9)
        await exec("$setChannelVar[msgs;4]$setChannelVar[msgs;8;c2]")
        expect(
          await exec("$serverLeaderboard[pts]|$getGuildLeaderboardPosition[pts]|$getServerLeaderboardID[pts;;1]"),
        ).toBe("1. g2 ~ 9\n2. g1 ~ 3|2|g2")
        expect(
          await exec("$channelLeaderboard[msgs]|$getChannelLeaderboardValue[msgs]|$getChannelLeaderboardID[msgs;;1]"),
        ).toBe("1. c2 ~ 8\n2. c1 ~ 4|2|c2")
      })

      test("fractional limits, offsets and positions do not throw", async () => {
        const { exec, db } = await setup()
        await seed(db)
        expect(await db.leaderboard("user", "coins", { limit: 1.5, offset: 1.5 })).toEqual([
          { id: "d", value: 30, position: 2 },
        ])
        expect(await db.leaderboard("user", "coins", { limit: 0 })).toEqual([])
        expect(await exec("$userLeaderboard[coins;desc;1.5;2]|$getUserLeaderboardID[coins;;1.5]")).toBe("2. d ~ 30|a")
      })

      test("expired rows leave pages, positions, counts and searches, and sweep removes them", async () => {
        const db = await fresh()
        await db.set("user", "pts", "a", 30)
        await db.set("user", "pts", "b", 20, "", 40)
        await db.set("user", "pts", "c", 20)
        await db.set("user", "pts", "d", 10)
        await db.kvSet("k:x", 1, 40, false)
        await db.kvSet("k:y", 2, 0, false)
        await Bun.sleep(80)
        expect(await db.leaderboard("user", "pts")).toEqual([
          { id: "a", value: 30, position: 1 },
          { id: "c", value: 20, position: 2 },
          { id: "d", value: 10, position: 3 },
        ])
        expect(await db.leaderboard("user", "pts", { limit: 1, offset: 1 })).toEqual([
          { id: "c", value: 20, position: 2 },
        ])
        expect(await db.rank("user", "pts", "d")).toBe(3)
        expect(await db.rank("user", "pts", "c", { order: "asc" })).toBe(2)
        expect(await db.count("user", "pts")).toBe(3)
        expect((await db.find({ name: "pts" })).map((r) => r.id)).toEqual(["a", "c", "d"])
        expect(await db.kvList("k:", false)).toEqual([["k:y", 2]])
        await db.sweep()
        expect(await db.backend.row(["user", "pts", "", "b"], 0)).toBeUndefined()
        expect(await db.backend.kvGet("k:x", 0)).toBeUndefined()
        expect(await db.count("user", "pts")).toBe(3)
      })
    })

    describe("expiry and cooldowns", () => {
      test("$expireVar hides values after the TTL and increments restart", async () => {
        const { exec, db } = await setup()
        await exec("$setUserVar[boost;5]$setUserVar[keep;1]")
        expect(await exec("$expireVar[user;boost;40ms]|$expireVar[user;keep;0]")).toBe("true|true")
        expect(Number(await exec("$getVarExpiry[user;boost]"))).toBeGreaterThan(0)
        await Bun.sleep(60)
        expect(await exec("$getUserVar[boost]|$hasVar[user;boost]|$getVarExpiry[user;boost]")).toBe("|false|0")
        expect(await db.count("user", "boost")).toBe(0)
        expect(await db.increment("user", "boost", "u1")).toBe(1)
        await db.sweep()
        expect(await exec("$expireVar[user;nothing;1s]")).toBe("false")
      })

      test("cooldowns are core's, kept in the DefeatDB store", async () => {
        const { exec, db, client } = await setup()
        expect(client.registry.get("$userCooldown")?.args).toHaveLength(3)
        expect(client.registry.get("$globalCooldown")).toBeUndefined()
        expect(await exec("$cooldown[daily;1h;wait $get[cooldown]]ok")).toBe("ok")
        expect(await exec("$cooldown[daily;1h;wait]ok")).toBe("wait")
        expect(await exec("$userCooldown[u1;1m;wait]ok")).toBe("ok")
        expect(await exec("$userCooldown[u1;1m;wait]ok")).toBe("wait")
        expect(await exec("$memberCooldown[g1;u1;1h]$channelCooldown[c1;5s]$guildCooldown[g1;1d]")).toBe("")
        const keys = (await db.store.list("cd:")).map(([k]) => k)
        expect(keys).toHaveLength(5)
        expect(keys).toContain("cd:daily")
        expect(Number(await db.store.get("cd:daily"))).toBeGreaterThan(Date.now())
        expect(Number(await exec("$getUserCooldownTime[u1]"))).toBeGreaterThan(0)
        await exec("$deleteCooldown[daily]$deleteUserCooldown[u1]")
        expect(await exec("$getCooldownTime[daily]|$getUserCooldownTime[u1]")).toBe("0|0")
      })
    })

    describe("events", () => {
      test("variableCreate, variableUpdate and variableDelete run as DefeatScript commands", async () => {
        const { exec, seen } = await setup({}, [
          { type: "variableCreate", code: "$record[create;$data[type];$data[name];$data[id];$data[value]]" },
          { type: "variableUpdate", code: "$record[update;$oldData[value];$newData[value];$newData[guildId]]" },
          { type: "variableDelete", code: "$record[delete;$data[name];$data[value]]" },
        ])
        await exec(
          "$setMemberVar[lvl;1]$setMemberVar[lvl;2]$incrementVar[member;lvl;3]$deleteMemberVar[lvl]$deleteMemberVar[lvl]",
        )
        expect(seen).toEqual([
          ["create", "member", "lvl", "u1", 1],
          ["update", 1, 2, "g1"],
          ["update", 2, 5, "g1"],
          ["delete", "lvl", 5],
        ])
      })

      test("concurrent writes creating one variable fire one variableCreate", async () => {
        const db = await fresh()
        const events: string[] = []
        db.listeners.add((event) => void events.push(event))
        await Promise.all(Array.from({ length: 10 }, (_, i) => db.set("custom", "race", "a", i)))
        await Promise.all([db.increment("custom", "hits", "a"), db.increment("custom", "hits", "a")])
        await Promise.all([db.delete("custom", "race", "a"), db.delete("custom", "race", "a")])
        expect(events.filter((e) => e === "variableCreate").length).toBe(2)
        expect(events.filter((e) => e === "variableUpdate").length).toBe(10)
        expect(events.filter((e) => e === "variableDelete").length).toBe(1)
      })

      test("bulk delete emits one event per record", async () => {
        const { exec, seen } = await setup({}, [{ type: "variableDelete", code: "$record[$data[id]]" }])
        await exec("$setVar[a;1;x]$setVar[a;2;y]$deleteVars[a]")
        expect(seen).toEqual([["1"], ["2"]])
      })

      test("variable events fire through client.emit", async () => {
        const { client, db, seen } = await setup({}, [
          { type: "variableUpdate", code: "$record[$oldData[value];$newData[value]]" },
        ])
        client.emit("variableUpdate", { event: { value: 2 }, old: { value: 1 } })
        await db.set("user", "x", "u", 1)
        await db.set("user", "x", "u", 3)
        expect(seen).toEqual([
          [1, 2],
          [1, 3],
        ])
      })
    })

    describe("advanced and backup", () => {
      test("search, get, wipe and ping", async () => {
        const { exec } = await setup()
        await exec("$setVar[apple;1;red]$setVar[apricot;2;orange]$setUserVar[banana;yellow]")
        expect(JSON.parse((await exec("$searchDB[ap%]")) as string).map((r: { name: string }) => r.name)).toEqual([
          "apple",
          "apricot",
        ])
        expect(JSON.parse((await exec("$searchRecords[;;user]")) as string)).toEqual([
          { type: "user", name: "banana", id: "u1", guildId: "", value: "yellow", expires: 0 },
        ])
        expect(JSON.parse((await exec("$searchDB[;;;%ang%]")) as string)[0].id).toBe("2")
        expect(JSON.parse((await exec("$getDB")) as string).length).toBe(3)
        expect(Number(await exec("$dbPing"))).toBeGreaterThanOrEqual(0)
        expect(await exec("$wipeDB")).toBe("")
        expect(await exec("$getDB")).toBe("[]")
      })

      test("export and import round-trip", async () => {
        const { exec, db } = await setup()
        await exec("$setUserVar[coins;5]$setVar[p;x;hello]$cooldown[c;1h]")
        await db.set("custom", "obj", "y", { a: [1, 2] }, "", 60_000)
        const backup = await db.export()
        await db.wipe()
        expect(await db.import(backup)).toBe(4)
        expect(await db.export()).toEqual(backup)
        expect(await db.get("custom", "obj", "y")).toEqual({ a: [1, 2] })
        expect(await db.ttl("custom", "obj", "y")).toBeGreaterThan(0)
        const json = (await exec("$dbExport")) as string
        await exec("$wipeDB")
        expect(await exec(`$dbImport[${json};true]|$getUserVar[coins]`)).toBe("4|5")
        expect(() => db.import({ version: 2 } as never)).toThrow("Invalid DefeatDB backup")
        await fails(() => exec('$dbImport[{"version":1,"vars":[{"type":"bad"}],"kv":[]}]')).toThrow(
          "Invalid backup record",
        )
      })

      test("names without % match exactly, so bulk deletes never hit look-alike names", async () => {
        const { db, exec } = await setup()
        for (const name of ["my_var", "myXvar", "MY_VAR"]) await db.set("custom", name, "1", 5)
        expect(await exec("$deleteVars[my_var]")).toBe("1")
        expect((await db.find()).map((r) => r.name)).toEqual(["MY_VAR", "myXvar"])
        expect((await db.find({ value: "5" })).length).toBe(2)
        expect((await db.find({ name: "my%" })).length).toBe(2)
      })

      test("kvList prefixes with astral characters and malformed backup entries", async () => {
        const db = await fresh()
        await db.kvSet("a\u{1F600}b", 1)
        await db.kvSet("a\u{1F600}", 2)
        await db.kvSet("ab", 3)
        expect(await db.kvList("a\u{1F600}")).toEqual([
          ["a\u{1F600}", 2],
          ["a\u{1F600}b", 1],
        ])
        await fails(() => db.import({ version: 1, vars: [null], kv: [] } as never)).toThrow("Invalid backup record")
        await fails(() => db.import({ version: 1, vars: [], kv: [null] } as never)).toThrow("Invalid backup entry")
      })

      test("an import that clears first wipes nothing when a record is invalid", async () => {
        const db = await fresh()
        await db.set("user", "coins", "u1", 5)
        await db.kvSet("k", 1)
        const good = { type: "user", name: "coins", id: "u2", guildId: "", value: 9, expires: 0 }
        await fails(() => db.import({ version: 1, vars: [good, { type: "bad" }], kv: [] } as never, true)).toThrow(
          "Invalid backup record",
        )
        await fails(() => db.import({ version: 1, vars: [good], kv: [{ key: 1 }] } as never, true)).toThrow(
          "Invalid backup entry",
        )
        expect(await db.get("user", "coins", "u1")).toBe(5)
        expect(await db.get("user", "coins", "u2")).toBeNull()
        expect(await db.kvGet("k")).toBe(1)
      })

      test("% and _ patterns match the same rows everywhere, and many % stay fast", async () => {
        const db = await fresh()
        for (const name of ["abc", "aXc", "abbc", "ABC", "ac", "abcd"]) await db.set("custom", name, "1", 1)
        const names = async (name: string) => (await db.find({ name })).map((r) => r.name).sort()
        expect(await names("a_c%")).toEqual(["ABC", "aXc", "abc", "abcd"])
        expect(await names("%b%c")).toEqual(["ABC", "abbc", "abc"])
        expect(await names("a%b%b%c")).toEqual(["abbc"])
        await db.set("custom", "long", "1", "a".repeat(120))
        const start = performance.now()
        expect(await db.find({ value: "%a%a%a%a%a%b" })).toEqual([])
        expect(performance.now() - start).toBeLessThan(1000)
      })

      test("a backslash or ! in a % pattern is an ordinary character everywhere", async () => {
        const db = await fresh()
        await db.set("custom", "a\\b", "1", "C:\\Users\\bob")
        await db.set("custom", "q", "1", "C:Users!bob")
        await db.set("custom", "r", "1", "C:Users%bob")
        const names = async (filter: { name?: string; value?: string }) =>
          (await db.find(filter)).map((r) => r.name).sort()
        expect(await names({ value: "C:\\Users\\%" })).toEqual(["a\\b"])
        expect(await names({ value: "%!%" })).toEqual(["q"])
        expect(await names({ name: "a\\%" })).toEqual(["a\\b"])
      })
    })
  })
}

describe("sqlite only", () => {
  const parallel = async (n: number, tx: boolean) => {
    const path = tempPath()
    await new DefeatDB({ path }).close()
    const workers = Array.from({ length: 4 }, () => new Worker(new URL("./increment-worker.ts", import.meta.url)))
    await Promise.all(
      workers.map(
        (w) =>
          new Promise((resolve, reject) => {
            w.onmessage = resolve
            w.onerror = reject
            w.postMessage({ path, n, tx })
          }),
      ),
    )
    for (const w of workers) w.terminate()
    const db = new DefeatDB({ path })
    opened.push(db)
    return db
  }

  test("increments from parallel workers on one file never lose updates", async () => {
    expect((await parallel(500, false)).get("user", "coins", "shared")).toBe(2000)
  })

  test("read-then-write transactions from parallel workers serialise instead of failing busy", async () => {
    expect((await parallel(500, true)).get("user", "tx", "shared")).toBe(2000)
  })

  test("operations stay synchronous and nested transactions roll back only the inner part", () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    expect(db.increment("user", "n", "a")).toBe(1)
    db.transaction(() => {
      db.set("custom", "outer", "1", 1)
      expect(() =>
        db.transaction(() => {
          db.set("custom", "inner", "1", 1)
          throw new Error("inner")
        }),
      ).toThrow("inner")
    })
    expect(db.has("custom", "outer", "1")).toBe(true)
    expect(db.has("custom", "inner", "1")).toBe(false)
  })

  test("rank queries use the index", () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    const plan = (db.backend as SqliteBackend).driver
      .prepare(
        "EXPLAIN QUERY PLAN SELECT id, value FROM vars WHERE type = 'user' AND name = 'c' AND guild = '' AND typeof(value) IN ('integer','real') AND (expires = 0 OR expires > 1) ORDER BY value DESC, id DESC LIMIT 10",
      )
      .all() as { detail: string }[]
    const detail = plan.map((p) => p.detail).join(" ")
    expect(detail).toContain("COVERING INDEX vars_rank")
    expect(detail).not.toContain("TEMP B-TREE")
  })

  test("the extension provides the client store, an explicit store option wins", () => {
    const ext = defeatDB({ path: ":memory:" })
    opened.push(ext.db)
    expect(new DefeatClient({ token: "t", extensions: [ext] }).store).toBe(ext.db.store)
    const own = new DefeatDB({ path: ":memory:" })
    opened.push(own)
    expect(new DefeatClient({ token: "t", extensions: [ext], store: own.store }).store).toBe(own.store)
  })

  test("unknown URL schemes fail clearly", () => {
    expect(() => new DefeatDB({ url: "cassandra://x" })).toThrow('Unsupported database URL scheme "cassandra"')
  })
})

describe("review fixes", () => {
  const withBackend = (backend?: SqliteBackend) => {
    const ext = defeatDB(backend ? { backend } : { path: ":memory:" })
    opened.push(ext.db)
    const client = new DefeatClient({ token: "t", extensions: [ext] })
    const exec = (code: string) =>
      run(compile(code, client.registry), { data: { client, container: new Container(), message: MSG, args: [] } })
    return { ext, exec }
  }

  test("$deleteRecords with every filter empty deletes nothing and says why", async () => {
    const { exec } = withBackend()
    await exec("$setVar[a;x;1]")
    await fails(() => exec("$deleteRecords[]")).toThrow(/at least one filter/)
    await fails(() => exec("$let[x;]$deleteRecords[$get[x]]")).toThrow(/at least one filter/)
    expect(await exec("$getVar[a;x]")).toBe("1")
  })

  test("concurrent cooldowns on an async backend let exactly one run through", async () => {
    const sqlite = new DefeatDB({ path: ":memory:" })
    opened.push(sqlite)
    const slow = new Proxy(sqlite.backend, {
      get(target, key, receiver) {
        const v = Reflect.get(target, key, receiver)
        if (typeof v !== "function" || key === "transaction") return v
        return (...args: unknown[]) => new Promise((r) => setTimeout(() => r(v.apply(target, args)), Math.random() * 5))
      },
    }) as SqliteBackend
    const { exec } = withBackend(slow)
    const results = await Promise.all(Array.from({ length: 10 }, () => exec("$cooldown[daily;1d;blocked]passed")))
    expect(results.filter((r) => r === "passed")).toHaveLength(1)
    expect(results.filter((r) => r === "blocked")).toHaveLength(9)
  })
})

describe("sandbox tenants", () => {
  const tenantSetup = () => {
    const ext = defeatDB({ path: ":memory:" })
    opened.push(ext.db)
    const client = new DefeatClient({ token: "t", extensions: [ext], sandbox: true })
    const exec = (code: string, guild: string | undefined) => {
      const message = { ...MSG, guild_id: guild, channel_id: guild ? `c-${guild}` : "dm1" }
      return client.runScript(compile(code, client.registry, client.compileOptions), {
        client,
        container: new Container(),
        message,
        event: message,
        args: [],
      })
    }
    return { db: ext.db, client, exec }
  }

  test("user, global and custom variables of one guild are invisible to another", async () => {
    const { db, exec } = tenantSetup()
    await exec("$setUserVar[coins;10]$setGlobalVar[motd;hi]$setVar[x;a;1]$incrementVar[user;n;5]", "g1")
    expect(await exec("$getUserVar[coins;;none]|$getGlobalVar[motd;none]|$getVar[x;a;none]", "g2")).toBe(
      "none|none|none",
    )
    expect(await exec("$getUserVar[coins;;none]|$getGlobalVar[motd;none]|$getVar[x;a;none]|$getUserVar[n]", "g1")).toBe(
      "10|hi|1|5",
    )
    expect((await db.find()).length).toBe(4)
  })

  test("leaderboards, searches and wipes stay inside the tenant", async () => {
    const { db, exec } = tenantSetup()
    await exec("$setUserVar[score;5]", "g1")
    await exec("$setUserVar[score;9]$setMemberVar[lvl;2]", "g2")
    expect(await exec("$userLeaderboard[score]", "g1")).toBe("1. u1 ~ 5")
    expect(await exec("$searchDB[score]", "g1")).toContain('"value":5')
    expect(await exec("$searchDB[score]", "g1")).not.toContain('"value":9')
    await withTenant({ guild: "g1" }, () => db.wipe())
    expect(await exec("$getUserVar[score;;none]|$getMemberVar[lvl;;;none]", "g2")).toBe("9|2")
    expect((await db.find()).length).toBe(2)
  })

  test("another guild's partition and whole-database functions are refused", async () => {
    const { exec, client } = tenantSetup()
    await fails(() => exec("$getMemberVar[lvl;u1;g2]", "g1")).toThrow(/sandbox/)
    expect(() => compile("$dbExport", client.registry, client.compileOptions)).toThrow()
    expect(() => compile("$dbImport[{}]", client.registry, client.compileOptions)).toThrow()
  })

  test("$getDB is refused, so a guild's script cannot read what the bot's own JavaScript wrote", async () => {
    const { client } = tenantSetup()
    for (const name of ["$getDB", "$getDataBase", "$getRecords"])
      expect(() => compile(name, client.registry, client.compileOptions)).toThrow(/sandbox/)
  })

  test("$wipeDB is refused, so the bot's own data in the guild stays", async () => {
    const { db, exec, client } = tenantSetup()
    await db.set("member", "lvl", "u1", 3, "g1")
    for (const name of ["$wipeDB", "$clearDB", "$deleteDB"])
      expect(() => compile(name, client.registry, client.compileOptions)).toThrow(/sandbox/)
    expect(await exec("$getMemberVar[lvl]", "g1")).toBe("3")
  })

  test("cooldowns are per tenant", async () => {
    const { exec } = tenantSetup()
    expect(await exec("$cooldown[daily;1d;wait]ok", "g1")).toBe("ok")
    expect(await exec("$cooldown[daily;1d;wait]ok", "g1")).toBe("wait")
    expect(await exec("$cooldown[daily;1d;wait]ok", "g2")).toBe("ok")
  })
})

describe("$dbTransaction on SQLite", () => {
  test("async code commits or rolls back as a whole, and writes from outside wait for it", async () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))
    const outside = sleep(2).then(() => db.set("global", "o", "", 1))
    let seen: unknown = "unset"
    await db.transaction(async () => {
      db.set("global", "a", "", 1)
      await sleep(10)
      seen = db.get("global", "o")
      db.set("global", "b", "", 2)
    })
    await outside
    expect(seen).toBe(null)
    expect([db.get("global", "a"), db.get("global", "b"), db.get("global", "o")]).toEqual([1, 2, 1])
    await fails(() =>
      db.transaction(async () => {
        db.set("global", "c", "", 1)
        await sleep(5)
        db.set("global", "d", "", 1)
        throw new Error("no")
      }),
    ).toThrow("no")
    expect([db.get("global", "c"), db.get("global", "d")]).toEqual([null, null])
    expect(db.increment("user", "n", "a")).toBe(1)
  })

  test("$dbTransaction with asynchronous functions runs, and stops at the run's time limit", async () => {
    const ext = defeatDB({ path: ":memory:" })
    opened.push(ext.db)
    const client = new DefeatClient({
      token: "t",
      extensions: [ext],
      sandbox: true,
      timeout: 100,
      functions: [defineFunction({ name: "$hang", run: () => new Promise<void>(() => {}) })],
    })
    const message = { ...MSG, guild_id: "g1" }
    const exec = (code: string) =>
      client.runScript(compile(code, client.registry, client.compileOptions), {
        client,
        container: new Container(),
        message,
        event: message,
        args: [],
      })
    expect(await exec("$dbTransaction[$setVar[a;x;1]$wait[5ms]$setVar[b;x;2]]$getVar[b;x]")).toBe("2")
    await fails(() => exec("$dbTransaction[$setVar[c;x;1]$hang]")).toThrow(/time limit/)
    expect(await exec("$getVar[a;x]|$getVar[c;x;none]")).toBe("1|none")
    client.destroy()
  })

  test("events of a committed transaction fire once, a rolled back one fires none", async () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    const events: string[] = []
    db.listeners.add((e, d) => events.push(`${e}:${d.name}`))
    db.transaction(() => {
      db.set("global", "a", "", 1)
      db.set("global", "a", "", 2)
    })
    expect(() =>
      db.transaction(() => {
        db.set("global", "b", "", 1)
        throw new Error("no")
      }),
    ).toThrow("no")
    expect(events).toEqual(["variableCreate:a", "variableUpdate:a"])
    expect(await db.get("global", "b")).toBe(null)
  })
})

describe("transactions: what outlives them", () => {
  test("SQL: code a transaction started uses the pool once it is over, never the released connection", async () => {
    const log: string[] = []
    const handle = (name: string) => ({
      query: async (sql: string) => {
        log.push(`${name}: ${sql.split(" ").slice(0, 2).join(" ")}`)
        return { rows: [], count: 0 }
      },
    })
    const conn = { ...handle("conn"), release: () => log.push("released") }
    const pool = { ...handle("pool"), reserve: async () => conn, close: async () => {} }
    const backend = Object.assign(Object.create(SqlBackend.prototype), {
      tx: new AsyncLocalStorage(),
      connection: () => Promise.resolve(pool),
      mysql: true,
      savepoints: 0,
      upsertKv: "INSERT kv",
    }) as SqlBackend
    let late: Promise<unknown> | undefined
    await backend.transaction(async () => {
      await backend.kvDelete("a")
      late = new Promise((r) => setTimeout(r, 10)).then(() => backend.kvDelete("b"))
    })
    await late
    expect(log).toEqual([
      "conn: START TRANSACTION",
      "conn: DELETE FROM",
      "conn: COMMIT",
      "released",
      "pool: DELETE FROM",
    ])
  })

  test("a nested transaction that failed refuses writes from code it started; the outer one commits", async () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    const events: string[] = []
    db.listeners.add((e, d) => events.push(`${e}:${d.name}`))
    let fromInner: (() => unknown) | undefined
    db.transaction(() => {
      db.set("global", "a", "", 1)
      try {
        db.transaction(() => {
          db.set("global", "b", "", 1)
          fromInner = AsyncResource.bind(() => db.set("global", "c", "", 1))
          throw new Error("inner")
        })
      } catch {}
      expect(() => fromInner?.()).toThrow(/rolled back/)
      db.set("global", "d", "", 1)
    })
    expect([await db.get("global", "a"), await db.get("global", "b"), await db.get("global", "c")]).toEqual([
      1,
      null,
      null,
    ])
    expect(await db.get("global", "d")).toBe(1)
    expect(events).toEqual(["variableCreate:a", "variableCreate:d"])
  })
})

describe("sandbox: events and schedules", () => {
  test("change events carry the tenant whose code made the change", async () => {
    const ext = defeatDB({ path: ":memory:" })
    opened.push(ext.db)
    const client = new DefeatClient({ token: "t", extensions: [ext], sandbox: true })
    const seen: unknown[] = []
    ext.db.listeners.add((_e, _d, _o, tenant) => seen.push(tenant))
    const message = { ...MSG, guild_id: "g1" }
    await client.runScript(compile("$setUserVar[coins;1]", client.registry, client.compileOptions), {
      client,
      container: new Container(),
      message,
      event: message,
      args: [],
    })
    await ext.db.set("global", "x", "", 1)
    expect(seen).toEqual([{ guild: "g1" }, undefined])
    client.destroy()
  })

  test("a sandboxed script's schedule is stored where the client finds it after a restart", async () => {
    const ext = defeatDB({ path: ":memory:" })
    opened.push(ext.db)
    const client = new DefeatClient({ token: "t", extensions: [ext], sandbox: true })
    const message = { ...MSG, guild_id: "g1", channel_id: "123" }
    await client.runScript(compile("$schedule[later;1h;hi]", client.registry, client.compileOptions), {
      client,
      container: new Container(),
      message,
      event: message,
      args: [],
    })
    const keys = (await ext.db.store.list("schedule:")).map(([k]) => k)
    expect(keys).toEqual(["schedule:g1/later"])
    client.destroy()
  })
})

describe("second review", () => {
  const fakeSql = (hook?: (name: string, sql: string) => Promise<void> | void) => {
    const log: string[] = []
    const handle = (name: string) => ({
      query: async (sql: string) => {
        log.push(`${name}: ${sql.split(" ").slice(0, 2).join(" ")}`)
        await new Promise((r) => setTimeout(r, 1))
        await hook?.(name, sql)
        return { rows: [], count: 1 }
      },
    })
    const conn = { ...handle("conn"), release: () => log.push("released") }
    const pool = { ...handle("pool"), reserve: async () => conn, close: async () => {} }
    const backend = Object.assign(Object.create(SqlBackend.prototype), {
      tx: new AsyncLocalStorage(),
      connection: () => Promise.resolve(pool),
      mysql: false,
      savepoints: 0,
      upsertVar: "INSERT vars",
      upsertKv: "INSERT kv",
    }) as SqlBackend
    return { log, backend }
  }

  const sqlDB = async (hook?: (name: string, sql: string) => Promise<void> | void) => {
    const { log, backend } = fakeSql(hook)
    const db = new DefeatDB({ backend })
    opened.push(db)
    await db.sweep()
    log.length = 0
    const events: string[] = []
    db.listeners.add((e, d) => events.push(`${e}:${d.name}`))
    return { db, log, events }
  }

  test("SQL: a write in flight when its transaction rolls back is refused and fires no event", async () => {
    const { db, log, events } = await sqlDB()
    let late: unknown
    await fails(() =>
      db.transaction(async () => {
        late = Promise.resolve(db.set("global", "x", "", 1)).catch((e) => e)
        throw new Error("boom")
      }),
    ).toThrow("boom")
    expect(String(await late)).toContain("rolled back")
    await new Promise((r) => setTimeout(r, 10))
    expect(log.filter((l) => l.startsWith("pool:"))).toEqual([])
    expect(log.slice(log.indexOf("conn: ROLLBACK"))).toEqual(["conn: ROLLBACK", "released"])
    expect(events).toEqual([])
  })

  test("SQL: concurrent nested transactions on one connection take turns with their savepoints", async () => {
    const { db, log } = await sqlDB()
    await db.transaction(() =>
      Promise.all([db.bulkSet("custom", "a", [["1", 1]]), db.bulkSet("custom", "b", [["2", 2]])]),
    )
    expect(log.filter((l) => l.includes("SAVEPOINT"))).toEqual([
      "conn: SAVEPOINT s1",
      "conn: RELEASE SAVEPOINT",
      "conn: SAVEPOINT s2",
      "conn: RELEASE SAVEPOINT",
    ])
  })

  test("SQL: a write that arrives during COMMIT waits for it, and is refused if COMMIT fails", async () => {
    let failCommit = true
    const { db, log } = await sqlDB(async (_name, sql) => {
      if (sql === "COMMIT") {
        await new Promise((r) => setTimeout(r, 20))
        if (failCommit) throw new Error("serialization failure")
      }
    })
    let late: Promise<unknown> | undefined
    const write = () => {
      late = new Promise((r) => setTimeout(r, 5)).then(() => db.set("global", "x", "", 1)).catch((e) => e)
    }
    await fails(() => db.transaction(async () => write())).toThrow("serialization failure")
    expect(String(await late)).toContain("rolled back")
    expect(log.filter((l) => l.startsWith("pool:"))).toEqual([])

    failCommit = false
    log.length = 0
    await db.transaction(async () => write())
    expect(await late).toBeUndefined()
    expect(log.indexOf("conn: COMMIT")).toBeLessThan(log.findIndex((l) => l.startsWith("pool:")))
    expect(log.filter((l) => l.startsWith("conn:") && !l.includes("COMMIT") && !l.includes("START"))).toEqual([])
  })

  test("SQL: a nested transaction whose savepoint ended while it queued takes its turn on the next one out", async () => {
    const { db, log } = await sqlDB()
    await db.transaction(async () => {
      let late: Promise<unknown> = Promise.resolve()
      await db.transaction(async () => {
        void db.transaction(async () => {
          await new Promise((r) => setTimeout(r, 10))
          await db.set("global", "a", "", 1)
        })
        late = new Promise((r) => setTimeout(r, 5)).then(() => db.transaction(() => db.set("global", "b", "", 2)))
      })
      await Promise.all([late, db.transaction(() => db.set("global", "c", "", 3))])
    })
    const sp = log.filter((l) => l.includes("SAVEPOINT"))
    expect(sp).toEqual([
      "conn: SAVEPOINT s1",
      "conn: SAVEPOINT s2",
      "conn: RELEASE SAVEPOINT",
      "conn: RELEASE SAVEPOINT",
      "conn: SAVEPOINT s3",
      "conn: RELEASE SAVEPOINT",
      "conn: SAVEPOINT s4",
      "conn: RELEASE SAVEPOINT",
    ])
  })

  test("numbers stored as REAL (node:sqlite) match a value filter", () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    const driver = (db.backend as SqliteBackend).driver
    driver.exec("INSERT INTO vars VALUES ('custom', 'n', '', 'a', CAST(5 AS REAL), 0, 0)")
    db.set("custom", "n", "b", 5.5)
    expect((db.find({ value: "5" }) as unknown as unknown[]).length).toBe(1)
    expect((db.find({ value: "5.5" }) as unknown as unknown[]).length).toBe(1)
    expect(db.deleteWhere({ value: "5" })).toBe(1)
  })

  test("under sandbox, a change made by the bot's own code runs as its guild, or not at all", async () => {
    const ext = defeatDB({ path: ":memory:" })
    opened.push(ext.db)
    const seen: (Tenant | undefined)[] = []
    const client = new DefeatClient({
      token: "t",
      extensions: [ext],
      sandbox: true,
      commands: [{ type: "variableCreate", code: "$who" }],
      functions: [defineFunction({ name: "$who", run: () => void seen.push(currentTenant()) })],
    })
    await ext.setup?.(client)
    await ext.db.set("global", "motd", "", "hi")
    await ext.db.set("member", "lvl", "u1", 1, "g1")
    await new Promise((r) => setTimeout(r, 10))
    expect(seen).toEqual([{ guild: "g1" }])
    client.destroy()
  })

  test("bigints survive export and import, older backups import as they are", async () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    db.set("custom", "big", "1", 12345678901234567890n)
    db.kvSet("k", 2n ** 70n)
    const json = JSON.stringify(db.export())
    db.wipe()
    db.import(JSON.parse(json))
    expect(db.get("custom", "big", "1")).toBe(12345678901234567890n)
    expect(db.kvGet("k")).toBe(2n ** 70n)
    db.import({
      version: 1,
      vars: [{ type: "custom", name: "s", id: "1", guildId: "", value: "7", expires: 0 }],
      kv: [],
    })
    expect(db.get("custom", "s", "1")).toBe("7")
  })

  test("a sandbox tenant's key-value keys are always prefixed", () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    withTenant({ guild: "g1" }, () => {
      db.kvSet("x", 1)
      db.kvSet("tenant:g1:x", 2)
      expect(db.kvGet("x")).toBe(1)
      expect(db.kvList("")).toEqual([
        ["tenant:g1:x", 2],
        ["x", 1],
      ])
    })
    expect(db.kvGet("tenant:g1:x", false)).toBe(1)
    expect(db.kvGet("tenant:g1:tenant:g1:x", false)).toBe(2)
  })

  test("huge leaderboard limits and offsets do not throw", () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    db.set("user", "c", "a", 1)
    expect(db.leaderboard("user", "c", { limit: 1e21 })).toEqual([{ id: "a", value: 1, position: 1 }])
    expect(db.leaderboard("user", "c", { limit: 2 ** 63, offset: 2 ** 63 })).toEqual([])
  })

  test("deleting an expired value that was not swept yet deletes nothing and fires no event", async () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    const events: string[] = []
    db.listeners.add((e) => events.push(e))
    db.set("global", "x", "", 1, "", 1)
    events.length = 0
    await new Promise((r) => setTimeout(r, 5))
    expect(db.delete("global", "x")).toBe(false)
    expect(events).toEqual([])
  })

  test("fractional TTLs store whole-millisecond expiry times", () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    const backend = db.backend as SqliteBackend
    db.set("global", "a", "", 1, "", 1000.4)
    db.set("global", "b", "", 1)
    db.expire("global", "b", "", 1000.6)
    db.kvSet("k", 1, 1000.5)
    db.import({
      version: 1,
      vars: [{ type: "global", name: "c", id: "", guildId: "", value: 1, expires: 9e12 + 0.5 }],
      kv: [],
    })
    for (const name of ["a", "b", "c"])
      expect(Number.isInteger(backend.row(["global", name, "", ""], 0)?.expires)).toBe(true)
    expect(Number.isInteger(backend.kvGet("k", 0)?.expires)).toBe(true)
  })
})

describe("tenant keys and expired kv", () => {
  test("deleting an expired kv entry reports nothing deleted", async () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    db.kvSet("k", "v", 1)
    await new Promise((r) => setTimeout(r, 20))
    expect(db.kvDelete("k")).toBe(false)
    db.kvSet("k2", "v")
    expect(db.kvDelete("k2")).toBe(true)
  })

  test("each DM is a tenant of its own, keyed like DefeatScript's tenant store", () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    withTenant({ guild: undefined, dm: "c1" } as never, () => db.kvSet("x", 1))
    withTenant({ guild: undefined, dm: "c2" } as never, () => expect(db.kvGet("x")).toBeUndefined())
    expect(db.kvGet("tenant:dm-c1:x", false)).toBe(1)
  })
})

describe("third review", () => {
  const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

  const fake = async (mysql = false) => {
    const log: string[] = []
    const handle = (name: string) => ({
      query: async (sql: string, params?: unknown[]) => {
        const named = typeof params?.[1] === "string" && /^(INSERT vars|SELECT \*)/.test(sql) ? ` ${params[1]}` : ""
        log.push(`${name}: ${sql.split(" ").slice(0, 2).join(" ")}${named}`)
        await sleep(1)
        return { rows: [], count: 1 }
      },
    })
    const conn = { ...handle("conn"), release: () => log.push("released") }
    const pool = { ...handle("pool"), reserve: async () => conn, close: async () => {} }
    const backend = Object.assign(Object.create(SqlBackend.prototype), {
      tx: new AsyncLocalStorage(),
      connection: () => Promise.resolve(pool),
      mysql,
      savepoints: 0,
      upsertVar: "INSERT vars",
      upsertKv: "INSERT kv",
    }) as SqlBackend
    const db = new DefeatDB({ backend })
    opened.push(db)
    await db.sweep()
    log.length = 0
    const events: string[] = []
    db.listeners.add((e, d) => events.push(`${e}:${d.name}`))
    return { db, log, events, backend }
  }

  const fakeMongo = (transactions: boolean) => {
    const cursor = { sort: () => cursor, skip: () => cursor, limit: () => cursor, toArray: async () => [] }
    const collection = new Proxy(
      {},
      {
        get: (_t, key) =>
          key === "find" ? () => cursor : async () => (key === "findOne" ? null : { deletedCount: 0, matchedCount: 0 }),
      },
    )
    const session = {
      startTransaction: () => {},
      commitTransaction: async () => {},
      abortTransaction: async () => {},
      endSession: async () => {},
    }
    const backend = Object.assign(Object.create(MongoBackend.prototype), {
      transactions,
      tx: new AsyncLocalStorage(),
      connection: () =>
        Promise.resolve({
          client: { startSession: () => session, close: async () => {} },
          vars: collection,
          kv: collection,
        }),
    }) as MongoBackend
    const db = new DefeatDB({ backend })
    opened.push(db)
    const events: string[] = []
    db.listeners.add((e, d) => events.push(`${e}:${d.name}`))
    return { db, events }
  }

  test("SQL: a nested transaction still running when the outer one rolls back writes nothing more", async () => {
    const { db, log } = await fake()
    let inner: Promise<unknown> = Promise.resolve()
    await fails(() =>
      db.transaction(() => {
        inner = Promise.resolve(
          db.transaction(async () => {
            await sleep(10)
            await db.set("global", "ghost", "", 1)
          }),
        ).then(
          () => "ok",
          (e) => e,
        )
        const failFast = sleep(3).then(() => {
          throw new Error("fail fast")
        })
        return Promise.all([inner, failFast])
      }),
    ).toThrow("fail fast")
    expect(String(await inner)).toContain("rolled back")
    await sleep(10)
    expect(log.slice(log.indexOf("conn: ROLLBACK"))).toEqual(["conn: ROLLBACK", "released"])
    expect(log.filter((l) => l.includes("ghost"))).toEqual([])
  })

  test("SQL: a nested transaction that was not awaited finishes before the outer one commits", async () => {
    const { db, log, events } = await fake()
    let inner: Promise<unknown> = Promise.resolve()
    await db.transaction(async () => {
      inner = Promise.resolve(
        db.transaction(async () => {
          await sleep(10)
          await db.set("global", "a", "", 1)
        }),
      )
      await db.set("global", "o", "", 1)
    })
    await inner
    await sleep(10)
    expect(log.filter((l) => !l.startsWith("conn: SELECT"))).toEqual([
      "conn: START TRANSACTION",
      "conn: SAVEPOINT s1",
      "conn: INSERT vars a",
      "conn: RELEASE SAVEPOINT",
      "conn: INSERT vars o",
      "conn: COMMIT",
      "released",
    ])
    expect(events).toEqual(["variableCreate:a", "variableCreate:o"])
  })

  test("SQL: a write of the outer transaction waits for a nested one, so its rollback cannot take it", async () => {
    const { db, log, events } = await fake()
    await db.transaction(async () => {
      const [inner, outer] = await Promise.allSettled([
        db.transaction(async () => {
          await sleep(5)
          throw new Error("inner")
        }),
        db.set("global", "outer", "", 1),
      ])
      expect(inner.status).toBe("rejected")
      expect(outer.status).toBe("fulfilled")
    })
    expect(log.indexOf("conn: INSERT vars outer")).toBeGreaterThan(log.indexOf("conn: ROLLBACK TO"))
    expect(log.indexOf("conn: INSERT vars outer")).toBeLessThan(log.indexOf("conn: COMMIT"))
    expect(events).toEqual(["variableCreate:outer"])
  })

  test("SQL: a failed nested transaction drops only its own events", async () => {
    const { db, events } = await fake()
    await db.transaction(async () => {
      await Promise.allSettled([
        db.transaction(() => db.set("global", "a", "", 1)),
        db.transaction(async () => {
          await db.set("global", "b", "", 1)
          throw new Error("inner")
        }),
      ])
      await db.set("global", "c", "", 1)
    })
    expect(events).toEqual(["variableCreate:a", "variableCreate:c"])
  })

  test("SQL: nested transactions that wait for each other fail instead of hanging", async () => {
    for (const mysql of [false, true]) {
      const { db, log, backend } = await fake(mysql)
      backend.deadlockTimeout = 30
      await fails(() =>
        db.transaction(async () => {
          const job = (async () => {
            await sleep(5)
            if (mysql) await db.increment("global", "n")
            else await db.transaction(() => db.set("global", "x", "", 1))
          })()
          await db.transaction(async () => {
            await job
          })
        }),
      ).toThrow(/Gave up waiting/)
      expect(log.at(-1)).toBe("released")
      expect(log).toContain("conn: ROLLBACK")
    }
  })

  test("MongoDB without transactions: a failed transaction's writes stay, and so do their events", async () => {
    const { db, events } = fakeMongo(false)
    let later: (() => unknown) | undefined
    await fails(() =>
      db.transaction(async () => {
        await db.set("global", "a", "", 1)
        later = AsyncResource.bind(() => db.set("global", "b", "", 1))
        throw new Error("x")
      }),
    ).toThrow("x")
    await later?.()
    expect(events).toEqual(["variableCreate:a", "variableCreate:b"])
  })

  test("MongoDB: a failed nested transaction is part of the outer one, its writes and events included", async () => {
    const { db, events } = fakeMongo(true)
    await db.transaction(async () => {
      let later: (() => unknown) | undefined
      await fails(() =>
        db.transaction(async () => {
          await db.set("global", "a", "", 1)
          later = AsyncResource.bind(() => db.set("global", "b", "", 1))
          throw new Error("inner")
        }),
      ).toThrow("inner")
      await later?.()
    })
    expect(events).toEqual(["variableCreate:a", "variableCreate:b"])
  })

  test("a value filter matches numbers JS prints differently from SQLite", () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    const values = [1 / 3, 1e21, 1.5e-7, -0.1, 5]
    for (const [i, v] of values.entries()) db.set("custom", "n", String(i), v)
    db.set("custom", "s", "1", "1e+21")
    for (const v of values) expect((db.find({ value: String(v), name: "n" }) as unknown as unknown[]).length).toBe(1)
    expect((db.find({ value: "1e+21" }) as unknown as unknown[]).length).toBe(2)
    expect((db.find({ value: "abc" }) as unknown as unknown[]).length).toBe(0)
    expect(db.deleteWhere({ value: String(1 / 3) })).toBe(1)
  })

  test("$bulkSetVar refuses global variables, which have no IDs", async () => {
    const ext = defeatDB({ path: ":memory:" })
    opened.push(ext.db)
    const client = new DefeatClient({ token: "t", extensions: [ext] })
    const exec = (code: string) =>
      run(compile(code, client.registry), { data: { client, container: new Container(), message: MSG, args: [] } })
    await fails(() => exec('$bulkSetVar[global;x;{"a":1}]')).toThrow(/global variables have none/)
    expect(await exec("$getGlobalVar[x;none]")).toBe("none")
  })

  test("a listener that throws is reported; the write stands and the other events still fire", () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    const errors: unknown[] = []
    const seen: string[] = []
    db.onError = (e) => errors.push(e)
    db.listeners.add(() => {
      throw new Error("listener")
    })
    db.listeners.add((_e, d) => seen.push(d.name))
    expect(
      db.transaction(() => {
        db.set("global", "a", "", 1)
        db.set("global", "b", "", 1)
        return 7
      }),
    ).toBe(7)
    db.set("global", "c", "", 1)
    expect(seen).toEqual(["a", "b", "c"])
    expect(errors.map(String)).toEqual(["Error: listener", "Error: listener", "Error: listener"])
    expect(db.get("global", "c")).toBe(1)
  })

  test("TTLs too long to store are clamped to a time every database keeps exactly", () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    const backend = db.backend as SqliteBackend
    db.set("global", "a", "", 1, "", 1e300)
    db.set("global", "b", "", 1)
    db.expire("global", "b", "", Number.POSITIVE_INFINITY)
    db.kvSet("k", 1, 1e300)
    db.import({
      version: 1,
      vars: [{ type: "global", name: "c", id: "", guildId: "", value: 1, expires: 1e300 }],
      kv: [],
    })
    for (const name of ["a", "b", "c"])
      expect(Number.isSafeInteger(backend.row(["global", name, "", ""], 0)?.expires)).toBe(true)
    expect(Number.isSafeInteger(backend.kvGet("k", 0)?.expires)).toBe(true)
    expect(db.get("global", "a")).toBe(1)
  })

  describe("sandbox store quota", () => {
    const quotaSetup = async (tenantLimits: { storeKeys?: number; storeBytes?: number }) => {
      const ext = defeatDB({ path: ":memory:" })
      opened.push(ext.db)
      const client = new DefeatClient({ token: "t", extensions: [ext], sandbox: true, tenantLimits })
      await ext.setup?.(client)
      const exec = (code: string, guild: string) => {
        const message = { ...MSG, guild_id: guild, channel_id: `c-${guild}` }
        return client.runScript(compile(code, client.registry, client.compileOptions), {
          client,
          container: new Container(),
          message,
          event: message,
          args: [],
        })
      }
      return { db: ext.db, client, exec }
    }

    test("variables of a guild stay within its key limit", async () => {
      const { exec, client } = await quotaSetup({ storeKeys: 3 })
      await exec("$setUserVar[a;1]$setVar[b;x;1]$setGuildVar[g;1]", "g1")
      await fails(() => exec("$setGlobalVar[c;1]", "g1")).toThrow(/sandbox quota/)
      await fails(() => exec("$incrementVar[user;n]", "g1")).toThrow(/sandbox quota/)
      expect(await exec("$setUserVar[a;2]$getUserVar[a]", "g1")).toBe("2")
      expect(await exec("$setGlobalVar[c;1]$getGlobalVar[c]", "g2")).toBe("1")
      expect(await exec("$deleteVar[b;x]$setGlobalVar[c;1]$getGlobalVar[c]", "g1")).toBe("true1")
      client.destroy()
    })

    test("a value too large for the byte limit is refused", async () => {
      const { exec, client } = await quotaSetup({ storeBytes: 100 })
      await exec("$setUserVar[a;short]", "g1")
      await fails(() => exec(`$setUserVar[b;${"x".repeat(200)}]`, "g1")).toThrow(/sandbox quota/)
      expect(await exec("$getUserVar[b;;none]", "g1")).toBe("none")
      client.destroy()
    })

    test("concurrent writes on an async backend cannot all pass", async () => {
      const sqlite = new DefeatDB({ path: ":memory:" })
      opened.push(sqlite)
      const slow = new Proxy(sqlite.backend, {
        get(target, key, receiver) {
          const v = Reflect.get(target, key, receiver)
          if (typeof v !== "function" || key === "transaction") return v
          return (...args: unknown[]) =>
            new Promise((r) => setTimeout(() => r(v.apply(target, args)), Math.random() * 5))
        },
      }) as SqliteBackend
      const db = new DefeatDB({ backend: slow })
      opened.push(db)
      db.limits = { storeKeys: 3, storeBytes: Number.POSITIVE_INFINITY }
      const results = await withTenant({ guild: "g1" }, () =>
        Promise.allSettled(Array.from({ length: 6 }, (_, i) => db.set("custom", "k", String(i), i))),
      )
      expect(results.filter((r) => r.status === "fulfilled")).toHaveLength(3)
      expect((await db.find()).length).toBe(3)
    })
  })
})

describe("fourth review", () => {
  test("overrides lists exactly the core functions the extension replaces", () => {
    const ext = defeatDB({ path: ":memory:" })
    opened.push(ext.db)
    const core = new DefeatClient({ token: "t" }).registry
    const names = (ext.functions ?? []).flatMap((f) => ("functions" in f ? f.functions : [f])).map((f) => f.name)
    const overrides = (ext as { overrides?: string[] }).overrides ?? []
    expect([...overrides].sort()).toEqual(names.filter((n) => core.get(n)).sort())
    expect(overrides).toContain("$setUserVar")
  })

  test("a write reads the old value only when a command listens for variable events", async () => {
    const reads = async (commands: Command[]) => {
      const ext = defeatDB({ path: ":memory:" })
      opened.push(ext.db)
      const backend = ext.db.backend as SqliteBackend
      const row = backend.row.bind(backend)
      let n = 0
      backend.row = (...a) => {
        n++
        return row(...a)
      }
      await ext.setup?.(new DefeatClient({ token: "t", extensions: [ext], commands }))
      ext.db.set("user", "x", "u", 1)
      ext.db.delete("user", "x", "u")
      return n
    }
    expect(await reads([])).toBe(0)
    expect(await reads([{ type: "variableDelete", code: "" }])).toBe(2)
  })

  test("a delete that removed nothing fires no event", () => {
    const db = new DefeatDB({ path: ":memory:" })
    opened.push(db)
    const events: string[] = []
    db.listeners.add((e) => events.push(e))
    db.set("global", "x", "", 1)
    events.length = 0
    const backend = db.backend as SqliteBackend
    const remove = backend.remove.bind(backend)
    backend.remove = (key, now) => {
      remove(key, now)
      return remove(key, now)
    }
    expect(db.delete("global", "x")).toBe(false)
    expect(events).toEqual([])
  })

  test("the store is plain key-value: var: keys are not variables", () => {
    const db = new DefeatDB({ path: ":memory:", variables: { coins: 100 } })
    opened.push(db)
    expect(db.store.get("var:user:u1:coins")).toBeUndefined()
    db.store.set("var:user:u1:coins", 5)
    expect(db.get("user", "coins", "u1")).toBe(100)
    expect(db.store.list("var:")).toEqual([["var:user:u1:coins", 5]])
  })

  test("the TTL sweep finds expired rows through an index on expires", () => {
    const driver = new Database(":memory:", { strict: true })
    const swept: string[] = []
    const prepare = driver.prepare.bind(driver)
    const backend = new SqliteBackend(
      Object.assign(driver, {
        prepare: (sql: string) => {
          if (sql.startsWith("DELETE")) swept.push(sql)
          return prepare(sql)
        },
      }) as never,
    )
    backend.sweep(Date.now())
    expect(swept).toHaveLength(2)
    for (const sql of swept) {
      const plan = prepare(`EXPLAIN QUERY PLAN ${sql}`).all(1) as { detail: string }[]
      expect(plan.map((p) => p.detail).join(" ")).toMatch(/USING (COVERING )?INDEX (vars|kv)_expires/)
    }
    backend.close()
  })

  test("MySQL: a name, ID or key longer than its column is refused before anything is written", async () => {
    const log: string[] = []
    const pool = {
      query: async (sql: string) => {
        log.push(sql)
        return { rows: [], count: 1 }
      },
      reserve: async () => ({ ...pool, release: () => {} }),
      close: async () => {},
    }
    const backend = Object.assign(Object.create(SqlBackend.prototype), {
      tx: new AsyncLocalStorage(),
      connection: () => Promise.resolve(pool),
      mysql: true,
      savepoints: 0,
      upsertVar: "INSERT vars",
      upsertKv: "INSERT kv",
    }) as SqlBackend
    const row = (name: string, id = "1") => ({
      type: "custom" as const,
      name,
      guild: "",
      id,
      value: 1,
      kind: 0,
      expires: 0,
    })
    await fails(() => backend.put(row("n".repeat(256)))).toThrow(/name of at most 255/)
    await fails(() => backend.increment(["custom", "n", "", "i".repeat(256)], 1, 1, 0)).toThrow(/id of at most 255/)
    await fails(() => backend.kvPut({ key: "k".repeat(513), value: 1, kind: 0, expires: 0 })).toThrow(/at most 512/)
    expect(log).toEqual([])
    await backend.put(row("\u{1F600}".repeat(255)))
    expect(log).toEqual(["INSERT vars"])
  })

  test("Redis: a wipe is one atomic script", async () => {
    const sent: string[][] = []
    const backend = Object.assign(new RedisBackend("redis://127.0.0.1:1") as never, {
      connection: () =>
        Promise.resolve({
          send: async (args: string[]) => {
            sent.push(args)
            return 0
          },
          close: async () => {},
        }),
    }) as RedisBackend
    await backend.wipe()
    expect(sent.map((a) => a[0])).toEqual(["EVAL"])
    expect(sent[0]?.at(-1)).toBe("defeatdb:*")
    await backend.close()
  })

  test("libSQL: a database that cannot be opened at startup is opened by a later call", async () => {
    const dir = join(mkdtempSync(join(tmpdir(), "defeatdb-late-")), "later")
    const db = new DefeatDB({ url: `file:${join(dir, "test.db").replaceAll("\\", "/")}` })
    opened.push(db)
    await fails(() => db.set("global", "a", "", 1)).toThrow()
    mkdirSync(dir)
    setSystemTime(new Date(Date.now() + 60_000))
    try {
      await db.set("global", "a", "", 1)
    } finally {
      setSystemTime()
    }
    expect(await db.get("global", "a")).toBe(1)
  })
})

describe("fifth review", () => {
  const libsql = () => {
    const db = new DefeatDB({
      url: `file:${join(mkdtempSync(join(tmpdir(), "defeatdb-busy-")), "test.db").replaceAll("\\", "/")}`,
    })
    opened.push(db)
    return db
  }
  const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

  test("libSQL: writes and transactions that meet an open transaction wait for it instead of failing busy", async () => {
    const db = libsql()
    const slow = (name: string) =>
      db.transaction(async () => {
        await db.set("global", name, "", 1)
        await sleep(20)
      })
    await Promise.all([
      slow("a"),
      slow("b"),
      sleep(5).then(() => db.set("global", "c", "", 1)),
      ...Array.from({ length: 5 }, () => db.increment("global", "n")),
    ])
    expect(await Promise.all(["a", "b", "c", "n"].map((n) => db.get("global", n)))).toEqual([1, 1, 1, 5])
  })

  test("a write refused because its transaction rolled back gives back the quota it reserved", async () => {
    const sqlite = new DefeatDB({ path: ":memory:" })
    opened.push(sqlite)
    const slow = new Proxy(sqlite.backend, {
      get(target, key, receiver) {
        const v = Reflect.get(target, key, receiver)
        if (key !== "find") return v
        return (...args: unknown[]) => sleep(20).then(() => v.apply(target, args))
      },
    }) as SqliteBackend
    const db = new DefeatDB({ backend: slow })
    opened.push(db)
    db.limits = { storeKeys: 1, storeBytes: Number.POSITIVE_INFINITY }
    let pending: unknown
    await withTenant({ guild: "g1" }, async () => {
      await fails(() =>
        db.transaction(() => {
          pending = Promise.resolve(db.set("custom", "a", "1", 1)).catch((e: Error) => e.message)
          throw new Error("no")
        }),
      ).toThrow("no")
      expect(await pending).toMatch(/rolled back/)
      await db.set("custom", "b", "1", 1)
    })
    expect(await db.get("custom", "b", "1", "@tenant:g1")).toBe(1)
  })

  test("under sandbox, searches reach in the guild's partition only what the guild's functions can", async () => {
    const ext = defeatDB({ path: ":memory:" })
    opened.push(ext.db)
    const seen: string[] = []
    const client = new DefeatClient({
      token: "t",
      extensions: [ext],
      sandbox: true,
      commands: [{ type: "variableCreate", code: "$seen[$data[name]]" }],
      functions: [defineFunction({ name: "$seen", args: [arg.string()], run: (_c, n) => void seen.push(n) })],
    })
    await ext.setup?.(client)
    const exec = (code: string) => {
      const message = { ...MSG, guild_id: "g1" }
      return client.runScript(compile(code, client.registry, client.compileOptions), {
        client,
        container: new Container(),
        message,
        event: message,
        args: [],
      })
    }
    await ext.db.set("custom", "secret", "x", "hunter2", "g1")
    await ext.db.set("member", "lvl", "u1", 3, "g1")
    await exec("$setUserVar[coins;1]")
    const names = async (code: string) =>
      (JSON.parse((await exec(code)) as string) as { name: string }[]).map((r) => r.name)
    expect(await names("$searchDB")).toEqual(["coins", "lvl"])
    expect(await names("$searchDB[;;;;g1]")).toEqual(["lvl"])
    expect(await exec("$deleteRecords[%]")).toBe("2")
    expect(await ext.db.get("custom", "secret", "x", "g1")).toBe("hunter2")
    await sleep(10)
    expect(seen).toEqual(["lvl", "coins"])
    client.destroy()
  })

  test("Deno KV: a backup with a record too large for it is refused before the wipe", async () => {
    const db = new DefeatDB({ url: `denokv:${join(mkdtempSync(join(tmpdir(), "defeatdb-kvimport-")), "test.kv")}` })
    opened.push(db)
    await db.set("global", "keep", "", 1)
    const record = (value: string, name = "big") => ({
      type: "custom",
      name,
      id: "1",
      guildId: "",
      value,
      expires: 0,
    })
    await fails(() => db.import({ version: 1, vars: [record("x".repeat(70_000))], kv: [] } as never, true)).toThrow(
      /64 KiB/,
    )
    await fails(() => db.import({ version: 1, vars: [record("x", "n".repeat(3_000))], kv: [] } as never, true)).toThrow(
      /2048 bytes/,
    )
    await fails(() =>
      db.import({ version: 1, vars: [], kv: [{ key: "k", value: "€".repeat(40_000), expires: 0 }] } as never, true),
    ).toThrow(/64 KiB/)
    expect(await db.get("global", "keep")).toBe(1)
    expect(await db.import({ version: 1, vars: [record("x".repeat(60_000))], kv: [] } as never, true)).toBe(1)
    expect(await db.get("global", "keep")).toBeNull()
  })

  describe("$dbTransaction under sandbox", () => {
    const sandboxed = () => {
      const ext = defeatDB({ path: ":memory:" })
      opened.push(ext.db)
      const client = new DefeatClient({
        token: "t",
        extensions: [ext],
        sandbox: true,
        functions: [defineFunction({ name: "$hang", run: () => new Promise<void>(() => {}) })],
      })
      const exec = (code: string, guild = "g1") => {
        const message = { ...MSG, guild_id: guild, channel_id: `c-${guild}` }
        return client.runScript(compile(code, client.registry, client.compileOptions), {
          client,
          container: new Container(),
          message,
          event: message,
          args: [],
        })
      }
      return { client, exec }
    }

    test("a server runs one transaction at a time, nested ones included in it", async () => {
      const { client, exec } = sandboxed()
      const first = exec("$dbTransaction[$setVar[a;x;1]$wait[50ms]$dbTransaction[$setVar[b;x;1]]]")
      await sleep(10)
      await fails(() => exec("$dbTransaction[$setVar[c;x;1]]")).toThrow(/one at a time/)
      expect(await exec("$dbTransaction[$setVar[d;x;1]]$getVar[d;x]", "g2")).toBe("1")
      await first
      expect(await exec("$dbTransaction[$setVar[c;x;1]]$getVar[a;x]|$getVar[b;x]|$getVar[c;x]")).toBe("1|1|1")
      client.destroy()
    })

    test("a transaction stops after 5 seconds and rolls back", async () => {
      const { client, exec } = sandboxed()
      const start = performance.now()
      await fails(() => exec("$dbTransaction[$setVar[a;x;1]$hang]")).toThrow(/time limit of 5000 ms/)
      expect(performance.now() - start).toBeLessThan(6_000)
      expect(await exec("$dbTransaction[$setVar[b;x;1]]$getVar[a;x;none]|$getVar[b;x]")).toBe("none|1")
      client.destroy()
    }, 10_000)
  })

  test("$data and $oldData read only the change's own fields", async () => {
    const ext = defeatDB({ path: ":memory:" })
    opened.push(ext.db)
    const client = new DefeatClient({ token: "t", extensions: [ext] })
    const event = { type: "user", name: "a", id: "u1", guildId: "", value: 1 }
    const out = await run(
      compile("$data[constructor]|$data[__proto__]|$oldData[toString]|$data[name]", client.registry),
      {
        data: { client, container: new Container(), message: MSG, args: [], event, old: event },
      },
    )
    expect(out).toBe("|||a")
  })
})

<p align="center">
  <img src=".github/icon.svg" alt="DefeatDB" width="128" height="128">
</p>

<h1 align="center">@bydefeat/defeat.db</h1>

<p align="center">
  The official database extension for <a href="https://github.com/bydefeat/DefeatScript">DefeatScript</a>.
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/@bydefeat/defeat.db"><img alt="npm version" src="https://img.shields.io/npm/v/%40bydefeat%2Fdefeat.db?style=for-the-badge&labelColor=18181b&color=00a650&logo=npm&label=npm"></a>
  <a href="LICENSE"><img alt="License" src="https://img.shields.io/github/license/bydefeat/DefeatDB?style=for-the-badge&labelColor=18181b&color=71717a"></a>
  <a href="https://discord.defeat.vn"><img alt="Discord" src="https://img.shields.io/badge/Discord-Join%20us-5865F2?style=for-the-badge&labelColor=18181b&logo=discord&logoColor=white"></a>
</p>

<p align="center">
  <a href="https://docs.defeat.vn/defeat-db">Documentation</a> ·
  <a href="https://www.npmjs.com/package/@bydefeat/defeat.db">npm</a> ·
  <a href="CHANGELOG.md">Changelog</a>
</p>

- Native SQLite: `bun:sqlite` on Bun, `node:sqlite` on Node 22.13+ and Deno 2. No ORM, no extra dependencies.
- PostgreSQL, MySQL, MariaDB, libSQL/Turso, MongoDB, Redis and Deno KV with the same functions, chosen by a URL.
- Typed values: numbers stay numbers, `"007"` stays a string, objects and arrays are stored as JSON, bigints survive.
- Declared variables with types and defaults, validated when `defeatDB()` is called.
- Atomic `$incrementVar` (one atomic write on every database, safe across processes), TTL/expiry, transactions, bulk writes.
- Leaderboards, pages and ranks answered by an index ordered by value (a sorted set on Redis), never by sorting the table.
- Persistent storage for core's cooldowns and schedules, JSON backup/restore, `variableCreate`/`variableUpdate`/`variableDelete` events.

## Install

```sh
bun add @bydefeat/defeatscript @bydefeat/defeat.db
```

## Usage

```ts
import { DefeatClient } from "@bydefeat/defeatscript"
import { defeatDB } from "@bydefeat/defeat.db"

const db = defeatDB({
  path: "data/bot.sqlite",
  variables: {
    coins: 0,
    premium: false,
    profile: { type: "json", default: { bio: "" } },
    joined: { type: "number", default: () => Date.now() },
  },
})

const client = new DefeatClient({
  token: process.env.TOKEN!,
  prefixes: ["!"],
  extensions: [db],
  commands: [
    { name: "daily", code: "$userCooldown[$authorID;1d;Come back in $get[cooldown]ms]You now have $incrementVar[user;coins;100] coins" },
    { name: "top", code: "$userLeaderboard[coins;desc;10;$default[$message[0];1]]" },
    { type: "variableUpdate", code: "$log[$newData[name]: $oldData[value] -> $newData[value]]" },
  ],
})
await client.login()
```

`db.db` is the JavaScript API (`get`, `set`, `increment`, `expire`, `leaderboard`, `rank`, `find`, `bulkSet`, `transaction`, `export`, `import`, ...). On SQLite every method returns its result directly; on the other databases it returns a Promise. `await` works for both.

### Options

| Option | Meaning |
| --- | --- |
| `path` | SQLite file, default `defeatdb.sqlite`. `:memory:` works. |
| `database` | Any synchronous driver with `exec(sql)`, `prepare(sql) → { get, all, run }` and `close()` (the `bun:sqlite` / `node:sqlite` shape). |
| `url` | `postgres://`, `mysql://`, `mariadb://`, `libsql://`, `file:`, `mongodb://`, `redis://` or `denokv:` connection string, see below. |
| `backend` | Your own object implementing the exported `Backend` interface. |
| `variables` | `name: default` (type inferred: number, bool, otherwise any) or `name: { type, default }`. Types: `number`, `string`, `bool`, `json`, `any`. `default` may be a function. Values written to a declared variable are coerced (`"5"` → `5`) or rejected. |

DefeatDB provides the client's `store` (unless you pass `store` yourself), so anything in core that uses the store, such as cooldowns or scheduled tasks, is persisted too. The store is plain key-value: a `var:` key there is a key like any other, not a variable. DefeatDB's `$setUserVar`, `$getUserVar`, `$deleteUserVar` and the same for Guild and Global replace the core functions of those names, and the extension lists them in its `overrides`. Cooldowns are core's.

The events `variableCreate`, `variableUpdate` and `variableDelete` are normal command types: put them in `commands` or your commands folder. JavaScript can fire them too with `client.emit(type, { event, old })`. While a command listens for them, writes to the same variable from one process are made one after another, so two commands creating it at once fire one `variableCreate` and one `variableUpdate`. Several processes on one database are not ordered with each other.

### Variable types

`user`, `member` (per guild), `channel` (per guild), `role` (per guild), `guild`, `message`, `global`, `custom` (`$setVar`). Omitted IDs come from the current message or event.

## Functions

Arguments in `?` are optional. `sort` is `asc` or `desc` (default `desc`).

### Variables

| Function | |
| --- | --- |
| `$setUserVar[name;value;user?]` `$getUserVar[name;user?;default?]` `$deleteUserVar[name;user?]` | |
| `$setGuildVar[name;value;guild?]` `$getGuildVar[name;guild?;default?]` `$deleteGuildVar[name;guild?]` | |
| `$setGlobalVar[name;value]` `$getGlobalVar[name;default?]` `$deleteGlobalVar[name]` | |
| `$setServerVar[name;value;guild?]` `$getServerVar[name;guild?;default?]` `$deleteServerVar[name;guild?]` | same rows as the guild functions |
| `$setMemberVar[name;value;member?;guild?]` `$getMemberVar[name;member?;guild?;default?]` `$deleteMemberVar[name;member?;guild?]` | |
| `$setChannelVar[name;value;channel?]` `$getChannelVar[name;channel?;default?]` `$deleteChannelVar[name;channel?]` | |
| `$setRoleVar[name;value;role]` `$getRoleVar[name;role;default?]` `$deleteRoleVar[name;role]` | |
| `$setMessageVar[name;value;message?]` `$getMessageVar[name;message?;default?]` `$deleteMessageVar[name;message?]` | |
| `$setVar[name;id;value]` `$getVar[name;id;default?]` `$deleteVar[name;id]` | free-form IDs |
| `$hasVar[type;name;id?;guild?]` | true if a live value exists |
| `$incrementVar[type;name;amount?;id?;guild?]` | atomic add (default 1, negative to subtract), returns the new value |
| `$expireVar[type;name;duration;id?;guild?]` | set a TTL (`30s`, `1h30m`, ms; `0` removes it) |
| `$getVarExpiry[type;name;id?;guild?]` | ms left, `0` if none |
| `$bulkSetVar[type;name;json;guild?]` | `{"id": value, ...}` in one transaction, returns the count. Not for `global`, which has no IDs |

### Leaderboards

| Function | |
| --- | --- |
| `$userLeaderboard[name;sort?;max?;page?;separator?;envValue?;envPosition?;code?]` | rows `1. name ~ value`; with `code`, each row sets `$env[row;id]`, `$env[row;value]`, `$env[row;label]` and `$get[position]` (rename with envValue/envPosition) |
| `$memberLeaderboard[name;guild?;sort?;...]` `$channelLeaderboard[name;guild?;sort?;...]` | same, per guild |
| `$guildLeaderboard[name;sort?;...]` | alias `$serverLeaderboard` |
| `$getUserLeaderboardID[name;sort?;position]` | ID at a position; Member adds `guild?`; Channel, Guild/Server too |
| `$getUserLeaderboardValue[name;sort?;user?]` | position of an ID, `0` if absent; aliases `...Position`; Member `[name;sort?;member?;guild?]`, Channel, Guild/Server |
| `$getUserLeaderboardLength[name;perPage?;decimals?]` | number of pages; Member/Channel `[name;guild?;perPage?;decimals?]`, Guild/Server |

Only numeric values are ranked. Ties are ordered by ID.

### Cooldowns

DefeatDB has no cooldown functions of its own: core's `$cooldown[id;duration;code?]`, `$userCooldown[user;duration;code?]`, `$guildCooldown`, `$channelCooldown`, `$memberCooldown[guild;user;duration;code?]` and their `$get...CooldownTime` and `$delete...Cooldown` keep their state in the store DefeatDB provides, so they survive restarts.

### Events

| Function | |
| --- | --- |
| `$data[field?]` | the created/deleted record: `type`, `name`, `id`, `guildId`, `value` |
| `$newData[field?]` `$oldData[field?]` | in `variableUpdate` |

### Advanced

| Function | |
| --- | --- |
| `$searchDB[name?;id?;type?;value?;guild?]` | JSON array; `name`/`value` match exactly, or as SQL `LIKE` patterns when they contain `%`. A `value` written as a number (`0.5`, `1e21`) matches numbers by value, so it finds the same rows on every database. Aliases `$searchRecords`, `$searchDataBase` |
| `$deleteRecords[name?;id?;type?;value?;guild?]` | bulk delete with the same matching, returns the count. Aliases `$deleteVars`, `$deleteVariables` |
| `$getDB` | every record. Aliases `$getDataBase`, `$getRecords`. Refused under `sandbox` |
| `$wipeDB` | delete everything. Aliases `$deleteDB`, `$clearDB`. Refused under `sandbox` |
| `$dbPing[full?]` | ms for a query. Alias `$dbLatency` |
| `$dbTransaction[code]` | all writes in `code` commit together or roll back on error; events fire after commit (a handler that throws is reported to the client's `onError`, and the others still run). When the run has a time limit (the client's `timeout`), a transaction still running at that limit is rolled back. Under `sandbox` a transaction gets at most 5 s, and a server runs one at a time: a second one started while one runs fails at once (a nested one is part of the running one) |
| `$dbExport` `$dbImport[json;clear?]` | JSON backup and restore (import emits no events) |

## Benchmarks

`bun run bench` (10 000 users, Windows, Bun 1.4.5, on disk with WAL):

| Operation | ops/sec |
| --- | --- |
| set | ~30 000 |
| set inside a transaction | ~270 000 |
| get | ~295 000 |
| increment | ~38 000 |
| leaderboard top 10 | ~28 000 |
| leaderboard page 50 | ~19 500 |
| rank lookup | ~2 600 |

A rank lookup counts the index entries ahead of the ID, so it costs O(rank) index steps with no table scan and no sort.

## Other databases

```ts
defeatDB({ url: "postgres://user:pass@localhost:5432/bot" })
defeatDB({ url: "mysql://user:pass@localhost:3306/bot" })
defeatDB({ url: "mariadb://user:pass@localhost:3306/bot" })
defeatDB({ url: "libsql://bot-you.turso.io?authToken=..." })
defeatDB({ url: "file:data/bot.db" })
defeatDB({ url: "mongodb://localhost:27017/bot" })
defeatDB({ url: "redis://localhost:6379/0" })
defeatDB({ url: "denokv:data/bot.kv" })
```

Tables (`vars`, `kv`) or collections are created on first use. On Bun, PostgreSQL and MySQL use the built-in `Bun.SQL`. On Node and Deno install the driver: `postgres` or `mysql2`. MariaDB is spoken to through the MySQL driver and recognized by its version, so a `mysql://` URL to a MariaDB server works too. libSQL (Turso, `sqld`, or a local `file:` database) needs `@libsql/client`, and MongoDB always needs `mongodb`. Redis uses the built-in `Bun.RedisClient` on Bun and the `redis` package on Node and Deno. Deno KV uses `Deno.openKv` on Deno (run with `--unstable-kv`) and the `@deno/kv` package on Node and Bun: `denokv:` alone opens Deno's default database (on Deno Deploy, the project's), `denokv:data/bot.kv` a file, `denokv::memory:` one in memory, and `denokv:https://api.deno.com/databases/<id>/connect` a hosted one (token in `DENO_KV_ACCESS_TOKEN`). These are optional peer dependencies, loaded only when that URL is used.

Redis and Deno KV keep the same data model with indexes of their own: a sorted set per leaderboard on Redis, and an index by value on Deno KV. Every write is still atomic (a Lua script on Redis, a checked atomic commit on Deno KV), but neither can undo a transaction: like MongoDB on a standalone server, what a failed `$dbTransaction` wrote stays, and its events fire. On Redis, DefeatDB's keys start with `defeatdb:` and `$wipeDB` deletes only those, in one script; searches (`$getDB`, `$deleteRecords`) and key listings walk the whole keyspace with `SCAN`, so give the bot a database of its own, and turn on Redis persistence (AOF or RDB) if the data must survive a restart. Redis Cluster is not supported. On Deno KV a value can be at most 64 KiB as JSON text and a key 2 KiB; `$dbImport` checks a backup against both before it deletes or writes anything. Counting a leaderboard walks its entries. `$deleteRecords` searches first, then deletes what it found in one step: one script on Redis, and on Deno KV one atomic commit per 100 records (fewer when their keys are long). A record changed between the search and the delete is left. On Deno KV, a delete that needs several commits, and `$wipeDB` once it passes 1,000 keys, is made commit by commit: a crash midway leaves the rest.

Under DefeatScript's `sandbox` option every guild gets its own data: user, global and custom variables, leaderboards, searches, `$deleteRecords` and cooldowns only see what that guild's scripts wrote, and `$getDB`, `$wipeDB`, `$dbExport` and `$dbImport` are refused (a guild's partition also holds what the bot's own JavaScript wrote there). Change events (`variableCreate`, ...) run as the guild whose script made the change; a change made by the bot's own JavaScript runs as the guild of the record, and one of no guild (user, global, custom) fires no sandboxed handler. A guild's `$schedule` survives restarts like any other. Its variables are kept within the client's `tenantLimits.storeKeys` and `storeBytes` (sizes counted as JSON text, like the store's): a budget of their own, next to the core store's (where cooldowns count), with the same limits. A write that would go over is refused with the usual sandbox quota error; overwriting with a value no larger, and deleting, always works. The use is counted from the database on a guild's first write, kept up to date after, and counted again (at most every 5 seconds) before a write is refused, so expired values free their room. The count is kept by each process: several processes on one database (shards run apart, say) each allow a guild the full budget. Outside the sandbox nothing changes. `definitions()` returns the extension's functions without opening a database, for tools such as the language server.

SQLite stays synchronous. The other databases, libSQL included, are asynchronous, which DefeatScript handles transparently. `$dbTransaction` code may await on every database. On SQLite one connection serves the whole bot, so while asynchronous transaction code runs, writes from outside it wait until it commits or rolls back (they return a Promise then), and reads from outside see its writes before it commits; a nested transaction that is asynchronous itself is part of the outer one, as on MongoDB. If the database cannot be reached when the bot starts, calls fail until it can: the connection is tried again on the next call after 0.5 s, then after twice as long each time it fails, up to 30 s. `$incrementVar` and every write are atomic on all of them: one upsert on PostgreSQL and libSQL, an upsert and a read in one transaction on MySQL and MariaDB, `findOneAndUpdate` on MongoDB, a Lua script on Redis and a checked commit on Deno KV. Transactions use the database's default isolation, so do read-then-write in `$incrementVar` rather than in a transaction. MongoDB transactions need a replica set; on a standalone server the code runs without rollback, so what it wrote before it failed stays, and its events fire. A nested `$dbTransaction` rolls back only its own writes on PostgreSQL, MySQL, MariaDB, libSQL and SQLite (a savepoint), and only its own events are dropped; nested transactions started at the same time run one after another, and a write of the enclosing transaction's own code waits while one runs, so a nested rollback never takes it along. A nested transaction started while its outer one is open is part of it even when the code does not wait for it (`$async`): the outer one commits once it is done. Two parts of one transaction that wait for each other (a nested transaction awaiting work that the enclosing code started and that itself waits for its turn on the connection, such as another nested transaction, or `$incrementVar` on MySQL and MariaDB) would never finish: once the connection did nothing for `deadlockTimeout` ms (10 s by default, a property of the backend, `db.db.backend`), the waiting part fails with an error instead. MongoDB has no savepoints: there a nested transaction is part of the outer one, and its writes stay if it fails. Redis and Deno KV have no transactions at all. Code a transaction started that outlives it (`$async`, timers) writes outside it once it is over, and is refused if the transaction, or one it was nested in, rolled back. A write that arrives while the COMMIT itself is running waits for it: it goes ahead if the COMMIT holds and is refused if it fails. On MySQL and MariaDB a variable name or ID holds at most 255 characters, a guild ID 64 and a key 512 (the sizes of the columns, within InnoDB's index limit): a longer one is refused with an error before anything is written, so a backup from another database with longer names cannot be imported there. Their `utf8mb4_bin` collation ignores trailing spaces when comparing, so `"a"` and `"a "` name the same variable or key there. TTLs too long to store run out at the largest time every database keeps exactly (2^53 ms), in effect never.

## License

[LGPL-3.0-or-later](LICENSE): the GNU Lesser General Public License, version 3 or (at your option) any later version. It adds permissions to the GNU General Public License version 3, in [COPYING](COPYING).

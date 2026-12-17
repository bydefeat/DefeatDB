# Changelog

## 1.4.2

- `$wipeDB`, `$deleteDB` and `$clearDB` print nothing. On the SQLite and libSQL backends they printed the driver's result, such as `{"changes":0,"lastInsertRowid":0}`.

## 1.4.1

- Under `sandbox`, `$searchDB` and `$deleteRecords` see in a server's partition only its `member`, `channel` and `role` variables, the ones its scripts can reach: they returned (and deleted) every variable the bot's own JavaScript stored with the server's ID, which `$getDB` was refused for in 1.4.0. Such changes no longer run that server's event handlers, and no longer count against its quota.
- Under `sandbox`, `$dbTransaction` gets at most 5 s (less if its run has less time left), and a server runs one at a time: a second one started while one runs fails at once, while a nested one is part of the running one. One server's script could hold SQLite's only connection, or a server pool's connections, for every other server for up to 60 s. The time-limit error now names the limit: `$dbTransaction ran past its time limit of 5000 ms, so it was rolled back`.
- `$dbImport` checks every record against the database's own limits before it deletes or writes anything: on Deno KV a value over 64 KiB or a key over 2048 bytes failed the import after `$dbImport[json;true]` had already wiped the database. Backends can provide this check as the optional `check(row)` method.
- libSQL: a write, or a transaction, that meets an open transaction waits for it (up to 5 s) instead of failing at once with `SQLITE_BUSY`, so `$dbTransaction` on a `file:` database no longer breaks every write made at the same time.
- PostgreSQL, MySQL and MariaDB: a backslash in a `%` pattern of `$searchDB` and `$deleteRecords` is an ordinary character, as on the other databases (it escaped the next character there).
- Under `sandbox`, a write refused because its transaction rolled back while it waited for the quota count gives the quota it reserved back (the server's quota shrank by it until a restart).
- `$data`, `$newData` and `$oldData` return only the change's own fields: `$data[constructor]` or `$data[__proto__]` returned built-in objects.

## 1.4.0

- `$getDB` (and `$getDataBase`, `$getRecords`) is an admin function: refused under `sandbox`, where it returned what the bot's own JavaScript wrote in the guild.
- While events are listened to, writes to one variable from one process are made one after another: two `$setVar` or `$incrementVar` creating it at once fire one `variableCreate` and one `variableUpdate` (both fired `variableCreate`).
- Redis: `$deleteRecords` deletes what it found in one script, so all at once, and leaves a record changed since the search (it deleted record by record, and could delete a record with its new value).
- Deno KV: `$deleteRecords` deletes in atomic commits of up to 100 records, and leaves a record changed since the search. `$wipeDB` deletes up to 1,000 keys per commit (was 100), so a database that small is wiped at once.

## 1.3.0

- **Breaking:** DefeatDB's own cooldown functions are gone, so core's are used: `$userCooldown`, `$guildCooldown`, `$channelCooldown`, `$memberCooldown`, their `$get...CooldownTime` and `$delete...Cooldown`, and `$globalCooldown`, `$getGlobalCooldownTime`, `$deleteGlobalCooldown`. Core keeps their state in the store DefeatDB provides, so they still survive restarts. Scripts written for DefeatDB's `[name;duration;code?;id?]` signature must move to core's, which takes the IDs first and keys each cooldown by command; cooldowns running when you upgrade start over. For example `$userCooldown[daily;1d;Wait $get[cooldown]ms]` becomes `$userCooldown[$authorID;1d;Wait $get[cooldown]ms]`, `$memberCooldown[rob;2h]` becomes `$memberCooldown[$guildID;$authorID;2h]`, and `$globalCooldown[event;1h]` becomes `$cooldown[event;1h]`.
- The extension lists the core functions it replaces (`$setUserVar`, `$getUserVar`, `$deleteUserVar` and the same for Guild and Global) in `overrides`, for DefeatScript's check of extensions that replace core functions.
- `db.store` is plain key-value: a `var:` key no longer reads or writes a variable (it returned the declared default and was missing from `list`). Use `db.get` and `db.set` for variables.
- `$dbImport[json;true]` checks every record before it clears anything: an invalid backup no longer empties a Redis, Deno KV or standalone MongoDB database.
- A database that cannot be reached when the bot starts is connected to by a later call (tried again after 0.5 s, then twice as long each time, up to 30 s), instead of failing until a restart. SQL, MongoDB, Redis and Deno KV.
- Writes read the previous value only when a command listens for `variableCreate`, `variableUpdate` or `variableDelete` (or a JavaScript listener is added), and a delete that removed nothing fires no `variableDelete`.
- `$wipeDB` (and `$deleteDB`, `$clearDB`) is an admin function: refused under `sandbox`, where it deleted what the bot's own JavaScript wrote in the guild.
- `$dbTransaction` stops at its run's time limit (the client's `timeout`, 60 s under `sandbox`) and rolls back, so a script cannot hold a connection longer.
- `$dbTransaction` code may be asynchronous on SQLite too: while it runs, writes from outside it wait.
- `%` patterns in `$searchDB` and `$deleteRecords` match in time proportional to the text times the pattern on MongoDB, Redis and Deno KV, however many `%` they hold (a pattern with many `%` could block the bot or the server).
- The TTL sweep uses an index on `expires` (created on start on existing databases) instead of scanning the table: SQLite, PostgreSQL, MySQL, MariaDB, libSQL and MongoDB.
- MySQL and MariaDB: a name or ID over 255 characters, a guild ID over 64 or a key over 512 is refused with an error before anything is written, instead of failing on the server or being cut short.
- Redis: `$wipeDB` is one script, so it deletes everything at once.
- `node:sqlite` (or `bun:sqlite`) is loaded only when a SQLite database is opened, so a bot on another database no longer loads it, nor sees Node's experimental warning.
- README: the sandbox quota is counted per process; `$deleteRecords` on Redis and Deno KV, and `$wipeDB` on Deno KV, are not atomic.

## 1.2.1

- Errors for a missing ID read "needs an ID" (was "needs a ID").
- README: how `$incrementVar` stays atomic on each database, and what answers leaderboards.

## 1.2.0

- Redis (and servers compatible with it, such as Valkey): `redis://` and `rediss://` URLs, through `Bun.RedisClient` on Bun and the optional peer `redis` elsewhere. Leaderboards are sorted sets; every write is one Lua script.
- Deno KV: `denokv:` URLs (Deno's default database, a file, `:memory:` or a KV Connect URL), through `Deno.openKv` on Deno and the optional peer `@deno/kv` on Node and Bun. Data written by any of the three runtimes reads back on the others.
- Neither can roll back: a failed `$dbTransaction` keeps what it wrote there, as on a standalone MongoDB.

## 1.1.0

- MariaDB: `mariadb://` URLs, or a `mysql://` URL to a MariaDB server, recognized by its version (upserts use `VALUES()` there).
- libSQL and Turso: `libsql://` (with `?authToken=`) and local `file:` URLs, through the optional peer `@libsql/client`. Asynchronous, with the same transactions and savepoints as the other SQL databases.

## 1.0.1

- License: GNU LGPL 3.0 or later (was LGPL 2.1). `LICENSE` holds the LGPL 3.0 and `COPYING` the GPL 3.0 it builds on.

## 1.0.0

First stable release. Needs `@bydefeat/defeatscript` 1.x (a peer dependency).

- One set of functions over SQLite (`bun:sqlite`, `node:sqlite`), PostgreSQL, MySQL and MongoDB, chosen by a URL.
- Typed values: numbers, strings, JSON objects and arrays and bigints come back as they were stored.
- Declared variables with types and defaults; user, guild, member, channel, global and custom scopes; kv entries with TTL; persistent cooldowns.
- Atomic `$incrementVar`, bulk writes, transactions with nested savepoints (outer writes wait for a running nested one, failures drop only their own events, waits on an idle connection fail after `deadlockTimeout` instead of hanging).
- Leaderboards, pages and ranks from a covering index; value filters that match numbers by value on every backend.
- JSON backup and restore; `variableCreate`, `variableUpdate` and `variableDelete` events.
- Under DefeatScript's `sandbox`, each guild's data is its own and counts against its `storeKeys` and `storeBytes` quota.

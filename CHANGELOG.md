# Changelog

## Unreleased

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

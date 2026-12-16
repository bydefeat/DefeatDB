import { AsyncLocalStorage } from "node:async_hooks"
import { DefeatError, type MaybePromise } from "@bydefeat/defeatscript"
import type { ClientSession, Collection, MongoClient } from "mongodb"
import type { Filter, VarType } from "./index"

export interface Statement {
  get(...params: unknown[]): unknown
  all(...params: unknown[]): unknown[]
  run(...params: unknown[]): { changes: number | bigint }
  finalize?(): void
}

export interface Driver {
  exec(sql: string): void
  prepare(sql: string): Statement
  close(): void
}

export type Key = [type: VarType, name: string, guild: string, id: string]
export type Scope = [type: VarType, name: string, guild: string]
export type Row = {
  type: VarType
  name: string
  guild: string
  id: string
  value: unknown
  kind: number
  expires: number
}
export type KvRow = { key: string; value: unknown; kind: number; expires: number }

export interface Backend {
  row(key: Key, now: number): MaybePromise<Row | undefined>
  put(row: Row): MaybePromise<void>
  /** removes a live row only: an expired one is already gone as far as callers can tell */
  remove(key: Key, now: number): MaybePromise<boolean>
  increment(key: Key, initial: number, amount: number, now: number): MaybePromise<number | undefined>
  expire(key: Key, expires: number, now: number): MaybePromise<boolean>
  leaderboard(
    scope: Scope,
    desc: boolean,
    limit: number,
    offset: number,
    now: number,
  ): MaybePromise<{ id: string; value: number }[]>
  rank(scope: Scope, id: string, value: number, desc: boolean, now: number): MaybePromise<number>
  count(scope: Scope, now: number): MaybePromise<number>
  find(filter: Filter, now: number): MaybePromise<Row[]>
  deleteWhere(filter: Filter, now: number): MaybePromise<number>
  wipe(): MaybePromise<void>
  kvGet(key: string, now: number): MaybePromise<KvRow | undefined>
  kvPut(row: KvRow): MaybePromise<void>
  kvDelete(key: string): MaybePromise<boolean>
  kvList(prefix: string, now: number): MaybePromise<KvRow[]>
  sweep(now: number): MaybePromise<void>
  /**
   * Runs fn in a transaction, nested in the current one if there is one. When fn fails and the writes it made
   * were not undone (no transactions on this server, or a nested transaction without savepoints), the backend
   * sets outcome.rolledBack to false: they stay, so their events still fire.
   */
  transaction<T>(fn: () => MaybePromise<T>, outcome?: TxOutcome): MaybePromise<T>
  close(): MaybePromise<void>
}

/** What became of a transaction that failed: rolledBack false when its writes stayed. */
export type TxOutcome = { rolledBack?: boolean }

const sqlite = ("Bun" in globalThis ? await import("bun:sqlite") : await import("node:sqlite")) as unknown as {
  Database?: new (path: string, o: object) => Driver
  DatabaseSync?: new (path: string) => Driver
}

export const openSqlite = (path: string): Driver =>
  sqlite.Database
    ? new sqlite.Database(path, { create: true, strict: true })
    : new (sqlite.DatabaseSync as new (path: string) => Driver)(path)

const LIVE = "(expires = 0 OR expires > ?)"
const KEY = "type = ? AND name = ? AND guild = ? AND id = ?"
const EXPIRED = "expires != 0 AND expires <= ?"

/**
 * The number a value filter names, if it is written as one: it matches numeric values by value, since JS and
 * the databases print some numbers differently (1/3, 1e21, 1.5e-7).
 */
export const filterNumber = (v: string): number | undefined => {
  if (!/^-?(\d+(\.\d*)?|\.\d+)(e[+-]?\d+)?$/i.test(v)) return undefined
  const n = Number(v)
  return Number.isFinite(n) ? n : undefined
}

/** valueNum: the value as a number, NULL unless it is one */
const where = (f: Filter, now: number, valueText: string, valueNum: string, fold = false): [string, unknown[]] => {
  const like = (col: string) => (fold ? `LOWER(${col}) LIKE LOWER(?)` : `${col} LIKE ?`)
  const parts = [LIVE]
  const params: unknown[] = [now]
  const add = (cond: string, v: unknown) => {
    parts.push(cond)
    params.push(v)
  }
  if (f.type) add("type = ?", f.type)
  if (f.name) add(f.name.includes("%") ? like("name") : "name = ?", f.name)
  if (f.id) add("id = ?", f.id)
  if (f.guildId) add("guild = ?", f.guildId)
  if (f.value) {
    const n = f.value.includes("%") ? undefined : filterNumber(f.value)
    if (n === undefined) add(f.value.includes("%") ? like(valueText) : `${valueText} = ?`, f.value)
    else {
      parts.push(`(${valueNum} = ? OR (${valueNum} IS NULL AND ${valueText} = ?))`)
      params.push(n, f.value)
    }
  }
  return [parts.join(" AND "), params]
}

const NUMERIC = "typeof(value) IN ('integer','real')"
/** value if it is a number, NULL otherwise */
const SQLITE_NUM = `CASE WHEN ${NUMERIC} THEN value END`
/** value as text, a whole REAL as an integer: node:sqlite stores every JS number as REAL (5 → 5.0) */
const SQLITE_TEXT =
  "CASE WHEN typeof(value) = 'real' AND value = CAST(value AS INTEGER) THEN CAST(CAST(value AS INTEGER) AS TEXT) ELSE CAST(value AS TEXT) END"
const UPSERT_VAR =
  "INSERT INTO vars (type, name, guild, id, value, kind, expires) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO UPDATE SET value = excluded.value, kind = excluded.kind, expires = excluded.expires"
const UPSERT_KV =
  "INSERT INTO kv (key, value, kind, expires) VALUES (?, ?, ?, ?) ON CONFLICT DO UPDATE SET value = excluded.value, kind = excluded.kind, expires = excluded.expires"

export class SqliteBackend implements Backend {
  private readonly statements = new Map<string, Statement>()
  private depth = 0
  readonly driver: Driver

  constructor(driver: Driver) {
    this.driver = driver
    driver.exec(`
      PRAGMA busy_timeout = 5000;
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;
      CREATE TABLE IF NOT EXISTS vars (
        type TEXT NOT NULL, name TEXT NOT NULL, guild TEXT NOT NULL, id TEXT NOT NULL,
        value NOT NULL, kind INTEGER NOT NULL, expires INTEGER NOT NULL,
        PRIMARY KEY (type, name, guild, id)
      ) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS vars_rank ON vars (type, name, guild, value, id, expires);
      CREATE TABLE IF NOT EXISTS kv (
        key TEXT PRIMARY KEY, value NOT NULL, kind INTEGER NOT NULL, expires INTEGER NOT NULL
      ) WITHOUT ROWID;
    `)
  }

  private sql(text: string): Statement {
    let s = this.statements.get(text)
    if (!s) {
      s = this.driver.prepare(text)
      this.statements.set(text, s)
    }
    return s
  }

  row(key: Key, now: number): Row | undefined {
    return (this.sql(`SELECT * FROM vars WHERE ${KEY} AND ${LIVE}`).get(...key, now) ?? undefined) as Row | undefined
  }

  put(r: Row): void {
    this.sql(UPSERT_VAR).run(r.type, r.name, r.guild, r.id, r.value, r.kind, r.expires)
  }

  remove(key: Key, now: number): boolean {
    return Number(this.sql(`DELETE FROM vars WHERE ${KEY} AND ${LIVE}`).run(...key, now).changes) > 0
  }

  increment(key: Key, initial: number, amount: number, now: number): number | undefined {
    const r = this.sql(
      `INSERT INTO vars (type, name, guild, id, value, kind, expires) VALUES (?, ?, ?, ?, ?, 0, 0)
       ON CONFLICT DO UPDATE SET
         value = CASE WHEN ${EXPIRED} THEN excluded.value ELSE value + ? END,
         kind = 0,
         expires = CASE WHEN ${EXPIRED} THEN 0 ELSE expires END
       WHERE ${NUMERIC} OR ${EXPIRED}
       RETURNING value`,
    ).get(...key, initial, now, amount, now, now) as { value: number } | undefined | null
    return r?.value
  }

  expire(key: Key, expires: number, now: number): boolean {
    return (
      Number(this.sql(`UPDATE vars SET expires = ? WHERE ${KEY} AND ${LIVE}`).run(expires, ...key, now).changes) > 0
    )
  }

  leaderboard(scope: Scope, desc: boolean, limit: number, offset: number, now: number) {
    const dir = desc ? "DESC" : "ASC"
    return this.sql(
      `SELECT id, value FROM vars WHERE type = ? AND name = ? AND guild = ? AND ${NUMERIC} AND ${LIVE} ORDER BY value ${dir}, id ${dir} LIMIT ? OFFSET ?`,
    ).all(...scope, now, limit, offset) as { id: string; value: number }[]
  }

  rank(scope: Scope, id: string, value: number, desc: boolean, now: number): number {
    const cmp = desc ? ">" : "<"
    const from = `FROM vars WHERE type = ? AND name = ? AND guild = ? AND ${NUMERIC} AND ${LIVE}`
    const r = this.sql(
      `SELECT (SELECT COUNT(*) ${from} AND value ${cmp} ? AND value < '') + (SELECT COUNT(*) ${from} AND value = ? AND id ${cmp} ?) AS n`,
    ).get(...scope, now, value, ...scope, now, value, id) as { n: number }
    return Number(r.n)
  }

  count(scope: Scope, now: number): number {
    const r = this.sql(
      `SELECT COUNT(*) AS n FROM vars WHERE type = ? AND name = ? AND guild = ? AND ${NUMERIC} AND ${LIVE}`,
    ).get(...scope, now) as { n: number }
    return Number(r.n)
  }

  find(filter: Filter, now: number): Row[] {
    const [cond, params] = where(filter, now, SQLITE_TEXT, SQLITE_NUM)
    return this.sql(`SELECT * FROM vars WHERE ${cond} ORDER BY type, name, guild, id`).all(...params) as Row[]
  }

  deleteWhere(filter: Filter, now: number): number {
    const [cond, params] = where(filter, now, SQLITE_TEXT, SQLITE_NUM)
    return Number(this.sql(`DELETE FROM vars WHERE ${cond}`).run(...params).changes)
  }

  wipe(): void {
    this.driver.exec("DELETE FROM vars; DELETE FROM kv")
  }

  kvGet(key: string, now: number): KvRow | undefined {
    return (this.sql(`SELECT * FROM kv WHERE key = ? AND ${LIVE}`).get(key, now) ?? undefined) as KvRow | undefined
  }

  kvPut(r: KvRow): void {
    this.sql(UPSERT_KV).run(r.key, r.value, r.kind, r.expires)
  }

  kvDelete(key: string): boolean {
    return Number(this.sql("DELETE FROM kv WHERE key = ?").run(key).changes) > 0
  }

  kvList(prefix: string, now: number): KvRow[] {
    return this.sql(`SELECT * FROM kv WHERE substr(key, 1, length(?)) = ? AND ${LIVE} ORDER BY key`).all(
      prefix,
      prefix,
      now,
    ) as KvRow[]
  }

  sweep(now: number): void {
    this.sql("DELETE FROM vars WHERE expires != 0 AND expires <= ?").run(now)
    this.sql("DELETE FROM kv WHERE expires != 0 AND expires <= ?").run(now)
  }

  transaction<T>(fn: () => MaybePromise<T>): T {
    const outer = this.depth === 0
    const name = `t${this.depth}`
    this.driver.exec(outer ? "BEGIN IMMEDIATE" : `SAVEPOINT ${name}`)
    this.depth++
    try {
      const result = fn()
      if (result instanceof Promise) {
        result.catch(() => {})
        throw new DefeatError("Transaction code must be synchronous")
      }
      this.driver.exec(outer ? "COMMIT" : `RELEASE ${name}`)
      return result
    } catch (e) {
      try {
        this.driver.exec(outer ? "ROLLBACK" : `ROLLBACK TO ${name}; RELEASE ${name}`)
      } catch {}
      throw e
    } finally {
      this.depth--
    }
  }

  close(): void {
    for (const s of this.statements.values()) s.finalize?.()
    this.statements.clear()
    this.driver.close()
  }
}

const load = async <T>(name: string, f: () => Promise<T>): Promise<T> => {
  try {
    return await f()
  } catch (e) {
    throw new DefeatError(
      `@bydefeat/defeat.db needs the "${name}" package for this database: npm install ${name}`,
      undefined,
      undefined,
      {
        cause: e,
      },
    )
  }
}

type Query = (sql: string, params?: unknown[]) => Promise<{ rows: Record<string, unknown>[]; count: number }>
type Conn = { query: Query; release(): void }
type Pool = { query: Query; reserve(): Promise<Conn>; close(): Promise<unknown> }
type Unsafe = {
  unsafe(q: string, p?: unknown[]): Promise<Record<string, unknown>[] & { count: number | null }>
  reserve(): Promise<Unsafe & { release(): void }>
}

const unsafePool = (sql: Unsafe, close: () => Promise<unknown>): Pool => {
  const wrap =
    (s: Unsafe): Query =>
    async (q, p = []) => {
      const r = await s.unsafe(q, p)
      return { rows: [...r], count: Number(r.count ?? 0) }
    }
  return {
    query: wrap(sql),
    reserve: async () => {
      const c = await sql.reserve()
      return { query: wrap(c), release: () => c.release() }
    },
    close,
  }
}

type MysqlQueryable = { query(q: string, p: unknown[]): Promise<[unknown, unknown]> }

/** pg: PostgreSQL; mysql: MySQL and MariaDB; sqlite: libSQL (Turso or a local file) */
export type Dialect = "pg" | "mysql" | "sqlite"

type LibsqlResult = { rows: ArrayLike<unknown>[]; columns: string[]; rowsAffected: number }
type LibsqlRunner = { execute(stmt: { sql: string; args: unknown[] }): Promise<LibsqlResult> }
type LibsqlTx = LibsqlRunner & { commit(): Promise<void>; rollback(): Promise<void>; close(): void }

const libsqlPool = async (url: string): Promise<Pool> => {
  const { createClient } = await load("@libsql/client", () => import("@libsql/client"))
  const client = createClient({ url })
  const wrap =
    (s: LibsqlRunner): Query =>
    async (q, p = []) => {
      const r = await s.execute({ sql: q, args: p })
      const rows = r.rows.map((row) => Object.fromEntries(r.columns.map((c, i) => [c, row[i]])))
      return { rows, count: r.rows.length || r.rowsAffected }
    }
  return {
    query: wrap(client as unknown as LibsqlRunner),
    // a remote libSQL server keeps no state between requests: BEGIN only holds inside a transaction stream
    reserve: async () => {
      let tx: LibsqlTx | undefined
      return {
        query: async (q, p) => {
          if (q === "START TRANSACTION") {
            tx = (await client.transaction("write")) as unknown as LibsqlTx
            return { rows: [], count: 0 }
          }
          if (!tx) throw new DefeatError("libSQL: no transaction is open on this connection")
          if (q === "COMMIT" || q === "ROLLBACK") {
            await (q === "COMMIT" ? tx.commit() : tx.rollback())
            return { rows: [], count: 0 }
          }
          return wrap(tx)(q, p)
        },
        release: () => tx?.close(),
      }
    },
    close: async () => client.close(),
  }
}

const connect = async (url: string, dialect: Dialect): Promise<Pool> => {
  if (dialect === "sqlite") return libsqlPool(url)
  if ("Bun" in globalThis) {
    const sql = new Bun.SQL(url)
    return unsafePool(sql as unknown as Unsafe, () => sql.close())
  }
  if (dialect === "pg") {
    const pg = await load("postgres", () => import("postgres"))
    const sql = pg.default(url, { onnotice: () => {} })
    return unsafePool(sql as unknown as Unsafe, () => sql.end())
  }
  const m = await load("mysql2", () => import("mysql2/promise"))
  const pool = (m.createPool ?? m.default.createPool)(url)
  const wrap =
    (s: MysqlQueryable): Query =>
    async (q, p = []) => {
      const [r] = await s.query(q, p)
      return Array.isArray(r)
        ? { rows: r, count: r.length }
        : { rows: [], count: (r as { affectedRows: number }).affectedRows }
    }
  return {
    query: wrap(pool as unknown as MysqlQueryable),
    reserve: async () => {
      const c = await pool.getConnection()
      return { query: wrap(c as unknown as MysqlQueryable), release: () => c.release() }
    },
    close: () => pool.end(),
  }
}

const SCOPE = "type = ? AND name = ? AND guild = ? AND num IS NOT NULL"

const schema = (dialect: Dialect): string[] => {
  const mysql = dialect === "mysql"
  const key = (n: number) => `${mysql ? `VARCHAR(${n})` : dialect === "pg" ? 'TEXT COLLATE "C"' : "TEXT"} NOT NULL`
  const text = mysql ? "LONGTEXT" : "TEXT"
  const tail = mysql ? " CHARACTER SET utf8mb4 COLLATE utf8mb4_bin" : ""
  const rank = "(type, name, guild, num, id)"
  return [
    `CREATE TABLE IF NOT EXISTS vars (type ${key(16)}, name ${key(255)}, guild ${key(64)}, id ${key(255)}, value ${text}, num DOUBLE PRECISION, kind INTEGER NOT NULL, expires BIGINT NOT NULL, PRIMARY KEY (type, name, guild, id)${mysql ? `, INDEX vars_rank ${rank}` : ""})${tail}`,
    ...(mysql ? [] : [`CREATE INDEX IF NOT EXISTS vars_rank ON vars ${rank}`]),
    `CREATE TABLE IF NOT EXISTS kv (k ${key(512)} PRIMARY KEY, value ${text}, num DOUBLE PRECISION, kind INTEGER NOT NULL, expires BIGINT NOT NULL)${tail}`,
  ]
}

/** The inserted value of column c in ON DUPLICATE KEY UPDATE: MariaDB has no row alias (AS x), only VALUES(c). */
const inserted = (mariadb: boolean, c: string) => (mariadb ? `VALUES(${c})` : `x.${c}`)

const upsert = (dialect: Dialect, mariadb: boolean, table: string, cols: string[], keys: string[]): string => {
  const head = `INSERT INTO ${table} (${cols.join(", ")}) VALUES (${cols.map(() => "?").join(", ")})`
  const rest = cols.filter((c) => !keys.includes(c))
  return dialect === "mysql"
    ? `${head}${mariadb ? "" : " AS x"} ON DUPLICATE KEY UPDATE ${rest.map((c) => `${c} = ${inserted(mariadb, c)}`).join(", ")}`
    : `${head} ON CONFLICT (${keys.join(", ")}) DO UPDATE SET ${rest.map((c) => `${c} = EXCLUDED.${c}`).join(", ")}`
}

const split = (v: unknown): [unknown, unknown] => (typeof v === "number" ? [null, v] : [v, null])

const fromSql = <T extends { value: unknown; kind: number; expires: number }>(r: Record<string, unknown>): T =>
  ({ ...r, value: r.num ?? r.value, kind: Number(r.kind), expires: Number(r.expires) }) as unknown as T

/**
 * A transaction's connection or session as code inside it sees it. Code the transaction started can outlive
 * it ($async, timers): once it committed that code writes where the enclosing code does (the pool, or the
 * outer transaction of a savepoint) instead of a connection that may already serve someone else; once it,
 * or any transaction it is nested in, rolled back that code is refused, so its writes never land outside it.
 */
interface Held<T> {
  handle: T
  /** committing: its COMMIT (or RELEASE) is in flight, and whether it holds is not known yet */
  state: "open" | "committing" | "committed" | "rolledBack"
  /** the COMMIT or RELEASE while committing */
  settled?: Promise<unknown>
  /** the transaction a savepoint is nested in */
  parent?: Held<T>
  /**
   * Work on its connection that waits for its turn: nested transactions run one at a time (savepoints on one
   * connection must not interleave), and its own queries wait while one of them runs, so they never land in
   * a savepoint that may roll back without them. Its COMMIT or RELEASE waits for all of it.
   */
  queue?: Promise<unknown>
  /** entries of queue waiting or running */
  busy?: number
  /** activity on the connection, shared by a transaction and its savepoints */
  link?: Link
}

/** When the connection last did something, and how many queries it is running now. */
type Link = { at: number; running: number }

const refused = () => new DefeatError("This write belongs to a transaction that was rolled back, so it was not made")
const ended = () =>
  new DefeatError(
    "This write belongs to a nested transaction whose enclosing transaction ended before it, so it was not made",
  )

/** h, or a transaction it is nested in, rolled back. */
const rolledBack = <T>(h: Held<T> | undefined): boolean => !!h && (h.state === "rolledBack" || rolledBack(h.parent))
/** h and every transaction it is nested in are still open. */
const openChain = <T>(h: Held<T> | undefined): boolean => !h || (h.state === "open" && openChain(h.parent))

const current = <T>(h: Held<T> | undefined): T | undefined => {
  if (!h) return undefined
  if (rolledBack(h)) throw refused()
  if (h.state === "committed") return current(h.parent)
  // an enclosing transaction is over while this one is not: its connection may already serve someone else
  if (!openChain(h.parent)) throw ended()
  return h.handle
}

/**
 * current(), once every COMMIT or RELEASE in the chain has settled: a write that arrives while one is
 * in flight neither slips onto the pool before it is known to hold, nor onto a connection that is about
 * to be released. It waits, then goes where the outcome sends it, or is refused if it rolled back.
 */
const settledCurrent = <T>(h: Held<T> | undefined): T | undefined | Promise<T | undefined> => {
  // nothing in flight: answered at once, without a tick in which a rollback could slip in
  const committing = (s: Held<T> | undefined): Held<T> | undefined =>
    !s || s.state === "open" || s.state === "rolledBack"
      ? undefined
      : s.state === "committing"
        ? s
        : committing(s.parent)
  const waiting = committing(h)
  if (!waiting) return current(h)
  return (waiting.settled ?? Promise.resolve()).catch(() => {}).then(() => settledCurrent(h))
}

/** Ends a transaction or savepoint with its COMMIT or RELEASE, marked as in flight while it runs. */
const commitWith = async <T>(held: Held<T>, commit: () => Promise<unknown>): Promise<void> => {
  held.state = "committing"
  const done = commit()
  held.settled = done
  try {
    await done
  } catch (e) {
    // before anything waiting for it hears of the outcome
    held.state = "rolledBack"
    throw e
  }
  held.state = "committed"
}

/** How long work waiting for its turn on a connection that does nothing waits before it gives up. */
const DEADLOCK_TIMEOUT = 10_000

/** Resolves once prev does, or fails once the connection did nothing for timeout ms while it waited. */
const waitFor = (prev: Promise<unknown>, link: Link | undefined, timeout: number): Promise<void> =>
  new Promise((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout> | undefined
    const check = () => {
      const idle = link && link.running === 0 ? Date.now() - link.at : 0
      if (idle < timeout) {
        timer = setTimeout(check, Math.max(1, timeout - idle))
        return
      }
      reject(
        new DefeatError(
          `Gave up waiting for the database connection: the nested transaction using it did nothing for ${timeout} ms. ` +
            "Two parts of one transaction that wait for each other never finish: await what you started before starting a nested transaction",
        ),
      )
    }
    timer = setTimeout(check, timeout)
    prev.then(() => {
      clearTimeout(timer)
      resolve()
    })
  })

/** Runs f once every earlier entry of h's queue is done, at once when there is none. */
const turn = <T, R>(h: Held<T>, f: () => Promise<R>, timeout: number): Promise<R> => {
  let done!: () => void
  const mine = new Promise<void>((r) => {
    done = r
  })
  const prev = h.busy ? h.queue : undefined
  h.queue = prev ? prev.then(() => mine) : mine
  h.busy = (h.busy ?? 0) + 1
  const finish = () => {
    h.busy = (h.busy ?? 1) - 1
    done()
  }
  const go = () => {
    let r: Promise<R>
    try {
      r = f()
    } catch (e) {
      r = Promise.reject(e)
    }
    return r.finally(finish)
  }
  if (!prev) return go()
  return waitFor(prev, h.link, timeout).then(go, (e) => {
    finish()
    throw e
  })
}

export class SqlBackend implements Backend {
  private readonly tx = new AsyncLocalStorage<Held<Conn>>()
  private readonly ready: Promise<Pool>
  private upsertVar = ""
  private upsertKv = ""
  private readonly text: string
  private savepoints = 0
  /**
   * How long (ms) work that waits for its turn on a transaction's connection waits while the nested transaction
   * using it does nothing, before it fails instead of waiting forever (default 10 s): two parts of one
   * transaction that wait for each other would otherwise never finish.
   */
  deadlockTimeout?: number

  private readonly dialect: Dialect
  private readonly mysql: boolean
  /** a MySQL URL that turned out to be MariaDB, known once connected */
  private mariadb = false

  constructor(url: string, dialect: Dialect) {
    this.dialect = dialect
    this.mysql = dialect === "mysql"
    this.text =
      dialect === "sqlite"
        ? // a REAL column prints 5 as 5.0: whole numbers print as integers, like PostgreSQL and MySQL
          "COALESCE(value, CASE WHEN num = CAST(num AS INTEGER) THEN CAST(CAST(num AS INTEGER) AS TEXT) ELSE CAST(num AS TEXT) END)"
        : `COALESCE(value, CAST(num AS ${this.mysql ? "CHAR" : "TEXT"}))`
    this.ready = connect(url.replace(/^mariadb:/, "mysql:"), dialect).then(async (pool) => {
      if (this.mysql) this.mariadb = /mariadb/i.test(String((await pool.query("SELECT VERSION() AS v")).rows[0]?.v))
      this.upsertVar = upsert(
        dialect,
        this.mariadb,
        "vars",
        ["type", "name", "guild", "id", "value", "num", "kind", "expires"],
        ["type", "name", "guild", "id"],
      )
      this.upsertKv = upsert(dialect, this.mariadb, "kv", ["k", "value", "num", "kind", "expires"], ["k"])
      for (const s of schema(dialect)) await pool.query(s)
      return pool
    })
    this.ready.catch(() => {})
  }

  private get timeout(): number {
    return this.deadlockTimeout ?? DEADLOCK_TIMEOUT
  }

  private async q(sql: string, params: unknown[] = []) {
    const pool = await this.ready
    let i = 0
    const text = this.dialect === "pg" ? sql.replace(/\?/g, () => `$${++i}`) : sql
    return this.route(this.tx.getStore(), (conn) => (conn ?? pool).query(text, params))
  }

  /**
   * Runs a query of code in h where it belongs: on the innermost transaction of its chain still open, in its
   * turn there (after a nested transaction running on it), or on the pool once they are all over. holding:
   * it is h's turn already.
   */
  private route<R>(h: Held<Conn> | undefined, f: (conn?: Conn) => Promise<R>, holding = false): Promise<R> {
    if (!h) return f()
    if (rolledBack(h)) return Promise.reject(refused())
    if (h.state === "committed") return this.route(h.parent, f)
    if (h.state === "committing")
      return (h.settled ?? Promise.resolve()).catch(() => {}).then(() => this.route(h, f, holding))
    if (!openChain(h.parent)) return Promise.reject(ended())
    if (holding || !h.busy) return f(h.handle)
    return turn(h, () => this.route(h, f, true), this.timeout)
  }

  /** The innermost transaction of h's chain still open, which a nested transaction of code in h goes in. */
  private async target(h: Held<Conn> | undefined): Promise<Held<Conn> | undefined> {
    if (!h) return undefined
    if (rolledBack(h)) throw refused()
    if (h.state === "committed") return this.target(h.parent)
    if (h.state === "committing") {
      await h.settled?.catch(() => {})
      return this.target(h)
    }
    if (!openChain(h.parent)) throw ended()
    return h
  }

  async row(key: Key, now: number): Promise<Row | undefined> {
    const r = (await this.q(`SELECT * FROM vars WHERE ${KEY} AND ${LIVE}`, [...key, now])).rows[0]
    return r && fromSql<Row>(r)
  }

  async put(r: Row): Promise<void> {
    await this.ready
    await this.q(this.upsertVar, [r.type, r.name, r.guild, r.id, ...split(r.value), r.kind, r.expires])
  }

  async remove(key: Key, now: number): Promise<boolean> {
    return (await this.q(`DELETE FROM vars WHERE ${KEY} AND ${LIVE}`, [...key, now])).count > 0
  }

  async increment(key: Key, initial: number, amount: number, now: number): Promise<number | undefined> {
    const insert =
      "INSERT INTO vars (type, name, guild, id, value, num, kind, expires) VALUES (?, ?, ?, ?, NULL, ?, 0, 0)"
    const old = "vars.expires != 0 AND vars.expires <= ?"
    if (!this.mysql) {
      const r = await this.q(
        `${insert} ON CONFLICT (type, name, guild, id) DO UPDATE SET
           num = CASE WHEN ${old} THEN EXCLUDED.num ELSE vars.num + ? END,
           value = NULL, kind = 0,
           expires = CASE WHEN ${old} THEN 0 ELSE vars.expires END
         WHERE vars.num IS NOT NULL OR (${old})
         RETURNING num`,
        [...key, initial, now, amount, now, now],
      )
      return r.rows[0]?.num as number | undefined
    }
    await this.ready
    return this.transaction(async () => {
      await this.q(
        `${insert}${this.mariadb ? "" : " AS x"} ON DUPLICATE KEY UPDATE
           num = IF(${old}, ${inserted(this.mariadb, "num")}, vars.num + ?),
           value = IF(${old}, NULL, vars.value),
           kind = IF(${old}, 0, vars.kind),
           expires = IF(${old}, 0, vars.expires)`,
        [...key, initial, now, amount, now, now, now],
      )
      return ((await this.q(`SELECT num FROM vars WHERE ${KEY}`, key)).rows[0]?.num ?? undefined) as number | undefined
    })
  }

  async expire(key: Key, expires: number, now: number): Promise<boolean> {
    const changed = (await this.q(`UPDATE vars SET expires = ? WHERE ${KEY} AND ${LIVE}`, [expires, ...key, now])).count
    return changed > 0 || (this.mysql && (await this.row(key, now)) !== undefined)
  }

  async leaderboard(scope: Scope, desc: boolean, limit: number, offset: number, now: number) {
    const dir = desc ? "DESC" : "ASC"
    const r = await this.q(
      `SELECT id, num FROM vars WHERE ${SCOPE} AND ${LIVE} ORDER BY num ${dir}, id ${dir} LIMIT ${limit} OFFSET ${offset}`,
      [...scope, now],
    )
    return r.rows.map((x) => ({ id: x.id as string, value: x.num as number }))
  }

  async rank(scope: Scope, id: string, value: number, desc: boolean, now: number): Promise<number> {
    const cmp = desc ? ">" : "<"
    const r = await this.q(
      `SELECT COUNT(*) AS n FROM vars WHERE ${SCOPE} AND ${LIVE} AND (num ${cmp} ? OR (num = ? AND id ${cmp} ?))`,
      [...scope, now, value, value, id],
    )
    return Number(r.rows[0]?.n)
  }

  async count(scope: Scope, now: number): Promise<number> {
    return Number(
      (await this.q(`SELECT COUNT(*) AS n FROM vars WHERE ${SCOPE} AND ${LIVE}`, [...scope, now])).rows[0]?.n,
    )
  }

  async find(filter: Filter, now: number): Promise<Row[]> {
    const [cond, params] = where(filter, now, this.text, "num", true)
    return (await this.q(`SELECT * FROM vars WHERE ${cond} ORDER BY type, name, guild, id`, params)).rows.map((r) =>
      fromSql<Row>(r),
    )
  }

  async deleteWhere(filter: Filter, now: number): Promise<number> {
    const [cond, params] = where(filter, now, this.text, "num", true)
    return (await this.q(`DELETE FROM vars WHERE ${cond}`, params)).count
  }

  async wipe(): Promise<void> {
    await this.q("DELETE FROM vars")
    await this.q("DELETE FROM kv")
  }

  async kvGet(key: string, now: number): Promise<KvRow | undefined> {
    const r = (await this.q(`SELECT * FROM kv WHERE k = ? AND ${LIVE}`, [key, now])).rows[0]
    return r && fromSql<KvRow>({ ...r, key: r.k })
  }

  async kvPut(r: KvRow): Promise<void> {
    await this.ready
    await this.q(this.upsertKv, [r.key, ...split(r.value), r.kind, r.expires])
  }

  async kvDelete(key: string): Promise<boolean> {
    return (await this.q("DELETE FROM kv WHERE k = ?", [key])).count > 0
  }

  async kvList(prefix: string, now: number): Promise<KvRow[]> {
    const [cond, params] =
      this.dialect === "pg"
        ? ["starts_with(k, ?)", [prefix]]
        : [this.mysql ? "LEFT(k, CHAR_LENGTH(?)) = ?" : "substr(k, 1, length(?)) = ?", [prefix, prefix]]
    return (await this.q(`SELECT * FROM kv WHERE ${cond} AND ${LIVE} ORDER BY k`, [...params, now])).rows.map((r) =>
      fromSql<KvRow>({ ...r, key: r.k }),
    )
  }

  async sweep(now: number): Promise<void> {
    await this.q(`DELETE FROM vars WHERE ${EXPIRED}`, [now])
    await this.q(`DELETE FROM kv WHERE ${EXPIRED}`, [now])
  }

  async transaction<T>(fn: () => MaybePromise<T>, outcome: TxOutcome = {}): Promise<T> {
    // nested in an open transaction: it takes its place in the queue there at once, so the outer one's
    // COMMIT waits for it even when its code started it without waiting for it
    const outer = this.tx.getStore()
    if (outer && outer.state === "open" && openChain(outer.parent)) return this.savepoint(outer, fn, outcome)
    const pool = await this.ready
    const parent = await this.target(outer)
    if (parent) return this.savepoint(parent, fn, outcome)
    const reserved = await pool.reserve()
    const link: Link = { at: Date.now(), running: 0 }
    const conn: Conn = {
      query: async (sql, params) => {
        link.running++
        link.at = Date.now()
        try {
          return await reserved.query(sql, params)
        } finally {
          link.running--
          link.at = Date.now()
        }
      },
      release: () => reserved.release(),
    }
    const held: Held<Conn> = { handle: conn, state: "open", link }
    try {
      await conn.query("START TRANSACTION")
      const result = await this.tx.run(held, fn)
      // nested transactions its code started and did not await finish first, and nothing slips in after COMMIT
      await turn(held, () => commitWith(held, () => conn.query("COMMIT")), this.timeout)
      return result
    } catch (e) {
      // before the round-trip: code it started that is still running must see it at once
      held.state = "rolledBack"
      outcome.rolledBack = true
      await conn.query("ROLLBACK").catch(() => {})
      throw e
    } finally {
      reserved.release()
    }
  }

  /** A nested transaction: a savepoint on the connection of the one it is nested in, in its turn there. */
  private savepoint<T>(parent: Held<Conn>, fn: () => MaybePromise<T>, outcome: TxOutcome): Promise<T> {
    const run = async (): Promise<T> => {
      // after waiting its turn the transaction it nests in may be over: start again from the code's own place,
      // so it queues on whichever transaction now holds the connection (or opens one of its own)
      if (!openChain(parent)) return this.transaction(fn, outcome)
      const conn = parent.handle
      const name = `s${++this.savepoints}`
      await conn.query(`SAVEPOINT ${name}`)
      const held: Held<Conn> = { handle: conn, state: "open", parent, link: parent.link }
      try {
        const result = await this.tx.run(held, fn)
        await turn(
          held,
          () => {
            if (!openChain(parent)) throw rolledBack(parent) ? refused() : ended()
            return commitWith(held, () => conn.query(`RELEASE SAVEPOINT ${name}`))
          },
          this.timeout,
        )
        return result
      } catch (e) {
        held.state = "rolledBack"
        outcome.rolledBack = true
        // once the transaction it nests in is over its savepoint went with it, and the connection may serve
        // someone else: nothing more is sent
        if (openChain(parent)) await conn.query(`ROLLBACK TO SAVEPOINT ${name}`)
        throw e
      }
    }
    return turn(parent, run, this.timeout)
  }

  async close(): Promise<void> {
    const pool = await this.ready.catch(() => undefined)
    await pool?.close()
  }
}

type Doc = Row
type KvDoc = { _id: string; value: unknown; kind: number; expires: number }

const live = (now: number) => ({ $or: [{ expires: 0 }, { expires: { $gt: now } }] })
const match = ([type, name, guild, id]: Key) => ({ type, name, guild, id })
const escapeRegex = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")
const like = (p: string) =>
  new RegExp(`^${[...p].map((c) => (c === "%" ? ".*" : c === "_" ? "." : escapeRegex(c))).join("")}$`, "is")
const NUM = { $type: "number" }
const HIDE = { _id: 0 }

export class MongoBackend implements Backend {
  transactions = false
  private readonly tx = new AsyncLocalStorage<Held<ClientSession>>()
  private readonly ready: Promise<{ client: MongoClient; vars: Collection<Doc>; kv: Collection<KvDoc> }>

  constructor(url: string) {
    this.ready = (async () => {
      const { MongoClient } = await load("mongodb", () => import("mongodb"))
      const client = new MongoClient(url)
      const name = /^mongodb(?:\+srv)?:\/\/[^/]*\/([^?]+)/.exec(url)?.[1]
      const db = client.db(name ? decodeURIComponent(name) : "defeatdb")
      const vars = db.collection<Doc>("vars")
      await vars.createIndex({ type: 1, name: 1, guild: 1, id: 1 }, { unique: true })
      await vars.createIndex({ type: 1, name: 1, guild: 1, value: 1, id: 1 })
      const hello = await db.command({ hello: 1 })
      this.transactions = Boolean(hello.setName || hello.msg === "isdbgrid")
      return { client, vars, kv: db.collection<KvDoc>("kv") }
    })()
    this.ready.catch(() => {})
  }

  private async session() {
    return { session: await settledCurrent(this.tx.getStore()) }
  }

  private query(f: Filter, now: number) {
    const value = (v: string) =>
      v.includes("%")
        ? { $regexMatch: { input: { $toString: "$value" }, regex: like(v) } }
        : filterNumber(v) !== undefined
          ? {
              $cond: [
                { $isNumber: "$value" },
                { $eq: ["$value", filterNumber(v)] },
                { $eq: [{ $toString: "$value" }, v] },
              ],
            }
          : { $eq: [{ $toString: "$value" }, v] }
    return {
      ...live(now),
      ...(f.type && { type: f.type }),
      ...(f.name && { name: f.name.includes("%") ? like(f.name) : f.name }),
      ...(f.id && { id: f.id }),
      ...(f.guildId && { guild: f.guildId }),
      ...(f.value && { $expr: value(f.value) }),
    }
  }

  async row(key: Key, now: number): Promise<Row | undefined> {
    const { vars } = await this.ready
    return (
      (await vars.findOne({ ...match(key), ...live(now) }, { projection: HIDE, ...(await this.session()) })) ??
      undefined
    )
  }

  async put(r: Row): Promise<void> {
    const { vars } = await this.ready
    await vars.updateOne(
      match([r.type, r.name, r.guild, r.id]),
      { $set: { value: r.value, kind: r.kind, expires: r.expires } },
      { upsert: true, ...(await this.session()) },
    )
  }

  async remove(key: Key, now: number): Promise<boolean> {
    const { vars } = await this.ready
    return (await vars.deleteOne({ ...match(key), ...live(now) }, await this.session())).deletedCount > 0
  }

  async increment(key: Key, initial: number, amount: number, now: number): Promise<number | undefined> {
    const { vars } = await this.ready
    const expired = { $and: [{ $ne: ["$expires", 0] }, { $lte: ["$expires", now] }] }
    const doc = await vars.findOneAndUpdate(
      match(key),
      [
        {
          $set: {
            value: {
              $cond: [expired, initial, { $cond: [{ $isNumber: "$value" }, { $add: ["$value", amount] }, "$value"] }],
            },
            kind: { $cond: [expired, 0, "$kind"] },
            expires: { $cond: [expired, 0, "$expires"] },
          },
        },
      ],
      { upsert: true, returnDocument: "after", projection: HIDE, ...(await this.session()) },
    )
    return typeof doc?.value === "number" ? doc.value : undefined
  }

  async expire(key: Key, expires: number, now: number): Promise<boolean> {
    const { vars } = await this.ready
    return (
      (await vars.updateOne({ ...match(key), ...live(now) }, { $set: { expires } }, await this.session()))
        .matchedCount > 0
    )
  }

  async leaderboard(scope: Scope, desc: boolean, limit: number, offset: number, now: number) {
    const { vars } = await this.ready
    const [type, name, guild] = scope
    const dir = desc ? -1 : 1
    const rows = await vars
      .find(
        { type, name, guild, value: NUM, ...live(now) },
        { projection: { _id: 0, id: 1, value: 1 }, ...(await this.session()) },
      )
      .sort({ value: dir, id: dir })
      .skip(offset)
      .limit(limit)
      .toArray()
    return rows as { id: string; value: number }[]
  }

  async rank(scope: Scope, id: string, value: number, desc: boolean, now: number): Promise<number> {
    const { vars } = await this.ready
    const [type, name, guild] = scope
    const op = desc ? "$gt" : "$lt"
    return vars.countDocuments(
      { type, name, guild, $and: [live(now), { $or: [{ value: { [op]: value } }, { value, id: { [op]: id } }] }] },
      await this.session(),
    )
  }

  async count(scope: Scope, now: number): Promise<number> {
    const { vars } = await this.ready
    const [type, name, guild] = scope
    return vars.countDocuments({ type, name, guild, value: NUM, ...live(now) }, await this.session())
  }

  async find(filter: Filter, now: number): Promise<Row[]> {
    const { vars } = await this.ready
    return vars
      .find(this.query(filter, now), { projection: HIDE, ...(await this.session()) })
      .sort({ type: 1, name: 1, guild: 1, id: 1 })
      .toArray()
  }

  async deleteWhere(filter: Filter, now: number): Promise<number> {
    const { vars } = await this.ready
    return (await vars.deleteMany(this.query(filter, now), await this.session())).deletedCount
  }

  async wipe(): Promise<void> {
    const { vars, kv } = await this.ready
    await vars.deleteMany({}, await this.session())
    await kv.deleteMany({}, await this.session())
  }

  async kvGet(key: string, now: number): Promise<KvRow | undefined> {
    const { kv } = await this.ready
    const r = await kv.findOne({ _id: key, ...live(now) }, await this.session())
    return r ? { key: r._id, value: r.value, kind: r.kind, expires: r.expires } : undefined
  }

  async kvPut(r: KvRow): Promise<void> {
    const { kv } = await this.ready
    await kv.updateOne(
      { _id: r.key },
      { $set: { value: r.value, kind: r.kind, expires: r.expires } },
      { upsert: true, ...(await this.session()) },
    )
  }

  async kvDelete(key: string): Promise<boolean> {
    const { kv } = await this.ready
    return (await kv.deleteOne({ _id: key }, await this.session())).deletedCount > 0
  }

  async kvList(prefix: string, now: number): Promise<KvRow[]> {
    const { kv } = await this.ready
    const rows = await kv
      .find({ _id: { $regex: `^${escapeRegex(prefix)}` }, ...live(now) }, await this.session())
      .sort({ _id: 1 })
      .toArray()
    return rows.map((r) => ({ key: r._id, value: r.value, kind: r.kind, expires: r.expires }))
  }

  async sweep(now: number): Promise<void> {
    const { vars, kv } = await this.ready
    await vars.deleteMany({ expires: { $ne: 0, $lte: now } })
    await kv.deleteMany({ expires: { $ne: 0, $lte: now } })
  }

  async transaction<T>(fn: () => MaybePromise<T>, outcome: TxOutcome = {}): Promise<T> {
    const { client } = await this.ready
    // MongoDB has no savepoints: a nested transaction is part of the outer one, and a standalone server has
    // no transactions at all. Either way what fn wrote before it failed stays.
    if (!this.transactions || (await settledCurrent(this.tx.getStore()))) {
      try {
        return await fn()
      } catch (e) {
        outcome.rolledBack = false
        throw e
      }
    }
    const session = client.startSession()
    const held: Held<ClientSession> = { handle: session, state: "open" }
    try {
      session.startTransaction()
      const result = await this.tx.run(held, fn)
      await commitWith(held, () => session.commitTransaction())
      return result
    } catch (e) {
      held.state = "rolledBack"
      outcome.rolledBack = true
      await session.abortTransaction().catch(() => {})
      throw e
    } finally {
      await session.endSession()
    }
  }

  async close(): Promise<void> {
    const ready = await this.ready.catch(() => undefined)
    await ready?.client.close()
  }
}

/** Rows that match a filter, the way the SQL and MongoDB backends match them, for stores without queries. */
const matches = (f: Filter, r: Row): boolean => {
  if (f.type && r.type !== f.type) return false
  if (f.name && !(f.name.includes("%") ? like(f.name).test(r.name) : r.name === f.name)) return false
  if (f.id && r.id !== f.id) return false
  if (f.guildId && r.guild !== f.guildId) return false
  if (!f.value) return true
  const text = String(r.value)
  if (f.value.includes("%")) return like(f.value).test(text)
  const n = filterNumber(f.value)
  return n !== undefined && typeof r.value === "number" ? r.value === n : text === f.value
}

const alive = (expires: number, now: number) => expires === 0 || expires > now

/** Runs fn without a transaction: stores without rollback keep what it wrote before it failed. */
const noRollback = async <T>(fn: () => MaybePromise<T>, outcome: TxOutcome): Promise<T> => {
  try {
    return await fn()
  } catch (e) {
    outcome.rolledBack = false
    throw e
  }
}

type RedisSend = (args: string[]) => Promise<unknown>

const redisConnect = async (url: string): Promise<{ send: RedisSend; close(): Promise<unknown> }> => {
  if ("Bun" in globalThis) {
    const client = new Bun.RedisClient(url)
    return { send: ([cmd, ...args]) => client.send(cmd as string, args), close: async () => client.close() }
  }
  const { createClient } = await load("redis", () => import("redis"))
  const client = createClient({ url })
  // failed commands reject on their own; without a listener a dropped connection would crash the process
  client.on("error", () => {})
  await client.connect()
  return { send: (args) => client.sendCommand(args), close: () => client.close() }
}

/** key parts without the characters Redis treats specially in keys and patterns (glob, hash tags) */
const esc = (s: string) => s.replace(/[%:*?[\]\\{}]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`)
const unesc = (s: string) => s.replace(/%([0-9A-F]{2})/g, (_, h: string) => String.fromCharCode(Number.parseInt(h, 16)))

const LUA_DEAD = "local function dead(e, now) return e ~= '0' and tonumber(e) <= tonumber(now) end\n"

/** KEYS row, scope, expiring in scope, expiring; ARGV id, value, numeric, kind, expires */
const LUA_PUT = `redis.call('HSET', KEYS[1], 'v', ARGV[2], 'n', ARGV[3], 'k', ARGV[4], 'e', ARGV[5])
if ARGV[3] == '1' then redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1]) else redis.call('ZREM', KEYS[2], ARGV[1]) end
if ARGV[5] == '0' then redis.call('ZREM', KEYS[3], ARGV[1]) redis.call('ZREM', KEYS[4], KEYS[1])
else redis.call('ZADD', KEYS[3], ARGV[5], ARGV[1]) redis.call('ZADD', KEYS[4], ARGV[5], KEYS[1]) end`

/** same KEYS; ARGV id, now, "live" or "dead": drops the row only if it is that */
const LUA_DROP = `${LUA_DEAD}local e = redis.call('HGET', KEYS[1], 'e')
if not e then redis.call('ZREM', KEYS[4], KEYS[1]) return 0 end
if dead(e, ARGV[2]) ~= (ARGV[3] == 'dead') then return 0 end
redis.call('DEL', KEYS[1]) redis.call('ZREM', KEYS[2], ARGV[1]) redis.call('ZREM', KEYS[3], ARGV[1]) redis.call('ZREM', KEYS[4], KEYS[1])
return 1`

/** same KEYS; ARGV id, initial, amount, now. The value as text, or nil when it is not a number. */
const LUA_INCR = `${LUA_DEAD}local e = redis.call('HGET', KEYS[1], 'e')
if not e or dead(e, ARGV[4]) then
  redis.call('HSET', KEYS[1], 'v', ARGV[2], 'n', '1', 'k', '0', 'e', '0')
  redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1]) redis.call('ZREM', KEYS[3], ARGV[1]) redis.call('ZREM', KEYS[4], KEYS[1])
  return ARGV[2]
end
if redis.call('HGET', KEYS[1], 'n') ~= '1' then return false end
local s = redis.call('ZINCRBY', KEYS[2], ARGV[3], ARGV[1])
redis.call('HSET', KEYS[1], 'v', s, 'k', '0')
return s`

/** same KEYS; ARGV id, expires, now */
const LUA_EXPIRE = `${LUA_DEAD}local e = redis.call('HGET', KEYS[1], 'e')
if not e or dead(e, ARGV[3]) then return 0 end
redis.call('HSET', KEYS[1], 'e', ARGV[2])
if ARGV[2] == '0' then redis.call('ZREM', KEYS[3], ARGV[1]) redis.call('ZREM', KEYS[4], KEYS[1])
else redis.call('ZADD', KEYS[3], ARGV[2], ARGV[1]) redis.call('ZADD', KEYS[4], ARGV[2], KEYS[1]) end
return 1`

/** KEYS scope, expiring in scope; ARGV desc, limit, offset, now. id, score, id, score, ... */
const LUA_TOP = `local gone = {}
for _, id in ipairs(redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[4])) do gone[id] = true end
local out, skip, want, from = {}, tonumber(ARGV[3]), tonumber(ARGV[2]), 0
local cmd = ARGV[1] == '1' and 'ZREVRANGE' or 'ZRANGE'
while want > 0 do
  local page = redis.call(cmd, KEYS[1], from, from + 199, 'WITHSCORES')
  if #page == 0 then break end
  for i = 1, #page, 2 do
    if want > 0 and not gone[page[i]] then
      if skip > 0 then skip = skip - 1 else out[#out + 1] = page[i] out[#out + 1] = page[i + 1] want = want - 1 end
    end
  end
  from = from + 200
end
return out`

/** KEYS scope, expiring in scope; ARGV id, value, desc, now. Live rows ahead of (value, id). */
const LUA_RANK = `local function before(a, b)
  for i = 1, math.min(#a, #b) do
    local x, y = string.byte(a, i), string.byte(b, i)
    if x ~= y then return x < y end
  end
  return #a < #b
end
local id, v, desc = ARGV[1], tonumber(ARGV[2]), ARGV[3] == '1'
local function ahead(s, other)
  s = tonumber(s)
  if desc then return s > v or (s == v and before(id, other)) end
  return s < v or (s == v and before(other, id))
end
local n
local mine = redis.call('ZSCORE', KEYS[1], id)
if mine and tonumber(mine) == v then
  n = desc and redis.call('ZREVRANK', KEYS[1], id) or redis.call('ZRANK', KEYS[1], id)
else
  n = desc and redis.call('ZCOUNT', KEYS[1], '(' .. ARGV[2], '+inf') or redis.call('ZCOUNT', KEYS[1], '-inf', '(' .. ARGV[2])
  for _, o in ipairs(redis.call('ZRANGEBYSCORE', KEYS[1], ARGV[2], ARGV[2])) do if ahead(ARGV[2], o) then n = n + 1 end end
end
for _, o in ipairs(redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[4])) do
  local s = redis.call('ZSCORE', KEYS[1], o)
  if s and ahead(s, o) then n = n - 1 end
end
return n`

/** KEYS scope, expiring in scope; ARGV now */
const LUA_COUNT = `local n = redis.call('ZCARD', KEYS[1])
for _, o in ipairs(redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[1])) do
  if redis.call('ZSCORE', KEYS[1], o) then n = n - 1 end
end
return n`

/** KEYS kv, expiring; ARGV value, numeric, kind, expires */
const LUA_KV_PUT = `redis.call('HSET', KEYS[1], 'v', ARGV[1], 'n', ARGV[2], 'k', ARGV[3], 'e', ARGV[4])
if ARGV[4] == '0' then redis.call('ZREM', KEYS[2], KEYS[1]) else redis.call('ZADD', KEYS[2], ARGV[4], KEYS[1]) end`

/** KEYS kv, expiring; ARGV now, or nothing to drop it whatever its expiry */
const LUA_KV_DROP = `${LUA_DEAD}local e = redis.call('HGET', KEYS[1], 'e')
if not e then redis.call('ZREM', KEYS[2], KEYS[1]) return 0 end
if ARGV[1] and not dead(e, ARGV[1]) then return 0 end
redis.call('DEL', KEYS[1]) redis.call('ZREM', KEYS[2], KEYS[1])
return 1`

const RP = "defeatdb:"

/**
 * Redis (or Valkey, Dragonfly, ...). A row is a hash; numeric rows are also in a sorted set per leaderboard,
 * and rows with an expiry in a sorted set by expiry. Every write is one Lua script, so it is atomic.
 */
export class RedisBackend implements Backend {
  /** Redis has no rollback: a failed $dbTransaction keeps what it wrote. */
  readonly transactions = false
  private readonly ready: Promise<{ send: RedisSend; close(): Promise<unknown> }>

  constructor(url: string) {
    this.ready = redisConnect(url)
    this.ready.catch(() => {})
  }

  private async send(...args: string[]) {
    return (await this.ready).send(args)
  }

  private keys = ([type, name, guild, id]: Key) => {
    const scope = [type, name, guild].map(esc).join(":")
    return [`${RP}v:${scope}:${esc(id)}`, `${RP}z:${scope}`, `${RP}e:${scope}`, `${RP}x`]
  }

  private script = (lua: string, keys: string[], args: (string | number)[]) =>
    this.send("EVAL", lua, String(keys.length), ...keys, ...args.map(String))

  /** every key matching a pattern; ponytail: SCAN walks the whole keyspace, fine for a database the bot owns */
  private async scan(match: string): Promise<string[]> {
    const keys = new Set<string>()
    let cursor = "0"
    do {
      const [next, batch] = (await this.send("SCAN", cursor, "MATCH", match, "COUNT", "1000")) as [string, string[]]
      cursor = String(next)
      for (const k of batch) keys.add(k)
    } while (cursor !== "0")
    return [...keys]
  }

  /** [value, kind, expires] of a hash, if there is one */
  private async read(key: string): Promise<[unknown, number, number] | undefined> {
    const [v, n, k, e] = (await this.send("HMGET", key, "v", "n", "k", "e")) as (string | null)[]
    if (e == null) return undefined
    return [n === "1" ? Number(v) : v, Number(k), Number(e)]
  }

  async row(key: Key, now: number): Promise<Row | undefined> {
    const r = await this.read(this.keys(key)[0] as string)
    if (!r || !alive(r[2], now)) return undefined
    const [type, name, guild, id] = key
    return { type, name, guild, id, value: r[0], kind: r[1], expires: r[2] }
  }

  async put(r: Row): Promise<void> {
    const num = typeof r.value === "number"
    await this.script(LUA_PUT, this.keys([r.type, r.name, r.guild, r.id]), [
      r.id,
      String(r.value),
      num ? "1" : "0",
      r.kind,
      r.expires,
    ])
  }

  async remove(key: Key, now: number): Promise<boolean> {
    return Number(await this.script(LUA_DROP, this.keys(key), [key[3], now, "live"])) > 0
  }

  async increment(key: Key, initial: number, amount: number, now: number): Promise<number | undefined> {
    const r = await this.script(LUA_INCR, this.keys(key), [key[3], String(initial), String(amount), now])
    return r == null ? undefined : Number(r)
  }

  async expire(key: Key, expires: number, now: number): Promise<boolean> {
    return Number(await this.script(LUA_EXPIRE, this.keys(key), [key[3], expires, now])) > 0
  }

  async leaderboard(scope: Scope, desc: boolean, limit: number, offset: number, now: number) {
    const [, z, ze] = this.keys([...scope, ""])
    const flat = (await this.script(LUA_TOP, [z, ze] as string[], [desc ? "1" : "0", limit, offset, now])) as string[]
    const rows: { id: string; value: number }[] = []
    for (let i = 0; i < flat.length; i += 2) rows.push({ id: flat[i] as string, value: Number(flat[i + 1]) })
    return rows
  }

  async rank(scope: Scope, id: string, value: number, desc: boolean, now: number): Promise<number> {
    const [, z, ze] = this.keys([...scope, ""])
    return Number(await this.script(LUA_RANK, [z, ze] as string[], [id, String(value), desc ? "1" : "0", now]))
  }

  async count(scope: Scope, now: number): Promise<number> {
    const [, z, ze] = this.keys([...scope, ""])
    return Number(await this.script(LUA_COUNT, [z, ze] as string[], [now]))
  }

  async find(filter: Filter, now: number): Promise<Row[]> {
    const exact = filter.name?.includes("%") ? undefined : filter.name
    const parts = [filter.type, exact, filter.guildId, filter.id].map((p) => (p ? esc(p) : "*"))
    const keys = await this.scan(`${RP}v:${parts.join(":")}`)
    const rows = await Promise.all(
      keys.map(async (k): Promise<Row | undefined> => {
        const r = await this.read(k)
        const [type, name, guild, id] = k
          .slice(RP.length + 2)
          .split(":")
          .map(unesc) as Key
        return r && alive(r[2], now) ? { type, name, guild, id, value: r[0], kind: r[1], expires: r[2] } : undefined
      }),
    )
    return rows
      .filter((r): r is Row => !!r && matches(filter, r))
      .sort((a, b) => {
        for (const k of ["type", "name", "guild", "id"] as const) if (a[k] !== b[k]) return a[k] < b[k] ? -1 : 1
        return 0
      })
  }

  async deleteWhere(filter: Filter, now: number): Promise<number> {
    const rows = await this.find(filter, now)
    const gone = await Promise.all(rows.map((r) => this.remove([r.type, r.name, r.guild, r.id], now)))
    return gone.filter(Boolean).length
  }

  async wipe(): Promise<void> {
    const keys = await this.scan(`${RP}*`)
    for (let i = 0; i < keys.length; i += 500) await this.send("DEL", ...keys.slice(i, i + 500))
  }

  async kvGet(key: string, now: number): Promise<KvRow | undefined> {
    const r = await this.read(`${RP}k:${esc(key)}`)
    return r && alive(r[2], now) ? { key, value: r[0], kind: r[1], expires: r[2] } : undefined
  }

  async kvPut(r: KvRow): Promise<void> {
    const num = typeof r.value === "number"
    await this.script(
      LUA_KV_PUT,
      [`${RP}k:${esc(r.key)}`, `${RP}x`],
      [String(r.value), num ? "1" : "0", r.kind, r.expires],
    )
  }

  async kvDelete(key: string): Promise<boolean> {
    return Number(await this.script(LUA_KV_DROP, [`${RP}k:${esc(key)}`, `${RP}x`], [])) > 0
  }

  async kvList(prefix: string, now: number): Promise<KvRow[]> {
    const keys = await this.scan(`${RP}k:${esc(prefix)}*`)
    const rows = await Promise.all(keys.map((k) => this.kvGet(unesc(k.slice(RP.length + 2)), now)))
    return rows.filter((r): r is KvRow => !!r).sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0))
  }

  async sweep(now: number): Promise<void> {
    for (;;) {
      const due = (await this.send("ZRANGEBYSCORE", `${RP}x`, "-inf", String(now), "LIMIT", "0", "500")) as string[]
      for (const k of due) {
        if (k.startsWith(`${RP}k:`)) await this.script(LUA_KV_DROP, [k, `${RP}x`], [now])
        else {
          const key = k
            .slice(RP.length + 2)
            .split(":")
            .map(unesc) as Key
          await this.script(LUA_DROP, this.keys(key), [key[3], now, "dead"])
        }
      }
      if (due.length < 500) return
    }
  }

  transaction<T>(fn: () => MaybePromise<T>, outcome: TxOutcome = {}): Promise<T> {
    return noRollback(fn, outcome)
  }

  async close(): Promise<void> {
    const ready = await this.ready.catch(() => undefined)
    await ready?.close()
  }
}

type KvKey = readonly (string | number)[]
type KvEntry = { key: KvKey; value: unknown; versionstamp: string | null }
type KvAtomic = {
  check(...c: { key: KvKey; versionstamp: string | null }[]): KvAtomic
  set(key: KvKey, value: unknown): KvAtomic
  delete(key: KvKey): KvAtomic
  commit(): Promise<{ ok: boolean }>
}
type DenoKv = {
  get(key: KvKey): Promise<KvEntry>
  list(selector: { prefix: KvKey; start?: KvKey; end?: KvKey }, options?: { reverse?: boolean }): AsyncIterable<KvEntry>
  atomic(): KvAtomic
  delete(key: KvKey): Promise<void>
  close(): void
}

/**
 * V8's serialization of a string, the only kind of value DefeatDB keeps in Deno KV. Bun has no V8 to serialize
 * with, and Node's refuses what a newer Deno wrote (format 16): read on its own, the string is the same.
 */
const v8String = {
  encodeV8: (s: unknown): Uint8Array => {
    const text = String(s)
    // one byte a character when every one fits (Latin-1), two otherwise (UTF-16), as V8 does
    const wide = /[\u0100-\uffff]/.test(text)
    const varint: number[] = []
    for (let n = text.length * (wide ? 2 : 1); ; n >>>= 7) {
      if (n < 0x80) {
        varint.push(n)
        break
      }
      varint.push((n & 0x7f) | 0x80)
    }
    const head = [0xff, 0x0f, wide ? 0x63 : 0x22, ...varint]
    const out = new Uint8Array(head.length + text.length * (wide ? 2 : 1))
    out.set(head)
    if (!wide) for (let i = 0; i < text.length; i++) out[head.length + i] = text.charCodeAt(i)
    else
      for (let i = 0; i < text.length; i++) {
        const c = text.charCodeAt(i)
        out[head.length + 2 * i] = c & 0xff
        out[head.length + 2 * i + 1] = c >> 8
      }
    return out
  },
  decodeV8: (b: Uint8Array): unknown => {
    let i = 2
    while (b[i] === 0) i++ // padding
    const tag = b[i++]
    let n = 0
    for (let shift = 0; ; shift += 7) {
      const byte = b[i++] as number
      n += (byte & 0x7f) * 2 ** shift
      if (byte < 0x80) break
    }
    const body = b.subarray(i, i + n)
    if (tag === 0x22) {
      let s = ""
      for (const c of body) s += String.fromCharCode(c)
      return s // Latin-1
    }
    if (tag === 0x53) return new TextDecoder().decode(body)
    if (tag === 0x63) return new TextDecoder("utf-16le").decode(body)
    throw new DefeatError("Deno KV: this value was not written by DefeatDB")
  },
}

const openDenoKv = async (url: string): Promise<DenoKv> => {
  const path = url.slice(url.indexOf(":") + 1) || undefined
  const deno = (globalThis as { Deno?: { openKv?: (path?: string) => Promise<DenoKv> } }).Deno
  if (deno?.openKv) return deno.openKv(path)
  if (deno)
    throw new DefeatError('Deno KV is unstable in Deno: run with --unstable-kv, or add "kv" to "unstable" in deno.json')
  if (!path) throw new DefeatError("Outside Deno, a denokv: URL needs a path, :memory: or a KV Connect URL")
  const { openKv } = await load("@deno/kv", () => import("@deno/kv"))
  return openKv(path, v8String) as unknown as Promise<DenoKv>
}

type KvStored = { v: unknown; k: number; e: number }
const R = "defeatdb"
/** Deno KV keeps -0 and 0 apart in keys */
const part = (n: number) => n + 0

/**
 * Deno KV (Deno, Deno Deploy, or a local file through @deno/kv). Numeric rows are also indexed by value per
 * leaderboard, and rows with an expiry by expiry. Writes check the versionstamp they read and retry, so they
 * are atomic.
 */
export class DenoKvBackend implements Backend {
  /** Deno KV has no rollback: a failed $dbTransaction keeps what it wrote. */
  readonly transactions = false
  private readonly ready: Promise<DenoKv>

  constructor(url: string) {
    this.ready = openDenoKv(url)
    this.ready.catch(() => {})
  }

  private static parse(e: KvEntry): KvStored | undefined {
    return typeof e.value === "string" ? (JSON.parse(e.value) as KvStored) : undefined
  }

  /** index keys (and values) a stored row or kv entry has */
  private static indexes(main: KvKey, s: KvStored | undefined): [KvKey, string][] {
    if (!s) return []
    const out: [KvKey, string][] = []
    if (main[1] === "v" && typeof s.v === "number") {
      const [, , type, name, guild, id] = main as string[]
      out.push([[R, "z", type, name, guild, part(s.v), id] as KvKey, String(s.e)])
    }
    if (s.e) out.push([[R, "x", s.e, ...main.slice(1)], ""])
    return out
  }

  /**
   * Reads the entry at main, lets f decide (undefined: leave it, null: delete, else the new value), and writes
   * it with its indexes if nothing changed it in between; otherwise tries again.
   */
  private async update<T>(main: KvKey, f: (old: KvStored | undefined) => [KvStored | null | undefined, T]): Promise<T> {
    const kv = await this.ready
    for (;;) {
      const entry = await kv.get(main)
      const old = DenoKvBackend.parse(entry)
      const [next, result] = f(old)
      if (next === undefined) return result
      const fresh = DenoKvBackend.indexes(main, next ?? undefined)
      const kept = new Set(fresh.map(([k]) => JSON.stringify(k)))
      const op = kv.atomic().check(entry)
      for (const [k] of DenoKvBackend.indexes(main, old)) if (!kept.has(JSON.stringify(k))) op.delete(k)
      for (const [k, v] of fresh) op.set(k, v)
      if (next) op.set(main, JSON.stringify(next))
      else op.delete(main)
      const done = await op.commit().catch((e: unknown) => {
        // a local file written by several processes or handles at once: wait for the lock, like busy_timeout
        if (/database is locked/i.test(String(e)))
          return new Promise<{ ok: false }>((r) => setTimeout(r, 5 + Math.random() * 20, { ok: false }))
        throw e
      })
      if (done.ok) return result
    }
  }

  private async *entries(prefix: KvKey, options?: { reverse?: boolean }, start?: KvKey) {
    yield* (await this.ready).list(start ? { prefix, start } : { prefix }, options)
  }

  async row(key: Key, now: number): Promise<Row | undefined> {
    const s = DenoKvBackend.parse(await (await this.ready).get([R, "v", ...key]))
    if (!s || !alive(s.e, now)) return undefined
    const [type, name, guild, id] = key
    return { type, name, guild, id, value: s.v, kind: s.k, expires: s.e }
  }

  async put(r: Row): Promise<void> {
    await this.update([R, "v", r.type, r.name, r.guild, r.id], () => [
      { v: r.value, k: r.kind, e: r.expires },
      undefined,
    ])
  }

  remove(key: Key, now: number): Promise<boolean> {
    return this.update([R, "v", ...key], (old) => (old && alive(old.e, now) ? [null, true] : [undefined, false]))
  }

  increment(key: Key, initial: number, amount: number, now: number): Promise<number | undefined> {
    return this.update([R, "v", ...key], (old): [KvStored | undefined, number | undefined] => {
      if (!old || !alive(old.e, now)) return [{ v: initial, k: 0, e: 0 }, initial]
      if (typeof old.v !== "number") return [undefined, undefined]
      const v = old.v + amount
      return [{ v, k: 0, e: old.e }, v]
    })
  }

  expire(key: Key, expires: number, now: number): Promise<boolean> {
    return this.update([R, "v", ...key], (old) =>
      old && alive(old.e, now) ? [{ ...old, e: expires }, true] : [undefined, false],
    )
  }

  /** live rows of a leaderboard, best first */
  private async *ranked(scope: Scope, desc: boolean, now: number) {
    for await (const e of this.entries([R, "z", ...scope], { reverse: desc })) {
      if (alive(Number(e.value), now)) yield { id: e.key[6] as string, value: e.key[5] as number }
    }
  }

  async leaderboard(scope: Scope, desc: boolean, limit: number, offset: number, now: number) {
    const rows: { id: string; value: number }[] = []
    if (limit <= 0) return rows
    for await (const r of this.ranked(scope, desc, now)) {
      if (offset > 0) offset--
      else if (rows.push(r) >= limit) break
    }
    return rows
  }

  async rank(scope: Scope, id: string, value: number, desc: boolean, now: number): Promise<number> {
    const kv = await this.ready
    const prefix = [R, "z", ...scope]
    const at = [...prefix, part(value), id]
    // the rows ahead, in Deno KV's own key order: before (value, id) ascending, after it descending
    const ahead = kv.list(desc ? { prefix, start: at } : { prefix, end: at })
    let n = 0
    for await (const e of ahead) {
      if (alive(Number(e.value), now) && !(e.key[5] === part(value) && e.key[6] === id)) n++
    }
    return n
  }

  /** ponytail: walks the whole leaderboard; keep a counter if boards grow past a few hundred thousand rows */
  async count(scope: Scope, now: number): Promise<number> {
    let n = 0
    for await (const _ of this.ranked(scope, false, now)) n++
    return n
  }

  async find(filter: Filter, now: number): Promise<Row[]> {
    const exact = filter.name?.includes("%") ? undefined : filter.name
    const lead: string[] = []
    for (const p of [filter.type, exact, filter.guildId, filter.id]) {
      if (!p) break
      lead.push(p)
    }
    const rows: Row[] = []
    for await (const e of this.entries([R, "v", ...lead])) {
      const s = DenoKvBackend.parse(e)
      const [type, name, guild, id] = e.key.slice(2) as Key
      const r = s && { type, name, guild, id, value: s.v, kind: s.k, expires: s.e }
      if (r && alive(r.expires, now) && matches(filter, r)) rows.push(r)
    }
    return rows
  }

  async deleteWhere(filter: Filter, now: number): Promise<number> {
    let n = 0
    for (const r of await this.find(filter, now)) if (await this.remove([r.type, r.name, r.guild, r.id], now)) n++
    return n
  }

  async wipe(): Promise<void> {
    const kv = await this.ready
    let keys: KvKey[] = []
    const flush = async () => {
      const op = kv.atomic()
      for (const k of keys) op.delete(k)
      await op.commit()
      keys = []
    }
    for await (const e of this.entries([R])) if (keys.push(e.key) >= 100) await flush()
    await flush()
  }

  async kvGet(key: string, now: number): Promise<KvRow | undefined> {
    const s = DenoKvBackend.parse(await (await this.ready).get([R, "k", key]))
    return s && alive(s.e, now) ? { key, value: s.v, kind: s.k, expires: s.e } : undefined
  }

  async kvPut(r: KvRow): Promise<void> {
    await this.update([R, "k", r.key], () => [{ v: r.value, k: r.kind, e: r.expires }, undefined])
  }

  kvDelete(key: string): Promise<boolean> {
    return this.update([R, "k", key], (old) => (old ? [null, true] : [undefined, false]))
  }

  async kvList(prefix: string, now: number): Promise<KvRow[]> {
    const rows: KvRow[] = []
    for await (const e of this.entries([R, "k"], undefined, [R, "k", prefix])) {
      const key = e.key[2] as string
      if (!key.startsWith(prefix)) break
      const s = DenoKvBackend.parse(e)
      if (s && alive(s.e, now)) rows.push({ key, value: s.v, kind: s.k, expires: s.e })
    }
    return rows
  }

  async sweep(now: number): Promise<void> {
    const kv = await this.ready
    for await (const e of this.entries([R, "x"])) {
      const expires = e.key[2] as number
      if (expires > now) return
      const main = [R, ...e.key.slice(3)]
      const dropped = await this.update(main, (old) => (old?.e === expires ? [null, true] : [undefined, false]))
      // an index entry left behind by a row that changed since
      if (!dropped) await kv.delete(e.key)
    }
  }

  transaction<T>(fn: () => MaybePromise<T>, outcome: TxOutcome = {}): Promise<T> {
    return noRollback(fn, outcome)
  }

  async close(): Promise<void> {
    ;(await this.ready.catch(() => undefined))?.close()
  }
}

export const openUrl = (url: string): Backend => {
  const scheme = url.slice(0, Math.max(0, url.indexOf(":")))
  if (scheme === "postgres" || scheme === "postgresql") return new SqlBackend(url, "pg")
  if (scheme === "mysql" || scheme === "mariadb") return new SqlBackend(url, "mysql")
  if (scheme === "libsql" || scheme === "file") return new SqlBackend(url, "sqlite")
  if (scheme === "mongodb" || scheme === "mongodb+srv") return new MongoBackend(url)
  if (scheme === "redis" || scheme === "rediss") return new RedisBackend(url)
  if (scheme === "denokv") return new DenoKvBackend(url)
  throw new DefeatError(
    `Unsupported database URL scheme "${scheme}", use postgres://, mysql://, mariadb://, libsql://, file:, mongodb://, redis:// or denokv:`,
  )
}

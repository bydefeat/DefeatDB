import { AsyncLocalStorage } from "node:async_hooks"
import { createRequire } from "node:module"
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
  removeRows?(rows: Row[], now: number): Promise<Row[]>
  check?(row: Row | KvRow): void
  wipe(): MaybePromise<void>
  kvGet(key: string, now: number): MaybePromise<KvRow | undefined>
  kvPut(row: KvRow): MaybePromise<void>
  kvDelete(key: string): MaybePromise<boolean>
  kvList(prefix: string, now: number): MaybePromise<KvRow[]>
  sweep(now: number): MaybePromise<void>
  transaction<T>(fn: () => MaybePromise<T>, outcome?: TxOutcome): MaybePromise<T>
  close(): MaybePromise<void>
}

export type TxOutcome = { rolledBack?: boolean }

let sqlite:
  | {
      Database?: new (path: string, o: object) => Driver
      DatabaseSync?: new (path: string) => Driver
    }
  | undefined

export const openSqlite = (path: string): Driver => {
  sqlite ??= createRequire(import.meta.url)("Bun" in globalThis ? "bun:sqlite" : "node:sqlite")
  const m = sqlite as NonNullable<typeof sqlite>
  return m.Database
    ? new m.Database(path, { create: true, strict: true })
    : new (m.DatabaseSync as new (path: string) => Driver)(path)
}

const reconnecting = <T>(open: () => Promise<T>): ((retry?: boolean) => Promise<T>) => {
  let current: Promise<T> | undefined
  let retryAt = 0
  let wait = 500
  return (retry = true) => {
    if (current && !(retry && retryAt && Date.now() >= retryAt)) return current
    retryAt = 0
    const attempt = open()
    current = attempt
    attempt.then(
      () => {
        wait = 500
      },
      () => {
        retryAt = Date.now() + wait
        wait = Math.min(wait * 2, 30_000)
      },
    )
    return attempt
  }
}

const LIVE = "(expires = 0 OR expires > ?)"
const KEY = "type = ? AND name = ? AND guild = ? AND id = ?"
const EXPIRED = "expires != 0 AND expires <= ?"
const SWEEP = "(expires < 0 OR (expires > 0 AND expires <= ?))"

export const filterNumber = (v: string): number | undefined => {
  if (!/^-?(\d+(\.\d*)?|\.\d+)(e[+-]?\d+)?$/i.test(v)) return undefined
  const n = Number(v)
  return Number.isFinite(n) ? n : undefined
}

const where = (f: Filter, now: number, valueText: string, valueNum: string, fold = false): [string, unknown[]] => {
  const parts = [LIVE]
  const params: unknown[] = [now]
  const add = (cond: string, v: unknown) => {
    parts.push(cond)
    params.push(v)
  }
  const match = (col: string, v: string) =>
    v.includes("%")
      ? add(`${fold ? `LOWER(${col}) LIKE LOWER(?)` : `${col} LIKE ?`} ESCAPE '!'`, v.replaceAll("!", "!!"))
      : add(`${col} = ?`, v)
  if (f.type) add("type = ?", f.type)
  if (f.name) match("name", f.name)
  if (f.id) add("id = ?", f.id)
  if (f.guildId) add("guild = ?", f.guildId)
  if (f.value) {
    const n = f.value.includes("%") ? undefined : filterNumber(f.value)
    if (n === undefined) match(valueText, f.value)
    else {
      parts.push(`(${valueNum} = ? OR (${valueNum} IS NULL AND ${valueText} = ?))`)
      params.push(n, f.value)
    }
  }
  return [parts.join(" AND "), params]
}

const NUMERIC = "typeof(value) IN ('integer','real')"
const SQLITE_NUM = `CASE WHEN ${NUMERIC} THEN value END`
const SQLITE_TEXT =
  "CASE WHEN typeof(value) = 'real' AND value = CAST(value AS INTEGER) THEN CAST(CAST(value AS INTEGER) AS TEXT) ELSE CAST(value AS TEXT) END"
const UPSERT_VAR =
  "INSERT INTO vars (type, name, guild, id, value, kind, expires) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO UPDATE SET value = excluded.value, kind = excluded.kind, expires = excluded.expires"
const UPSERT_KV =
  "INSERT INTO kv (key, value, kind, expires) VALUES (?, ?, ?, ?) ON CONFLICT DO UPDATE SET value = excluded.value, kind = excluded.kind, expires = excluded.expires"

export class SqliteBackend implements Backend {
  private readonly statements = new Map<string, Statement>()
  private depth = 0
  private readonly owner = new AsyncLocalStorage<object>()
  private holder?: object
  private gate?: Promise<void>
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
      CREATE INDEX IF NOT EXISTS vars_expires ON vars (expires);
      CREATE TABLE IF NOT EXISTS kv (
        key TEXT PRIMARY KEY, value NOT NULL, kind INTEGER NOT NULL, expires INTEGER NOT NULL
      ) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS kv_expires ON kv (expires);
    `)
  }

  private write<T>(f: () => T): MaybePromise<T> {
    return !this.gate || this.owner.getStore() === this.holder ? f() : this.gate.then(() => this.write(f))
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

  put(r: Row): MaybePromise<void> {
    return this.write(() => {
      this.sql(UPSERT_VAR).run(r.type, r.name, r.guild, r.id, r.value, r.kind, r.expires)
    })
  }

  remove(key: Key, now: number): MaybePromise<boolean> {
    return this.write(() => Number(this.sql(`DELETE FROM vars WHERE ${KEY} AND ${LIVE}`).run(...key, now).changes) > 0)
  }

  increment(key: Key, initial: number, amount: number, now: number): MaybePromise<number | undefined> {
    return this.write(() => this.add(key, initial, amount, now))
  }

  private add(key: Key, initial: number, amount: number, now: number): number | undefined {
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

  expire(key: Key, expires: number, now: number): MaybePromise<boolean> {
    return this.write(
      () =>
        Number(this.sql(`UPDATE vars SET expires = ? WHERE ${KEY} AND ${LIVE}`).run(expires, ...key, now).changes) > 0,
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

  deleteWhere(filter: Filter, now: number): MaybePromise<number> {
    const [cond, params] = where(filter, now, SQLITE_TEXT, SQLITE_NUM)
    return this.write(() => Number(this.sql(`DELETE FROM vars WHERE ${cond}`).run(...params).changes))
  }

  wipe(): MaybePromise<void> {
    return this.write(() => this.driver.exec("DELETE FROM vars; DELETE FROM kv"))
  }

  kvGet(key: string, now: number): KvRow | undefined {
    return (this.sql(`SELECT * FROM kv WHERE key = ? AND ${LIVE}`).get(key, now) ?? undefined) as KvRow | undefined
  }

  kvPut(r: KvRow): MaybePromise<void> {
    return this.write(() => {
      this.sql(UPSERT_KV).run(r.key, r.value, r.kind, r.expires)
    })
  }

  kvDelete(key: string): MaybePromise<boolean> {
    return this.write(() => Number(this.sql("DELETE FROM kv WHERE key = ?").run(key).changes) > 0)
  }

  kvList(prefix: string, now: number): KvRow[] {
    return this.sql(`SELECT * FROM kv WHERE substr(key, 1, length(?)) = ? AND ${LIVE} ORDER BY key`).all(
      prefix,
      prefix,
      now,
    ) as KvRow[]
  }

  sweep(now: number): MaybePromise<void> {
    return this.write(() => {
      this.sql(`DELETE FROM vars WHERE ${SWEEP}`).run(now)
      this.sql(`DELETE FROM kv WHERE ${SWEEP}`).run(now)
    })
  }

  transaction<T>(fn: () => MaybePromise<T>, outcome: TxOutcome = {}): MaybePromise<T> {
    if (this.gate && this.owner.getStore() !== this.holder) return this.gate.then(() => this.transaction(fn, outcome))
    const outer = this.depth === 0
    const name = `t${this.depth}`
    const undo = (e: unknown): never => {
      try {
        this.driver.exec(outer ? "ROLLBACK" : `ROLLBACK TO ${name}; RELEASE ${name}`)
      } catch {}
      throw e
    }
    const commit = <V>(v: V): V => {
      try {
        this.driver.exec(outer ? "COMMIT" : `RELEASE ${name}`)
      } catch (e) {
        undo(e)
      }
      return v
    }
    const holder = outer ? {} : this.holder
    this.driver.exec(outer ? "BEGIN IMMEDIATE" : `SAVEPOINT ${name}`)
    this.depth++
    let result: MaybePromise<T>
    try {
      result = holder ? this.owner.run(holder, fn) : fn()
    } catch (e) {
      this.depth--
      return undo(e)
    }
    if (!(result instanceof Promise) || !outer) {
      this.depth--
      commit(undefined)
      if (!(result instanceof Promise)) return result
      return result.catch((e) => {
        outcome.rolledBack = false
        throw e
      })
    }
    let open!: () => void
    this.gate = new Promise((r) => {
      open = r
    })
    this.holder = holder
    return result.then(commit, undo).finally(() => {
      this.depth--
      this.gate = undefined
      this.holder = undefined
      open()
    })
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

export type Dialect = "pg" | "mysql" | "sqlite"

type LibsqlResult = { rows: ArrayLike<unknown>[]; columns: string[]; rowsAffected: number }
type LibsqlRunner = { execute(stmt: { sql: string; args: unknown[] }): Promise<LibsqlResult> }
type LibsqlTx = LibsqlRunner & { commit(): Promise<void>; rollback(): Promise<void>; close(): void }

const backoff = () => new Promise<void>((r) => setTimeout(r, 5 + Math.random() * 20))

const unlocked = async <T>(f: () => Promise<T>, until = Date.now() + 5_000): Promise<T> => {
  for (;;) {
    try {
      return await f()
    } catch (e) {
      if ((e as { code?: unknown }).code !== "SQLITE_BUSY" || Date.now() > until) throw e
      await backoff()
    }
  }
}

const libsqlPool = async (url: string): Promise<Pool> => {
  const { createClient } = await load("@libsql/client", () => import("@libsql/client"))
  const client = createClient({ url })
  const wrap =
    (s: LibsqlRunner): Query =>
    async (q, p = []) => {
      const r = await unlocked(() => s.execute({ sql: q, args: p }))
      const rows = r.rows.map((row) => Object.fromEntries(r.columns.map((c, i) => [c, row[i]])))
      return { rows, count: r.rows.length || r.rowsAffected }
    }
  return {
    query: wrap(client as unknown as LibsqlRunner),
    reserve: async () => {
      let tx: LibsqlTx | undefined
      return {
        query: async (q, p) => {
          if (q === "START TRANSACTION") {
            tx = (await unlocked(() => client.transaction("write"))) as unknown as LibsqlTx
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
  const index = (name: string, on: string) => `CREATE INDEX ${mysql ? "" : "IF NOT EXISTS "}${name} ON ${on}`
  return [
    `CREATE TABLE IF NOT EXISTS vars (type ${key(16)}, name ${key(255)}, guild ${key(64)}, id ${key(255)}, value ${text}, num DOUBLE PRECISION, kind INTEGER NOT NULL, expires BIGINT NOT NULL, PRIMARY KEY (type, name, guild, id)${mysql ? `, INDEX vars_rank ${rank}` : ""})${tail}`,
    ...(mysql ? [] : [index("vars_rank", `vars ${rank}`)]),
    `CREATE TABLE IF NOT EXISTS kv (k ${key(512)} PRIMARY KEY, value ${text}, num DOUBLE PRECISION, kind INTEGER NOT NULL, expires BIGINT NOT NULL)${tail}`,
    index("vars_expires", "vars (expires)"),
    index("kv_expires", "kv (expires)"),
  ]
}

const inserted = (mariadb: boolean, c: string) => (mariadb ? `VALUES(${c})` : `x.${c}`)

const upsert = (dialect: Dialect, mariadb: boolean, table: string, cols: string[], keys: string[]): string => {
  const head = `INSERT INTO ${table} (${cols.join(", ")}) VALUES (${cols.map(() => "?").join(", ")})`
  const rest = cols.filter((c) => !keys.includes(c))
  return dialect === "mysql"
    ? `${head}${mariadb ? "" : " AS x"} ON DUPLICATE KEY UPDATE ${rest.map((c) => `${c} = ${inserted(mariadb, c)}`).join(", ")}`
    : `${head} ON CONFLICT (${keys.join(", ")}) DO UPDATE SET ${rest.map((c) => `${c} = EXCLUDED.${c}`).join(", ")}`
}

const split = (v: unknown): [unknown, unknown] => (typeof v === "number" ? [null, v] : [v, null])

const MYSQL_KEYS: [string, number][] = [
  ["type", 16],
  ["name", 255],
  ["guild", 64],
  ["id", 255],
]

const fromSql = <T extends { value: unknown; kind: number; expires: number }>(r: Record<string, unknown>): T =>
  ({ ...r, value: r.num ?? r.value, kind: Number(r.kind), expires: Number(r.expires) }) as unknown as T

interface Held<T> {
  handle: T
  state: "open" | "committing" | "committed" | "rolledBack"
  settled?: Promise<unknown>
  parent?: Held<T>
  queue?: Promise<unknown>
  busy?: number
  link?: Link
}

type Link = { at: number; running: number }

const refused = () => new DefeatError("This write belongs to a transaction that was rolled back, so it was not made")
const ended = () =>
  new DefeatError(
    "This write belongs to a nested transaction whose enclosing transaction ended before it, so it was not made",
  )

const rolledBack = <T>(h: Held<T> | undefined): boolean => !!h && (h.state === "rolledBack" || rolledBack(h.parent))
const openChain = <T>(h: Held<T> | undefined): boolean => !h || (h.state === "open" && openChain(h.parent))

const current = <T>(h: Held<T> | undefined): T | undefined => {
  if (!h) return undefined
  if (rolledBack(h)) throw refused()
  if (h.state === "committed") return current(h.parent)
  if (!openChain(h.parent)) throw ended()
  return h.handle
}

const settledCurrent = <T>(h: Held<T> | undefined): T | undefined | Promise<T | undefined> => {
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

const commitWith = async <T>(held: Held<T>, commit: () => Promise<unknown>): Promise<void> => {
  held.state = "committing"
  const done = commit()
  held.settled = done
  try {
    await done
  } catch (e) {
    held.state = "rolledBack"
    throw e
  }
  held.state = "committed"
}

const DEADLOCK_TIMEOUT = 10_000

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
  private readonly connection: (retry?: boolean) => Promise<Pool>
  private upsertVar = ""
  private upsertKv = ""
  private readonly text: string
  private savepoints = 0
  deadlockTimeout?: number

  private readonly dialect: Dialect
  private readonly mysql: boolean
  private mariadb = false

  constructor(url: string, dialect: Dialect) {
    this.dialect = dialect
    this.mysql = dialect === "mysql"
    this.text =
      dialect === "sqlite"
        ? "COALESCE(value, CASE WHEN num = CAST(num AS INTEGER) THEN CAST(CAST(num AS INTEGER) AS TEXT) ELSE CAST(num AS TEXT) END)"
        : `COALESCE(value, CAST(num AS ${this.mysql ? "CHAR" : "TEXT"}))`
    this.connection = reconnecting(async () => {
      const pool = await connect(url.replace(/^mariadb:/, "mysql:"), dialect)
      try {
        if (this.mysql) this.mariadb = /mariadb/i.test(String((await pool.query("SELECT VERSION() AS v")).rows[0]?.v))
        this.upsertVar = upsert(
          dialect,
          this.mariadb,
          "vars",
          ["type", "name", "guild", "id", "value", "num", "kind", "expires"],
          ["type", "name", "guild", "id"],
        )
        this.upsertKv = upsert(dialect, this.mariadb, "kv", ["k", "value", "num", "kind", "expires"], ["k"])
        for (const s of schema(dialect))
          await pool.query(s).catch((e: unknown) => {
            if (!(this.mysql && /duplicate key name/i.test(String(e)))) throw e
          })
      } catch (e) {
        await pool.close().catch(() => {})
        throw e
      }
      return pool
    })
    void this.connection()
  }

  private get ready(): Promise<Pool> {
    return this.connection()
  }

  private fits(key: Key | string): void {
    if (!this.mysql) return
    const parts: [string, string, number][] =
      typeof key === "string" ? [["key", key, 512]] : MYSQL_KEYS.map(([what, max], i) => [what, key[i] as string, max])
    for (const [what, v, max] of parts)
      if ([...v].length > max)
        throw new DefeatError(
          `MySQL and MariaDB keep a ${what} of at most ${max} characters, this one has ${[...v].length}: ${JSON.stringify(v.slice(0, 40))}...`,
        )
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
    this.fits([r.type, r.name, r.guild, r.id])
    await this.ready
    await this.q(this.upsertVar, [r.type, r.name, r.guild, r.id, ...split(r.value), r.kind, r.expires])
  }

  async remove(key: Key, now: number): Promise<boolean> {
    return (await this.q(`DELETE FROM vars WHERE ${KEY} AND ${LIVE}`, [...key, now])).count > 0
  }

  async increment(key: Key, initial: number, amount: number, now: number): Promise<number | undefined> {
    this.fits(key)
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
    this.fits(r.key)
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
    await this.q(`DELETE FROM vars WHERE ${SWEEP}`, [now])
    await this.q(`DELETE FROM kv WHERE ${SWEEP}`, [now])
  }

  async transaction<T>(fn: () => MaybePromise<T>, outcome: TxOutcome = {}): Promise<T> {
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
      await turn(held, () => commitWith(held, () => conn.query("COMMIT")), this.timeout)
      return result
    } catch (e) {
      held.state = "rolledBack"
      outcome.rolledBack = true
      await conn.query("ROLLBACK").catch(() => {})
      throw e
    } finally {
      reserved.release()
    }
  }

  private savepoint<T>(parent: Held<Conn>, fn: () => MaybePromise<T>, outcome: TxOutcome): Promise<T> {
    const run = async (): Promise<T> => {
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
        if (openChain(parent)) await conn.query(`ROLLBACK TO SAVEPOINT ${name}`)
        throw e
      }
    }
    return turn(parent, run, this.timeout)
  }

  async close(): Promise<void> {
    const pool = await this.connection(false).catch(() => undefined)
    await pool?.close()
  }
}

type Doc = Row
type KvDoc = { _id: string; value: unknown; kind: number; expires: number }

const live = (now: number) => ({ $or: [{ expires: 0 }, { expires: { $gt: now } }] })
const match = ([type, name, guild, id]: Key) => ({ type, name, guild, id })
const escapeRegex = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")
const like = (p: string) => {
  const [head, ...rest] = p.split("%").map((s) => [...s].map((c) => (c === "_" ? "." : escapeRegex(c))).join(""))
  const tail = rest.pop()
  const middle = rest.map((s, i) => `(?=(.*?${s}))\\${i + 1}`).join("")
  return new RegExp(`^${head}${tail === undefined ? "" : `${middle}.*${tail}`}$`, "is")
}
const NUM = { $type: "number" }
const HIDE = { _id: 0 }

export class MongoBackend implements Backend {
  transactions = false
  private readonly tx = new AsyncLocalStorage<Held<ClientSession>>()
  private readonly connection: (
    retry?: boolean,
  ) => Promise<{ client: MongoClient; vars: Collection<Doc>; kv: Collection<KvDoc> }>

  constructor(url: string) {
    this.connection = reconnecting(async () => {
      const { MongoClient } = await load("mongodb", () => import("mongodb"))
      const client = new MongoClient(url)
      try {
        const name = /^mongodb(?:\+srv)?:\/\/[^/]*\/([^?]+)/.exec(url)?.[1]
        const db = client.db(name ? decodeURIComponent(name) : "defeatdb")
        const vars = db.collection<Doc>("vars")
        const kv = db.collection<KvDoc>("kv")
        await vars.createIndex({ type: 1, name: 1, guild: 1, id: 1 }, { unique: true })
        await vars.createIndex({ type: 1, name: 1, guild: 1, value: 1, id: 1 })
        await vars.createIndex({ expires: 1 })
        await kv.createIndex({ expires: 1 })
        const hello = await db.command({ hello: 1 })
        this.transactions = Boolean(hello.setName || hello.msg === "isdbgrid")
        return { client, vars, kv }
      } catch (e) {
        await client.close().catch(() => {})
        throw e
      }
    })
    void this.connection()
  }

  private get ready() {
    return this.connection()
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
    if (!this.transactions || (await settledCurrent(this.tx.getStore()))) return noRollback(fn, outcome)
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
    const ready = await this.connection(false).catch(() => undefined)
    await ready?.client.close()
  }
}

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
  client.on("error", () => {})
  await client.connect().catch((e: unknown) => {
    client.destroy()
    throw e
  })
  return { send: (args) => client.sendCommand(args), close: () => client.close() }
}

const esc = (s: string) => s.replace(/[%:*?[\]\\{}]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`)
const unesc = (s: string) => s.replace(/%([0-9A-F]{2})/g, (_, h: string) => String.fromCharCode(Number.parseInt(h, 16)))

const LUA_DEAD = "local function dead(e, now) return e ~= '0' and tonumber(e) <= tonumber(now) end\n"

const LUA_PUT = `redis.call('HSET', KEYS[1], 'v', ARGV[2], 'n', ARGV[3], 'k', ARGV[4], 'e', ARGV[5])
if ARGV[3] == '1' then redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1]) else redis.call('ZREM', KEYS[2], ARGV[1]) end
if ARGV[5] == '0' then redis.call('ZREM', KEYS[3], ARGV[1]) redis.call('ZREM', KEYS[4], KEYS[1])
else redis.call('ZADD', KEYS[3], ARGV[5], ARGV[1]) redis.call('ZADD', KEYS[4], ARGV[5], KEYS[1]) end`

const LUA_DROP = `${LUA_DEAD}local e = redis.call('HGET', KEYS[1], 'e')
if not e then redis.call('ZREM', KEYS[4], KEYS[1]) return 0 end
if dead(e, ARGV[2]) ~= (ARGV[3] == 'dead') then return 0 end
redis.call('DEL', KEYS[1]) redis.call('ZREM', KEYS[2], ARGV[1]) redis.call('ZREM', KEYS[3], ARGV[1]) redis.call('ZREM', KEYS[4], KEYS[1])
return 1`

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

const LUA_EXPIRE = `${LUA_DEAD}local e = redis.call('HGET', KEYS[1], 'e')
if not e or dead(e, ARGV[3]) then return 0 end
redis.call('HSET', KEYS[1], 'e', ARGV[2])
if ARGV[2] == '0' then redis.call('ZREM', KEYS[3], ARGV[1]) redis.call('ZREM', KEYS[4], KEYS[1])
else redis.call('ZADD', KEYS[3], ARGV[2], ARGV[1]) redis.call('ZADD', KEYS[4], ARGV[2], KEYS[1]) end
return 1`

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

const LUA_COUNT = `local n = redis.call('ZCARD', KEYS[1])
for _, o in ipairs(redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[1])) do
  if redis.call('ZSCORE', KEYS[1], o) then n = n - 1 end
end
return n`

const LUA_KV_PUT = `redis.call('HSET', KEYS[1], 'v', ARGV[1], 'n', ARGV[2], 'k', ARGV[3], 'e', ARGV[4])
if ARGV[4] == '0' then redis.call('ZREM', KEYS[2], KEYS[1]) else redis.call('ZADD', KEYS[2], ARGV[4], KEYS[1]) end`

const LUA_KV_DROP = `${LUA_DEAD}local e = redis.call('HGET', KEYS[1], 'e')
if not e then redis.call('ZREM', KEYS[2], KEYS[1]) return 0 end
if ARGV[1] and not dead(e, ARGV[1]) then return 0 end
redis.call('DEL', KEYS[1]) redis.call('ZREM', KEYS[2], KEYS[1])
return 1`

const LUA_REMOVE = `${LUA_DEAD}local out = {}
for i = 0, (#KEYS - 1) / 3 - 1 do
  local v, z, ze = KEYS[2 + 3 * i], KEYS[3 + 3 * i], KEYS[4 + 3 * i]
  local id, val, k, e = ARGV[2 + 4 * i], ARGV[3 + 4 * i], ARGV[4 + 4 * i], ARGV[5 + 4 * i]
  local h = redis.call('HMGET', v, 'v', 'n', 'k', 'e')
  if h[4] and not dead(h[4], ARGV[1]) and h[3] == k and tonumber(h[4]) == tonumber(e)
    and ((h[2] == '1' and tonumber(h[1]) == tonumber(val)) or (h[2] ~= '1' and h[1] == val)) then
    redis.call('DEL', v) redis.call('ZREM', z, id) redis.call('ZREM', ze, id) redis.call('ZREM', KEYS[1], v)
    out[#out + 1] = i
  end
end
return out`

const LUA_WIPE = `local cursor = '0'
repeat
  local r = redis.call('SCAN', cursor, 'MATCH', ARGV[1], 'COUNT', 1000)
  cursor = r[1]
  for _, k in ipairs(r[2]) do redis.call('DEL', k) end
until cursor == '0'`

const RP = "defeatdb:"

export class RedisBackend implements Backend {
  readonly transactions = false
  private readonly connection: (retry?: boolean) => Promise<{ send: RedisSend; close(): Promise<unknown> }>

  constructor(url: string) {
    this.connection = reconnecting(() => redisConnect(url))
    void this.connection()
  }

  private get ready() {
    return this.connection()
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
    return (await this.removeRows(await this.find(filter, now), now)).length
  }

  async removeRows(rows: Row[], now: number): Promise<Row[]> {
    if (!rows.length) return []
    const keys = [`${RP}x`]
    const args: (string | number)[] = [now]
    for (const r of rows) {
      keys.push(...this.keys([r.type, r.name, r.guild, r.id]).slice(0, 3))
      args.push(r.id, String(r.value), r.kind, r.expires)
    }
    const gone = (await this.script(LUA_REMOVE, keys, args)) as number[]
    return gone.map((i) => rows[Number(i)] as Row)
  }

  async wipe(): Promise<void> {
    await this.script(LUA_WIPE, [], [`${RP}*`])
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
    const ready = await this.connection(false).catch(() => undefined)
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

const v8String = {
  encodeV8: (s: unknown): Uint8Array => {
    const text = String(s)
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
    while (b[i] === 0) i++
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
      return s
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
const part = (n: number) => n + 0
const KV_CHECKS = 100
const KV_MUTATIONS = 1000
const KV_KEY_BYTES = 64 * 1024
const utf8 = new TextEncoder()
const keyBytes = (key: KvKey) =>
  key.reduce<number>((n, p) => n + (typeof p === "number" ? 10 : utf8.encode(p).length + 2), 0)

export class DenoKvBackend implements Backend {
  readonly transactions = false
  private readonly connection: (retry?: boolean) => Promise<DenoKv>

  constructor(url: string) {
    this.connection = reconnecting(() => openDenoKv(url))
    void this.connection()
  }

  private get ready() {
    return this.connection()
  }

  private static parse(e: KvEntry): KvStored | undefined {
    return typeof e.value === "string" ? (JSON.parse(e.value) as KvStored) : undefined
  }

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
        if (/database is locked/i.test(String(e))) return backoff().then(() => ({ ok: false }))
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
    const ahead = kv.list(desc ? { prefix, start: at } : { prefix, end: at })
    let n = 0
    for await (const e of ahead) {
      if (alive(Number(e.value), now) && !(e.key[5] === part(value) && e.key[6] === id)) n++
    }
    return n
  }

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
    return (await this.removeRows(await this.find(filter, now), now)).length
  }

  async removeRows(rows: Row[], now: number): Promise<Row[]> {
    const kv = await this.ready
    const same = (s: KvStored | undefined, r: Row) =>
      !!s && alive(s.e, now) && s.v === r.value && s.k === r.kind && s.e === r.expires
    const gone: Row[] = []
    let batch: [Row, KvKey][] = []
    let op = kv.atomic()
    let size = 0
    const flush = async () => {
      const done = batch.length ? await op.commit().catch(() => ({ ok: false })) : { ok: true }
      for (const [r, main] of batch)
        if (done.ok || (await this.update(main, (old) => (same(old, r) ? [null, true] : [undefined, false]))))
          gone.push(r)
      batch = []
      op = kv.atomic()
      size = 0
    }
    for (const r of rows) {
      const main: KvKey = [R, "v", r.type, r.name, r.guild, r.id]
      const entry = await kv.get(main)
      const s = DenoKvBackend.parse(entry)
      if (!same(s, r)) continue
      const keys = [main, ...DenoKvBackend.indexes(main, s).map(([k]) => k)]
      const bytes = keys.reduce((n, k) => n + keyBytes(k), 0)
      if (batch.length >= KV_CHECKS || size + bytes > KV_KEY_BYTES) await flush()
      op.check(entry)
      for (const k of keys) op.delete(k)
      batch.push([r, main])
      size += bytes
    }
    await flush()
    return gone
  }

  check(r: Row | KvRow): void {
    const main: KvKey = "key" in r ? [R, "k", r.key] : [R, "v", r.type, r.name, r.guild, r.id]
    const stored: KvStored = { v: r.value, k: r.kind, e: r.expires }
    const long = [main, ...DenoKvBackend.indexes(main, stored).map(([k]) => k)].find((k) => keyBytes(k) > 2048)
    if (long) throw new DefeatError(`Deno KV keeps keys of at most 2048 bytes, this one has ${keyBytes(long)}`)
    const size = v8String.encodeV8(JSON.stringify(stored)).length
    if (size > 65_536)
      throw new DefeatError(
        `Deno KV keeps values of at most 64 KiB, the one of ${JSON.stringify(main)} has ${size} bytes`,
      )
  }

  async wipe(): Promise<void> {
    const kv = await this.ready
    let op = kv.atomic()
    let n = 0
    let size = 0
    for await (const e of this.entries([R])) {
      const bytes = keyBytes(e.key)
      if (n >= KV_MUTATIONS || size + bytes > KV_KEY_BYTES) {
        await op.commit()
        op = kv.atomic()
        n = 0
        size = 0
      }
      op.delete(e.key)
      n++
      size += bytes
    }
    if (n) await op.commit()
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
      if (!dropped) await kv.delete(e.key)
    }
  }

  transaction<T>(fn: () => MaybePromise<T>, outcome: TxOutcome = {}): Promise<T> {
    return noRollback(fn, outcome)
  }

  async close(): Promise<void> {
    ;(await this.connection(false).catch(() => undefined))?.close()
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

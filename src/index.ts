import {
  type Arg,
  arg,
  type Ctx,
  contextChannel,
  contextGuild,
  contextUser,
  currentMessage,
  type DefeatClient,
  DefeatError,
  defineExtension,
  defineFunction,
  discord,
  type Extension,
  type FunctionDef,
  type Lazy,
  type MaybePromise,
  parseDuration,
  type Result,
  Signal,
  type Store,
  stringify,
  then,
  type Value,
} from "@bydefeat/defeatscript"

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

export const VAR_TYPES = ["user", "member", "channel", "role", "guild", "message", "global", "custom"] as const
export type VarType = (typeof VAR_TYPES)[number]
export const VALUE_TYPES = ["number", "string", "bool", "json", "any"] as const
export type ValueType = (typeof VALUE_TYPES)[number]
export type VarSpec = { type: ValueType; default?: Value | (() => Value) }
export type DBEvent = "variableCreate" | "variableUpdate" | "variableDelete"
export const DB_EVENTS: DBEvent[] = ["variableCreate", "variableUpdate", "variableDelete"]
export type DBRecord = { type: VarType; name: string; id: string; guildId: string; value: Value; expires: number }
export type Change = Omit<DBRecord, "expires">
export type Listener = (event: DBEvent, data: Change, old?: Change) => void
export type Backup = {
  version: 1
  vars: DBRecord[]
  kv: { key: string; value: Value; expires: number }[]
}
export type Filter = Partial<{ type: VarType; name: string; id: string; guildId: string; value: string }>

export interface DefeatDBOptions {
  path?: string
  database?: Driver
  variables?: { [name: string]: VarSpec | Value }
}

const sqlite = ("Bun" in globalThis ? await import("bun:sqlite") : await import("node:sqlite")) as unknown as {
  Database?: new (path: string, o: object) => Driver
  DatabaseSync?: new (path: string) => Driver
}

const openSqlite = (path: string): Driver =>
  sqlite.Database
    ? new sqlite.Database(path, { create: true, strict: true })
    : new (sqlite.DatabaseSync as new (path: string) => Driver)(path)

const encode = (v: Value): [unknown, number] => {
  if (typeof v === "number") {
    if (!Number.isFinite(v)) throw new DefeatError(`Cannot store ${v}`)
    return [v, 0]
  }
  if (typeof v === "string") return [v, 0]
  if (typeof v === "bigint") return [String(v), 2]
  return [JSON.stringify(v), 1]
}

const decode = (v: unknown, kind: number): Value =>
  kind === 1 ? (JSON.parse(v as string) as Value) : kind === 2 ? BigInt(v as string) : (v as Value)

const isObject = (v: unknown): v is object => typeof v === "object" && v !== null

const coerce = (type: ValueType, name: string, v: Value): Value => {
  const fail = () => new DefeatError(`Variable "${name}" expects ${type}, got ${stringify(v) || typeof v}`)
  switch (type) {
    case "number": {
      const n = typeof v === "number" ? v : typeof v === "string" && v.trim() !== "" ? Number(v) : Number.NaN
      if (!Number.isFinite(n)) throw fail()
      return n
    }
    case "string":
      return typeof v === "string" ? v : stringify(v)
    case "bool":
      if (typeof v === "boolean") return v
      if (v === "true" || v === "false") return v === "true"
      throw fail()
    case "json": {
      if (isObject(v)) return v
      try {
        const parsed = typeof v === "string" ? (JSON.parse(v) as Value) : null
        if (isObject(parsed)) return parsed
      } catch {}
      throw fail()
    }
    default:
      return v
  }
}

const NUMERIC = "typeof(value) IN ('integer','real')"
const LIVE = "(expires = 0 OR expires > ?)"
const KEY = "type = ? AND name = ? AND guild = ? AND id = ?"
const VAR_KEY = /^var:(user|guild|global):([^:]*):([\s\S]*)$/
const UPSERT_VAR =
  "INSERT INTO vars (type, name, guild, id, value, kind, expires) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO UPDATE SET value = excluded.value, kind = excluded.kind, expires = excluded.expires"
const UPSERT_KV =
  "INSERT INTO kv (key, value, kind, expires) VALUES (?, ?, ?, ?) ON CONFLICT DO UPDATE SET value = excluded.value, kind = excluded.kind, expires = excluded.expires"
const whole = (n: number) => Math.max(0, Math.trunc(n) || 0)

type Row = { type: VarType; name: string; guild: string; id: string; value: unknown; kind: number; expires: number }

export class DefeatDB {
  readonly driver: Driver
  readonly variables = new Map<string, VarSpec>()
  readonly listeners = new Set<Listener>()
  private readonly statements = new Map<string, Statement>()
  private readonly sweeper: ReturnType<typeof setInterval>
  private depth = 0
  private pending: [DBEvent, Change, Change | undefined][] = []

  constructor(options: Pick<DefeatDBOptions, "path" | "database" | "variables"> = {}) {
    const problems: string[] = []
    for (const [name, raw] of Object.entries(options.variables ?? {})) {
      const spec: VarSpec =
        isObject(raw) && !Array.isArray(raw) && VALUE_TYPES.includes((raw as VarSpec).type)
          ? { ...(raw as VarSpec) }
          : {
              type: typeof raw === "number" ? "number" : typeof raw === "boolean" ? "bool" : "any",
              default: raw as Value,
            }
      try {
        if (spec.default !== undefined && typeof spec.default !== "function")
          spec.default = coerce(spec.type, name, spec.default)
        this.variables.set(name, spec)
      } catch (e) {
        problems.push((e as Error).message)
      }
    }
    if (problems.length) throw new Error(`@bydefeat/defeatdb: invalid variables:\n${problems.join("\n")}`)
    this.driver = options.database ?? openSqlite(options.path ?? "defeatdb.sqlite")
    this.driver.exec(`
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
    this.sweep()
    this.sweeper = setInterval(() => {
      try {
        this.sweep()
      } catch {}
    }, 60_000)
    ;(this.sweeper as { unref?: () => void }).unref?.()
  }

  private sql(text: string): Statement {
    let s = this.statements.get(text)
    if (!s) {
      s = this.driver.prepare(text)
      this.statements.set(text, s)
    }
    return s
  }

  sweep(): void {
    const now = Date.now()
    this.sql("DELETE FROM vars WHERE expires != 0 AND expires <= ?").run(now)
    this.sql("DELETE FROM kv WHERE expires != 0 AND expires <= ?").run(now)
  }

  private emit(event: DBEvent, data: Change, old?: Change): void {
    if (this.depth) this.pending.push([event, data, old])
    else for (const l of this.listeners) l(event, data, old)
  }

  transaction<T>(fn: () => T): T {
    const outer = this.depth === 0
    const name = `t${this.depth}`
    const mark = this.pending.length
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
      this.pending.length = mark
      throw e
    } finally {
      if (--this.depth === 0) {
        const events = this.pending
        this.pending = []
        for (const [event, data, old] of events) this.emit(event, data, old)
      }
    }
  }

  private fallback(name: string): Value | null {
    const spec = this.variables.get(name)
    const d = spec?.default
    if (d === undefined) return null
    return typeof d === "function" ? coerce(spec?.type ?? "any", name, d()) : d
  }

  private row(type: VarType, name: string, id: string, guild: string): Row | undefined {
    return (this.sql(`SELECT * FROM vars WHERE ${KEY} AND ${LIVE}`).get(type, name, guild, id, Date.now()) ??
      undefined) as Row | undefined
  }

  private change(type: VarType, name: string, id: string, guild: string, value: Value): Change {
    return { type, name, id, guildId: guild, value }
  }

  has(type: VarType, name: string, id = "", guild = ""): boolean {
    return this.row(type, name, id, guild) !== undefined
  }

  get(type: VarType, name: string, id = "", guild = ""): Value | null {
    const r = this.row(type, name, id, guild)
    return r ? decode(r.value, r.kind) : this.fallback(name)
  }

  set(type: VarType, name: string, id: string, value: Value, guild = "", ttl = 0): void {
    const spec = this.variables.get(name)
    const v = spec ? coerce(spec.type, name, value) : value
    const old = this.listeners.size ? this.row(type, name, id, guild) : undefined
    const [stored, kind] = encode(v)
    this.sql(UPSERT_VAR).run(type, name, guild, id, stored, kind, ttl > 0 ? Date.now() + ttl : 0)
    if (!this.listeners.size) return
    const data = this.change(type, name, id, guild, v)
    if (old) this.emit("variableUpdate", data, this.change(type, name, id, guild, decode(old.value, old.kind)))
    else this.emit("variableCreate", data)
  }

  delete(type: VarType, name: string, id = "", guild = ""): boolean {
    const old = this.listeners.size ? this.row(type, name, id, guild) : undefined
    const gone = Number(this.sql(`DELETE FROM vars WHERE ${KEY}`).run(type, name, guild, id).changes) > 0
    if (old) this.emit("variableDelete", this.change(type, name, id, guild, decode(old.value, old.kind)))
    return gone
  }

  increment(type: VarType, name: string, id = "", amount = 1, guild = ""): number {
    if (!Number.isFinite(amount)) throw new DefeatError(`Cannot increment by ${amount}`)
    const spec = this.variables.get(name)
    if (spec && spec.type !== "number" && spec.type !== "any")
      throw new DefeatError(`Variable "${name}" is ${spec.type}, it cannot be incremented`)
    const base = this.fallback(name)
    const old = this.listeners.size ? this.row(type, name, id, guild) : undefined
    const now = Date.now()
    const expired = "expires != 0 AND expires <= ?"
    const r = this.sql(
      `INSERT INTO vars (type, name, guild, id, value, kind, expires) VALUES (?, ?, ?, ?, ?, 0, 0)
       ON CONFLICT DO UPDATE SET
         value = CASE WHEN ${expired} THEN excluded.value ELSE value + ? END,
         kind = 0,
         expires = CASE WHEN ${expired} THEN 0 ELSE expires END
       WHERE ${NUMERIC} OR ${expired}
       RETURNING value`,
    ).get(type, name, guild, id, (typeof base === "number" ? base : 0) + amount, now, amount, now, now) as
      | { value: number }
      | undefined
    if (!r) throw new DefeatError(`Variable "${name}" does not hold a number`)
    if (this.listeners.size) {
      const data = this.change(type, name, id, guild, r.value)
      if (old) this.emit("variableUpdate", data, this.change(type, name, id, guild, decode(old.value, old.kind)))
      else this.emit("variableCreate", data)
    }
    return r.value
  }

  expire(type: VarType, name: string, id = "", ttl = 0, guild = ""): boolean {
    const now = Date.now()
    return (
      Number(
        this.sql(`UPDATE vars SET expires = ? WHERE ${KEY} AND ${LIVE}`).run(
          ttl > 0 ? now + ttl : 0,
          type,
          name,
          guild,
          id,
          now,
        ).changes,
      ) > 0
    )
  }

  ttl(type: VarType, name: string, id = "", guild = ""): number {
    const r = this.row(type, name, id, guild)
    return r?.expires ? Math.max(0, r.expires - Date.now()) : 0
  }

  leaderboard(
    type: VarType,
    name: string,
    {
      guild = "",
      order = "desc",
      limit = 10,
      offset = 0,
    }: Partial<{ guild: string; order: string; limit: number; offset: number }> = {},
  ): { id: string; value: number; position: number }[] {
    const dir = order === "asc" ? "ASC" : "DESC"
    limit = whole(limit)
    offset = whole(offset)
    const rows = this.sql(
      `SELECT id, value FROM vars WHERE type = ? AND name = ? AND guild = ? AND ${NUMERIC} AND ${LIVE} ORDER BY value ${dir}, id ${dir} LIMIT ? OFFSET ?`,
    ).all(type, name, guild, Date.now(), limit, offset) as { id: string; value: number }[]
    return rows.map((r, i) => ({ ...r, position: offset + i + 1 }))
  }

  rank(type: VarType, name: string, id: string, { guild = "", order = "desc" } = {}): number {
    const mine = this.row(type, name, id, guild)
    if (typeof mine?.value !== "number") return 0
    const cmp = order === "asc" ? "<" : ">"
    const scope = `FROM vars WHERE type = ? AND name = ? AND guild = ? AND ${NUMERIC} AND ${LIVE}`
    const now = Date.now()
    const r = this.sql(
      `SELECT (SELECT COUNT(*) ${scope} AND value ${cmp} ? AND value < '') + (SELECT COUNT(*) ${scope} AND value = ? AND id ${cmp} ?) AS n`,
    ).get(type, name, guild, now, mine.value, type, name, guild, now, mine.value, id) as { n: number }
    return Number(r.n) + 1
  }

  count(type: VarType, name: string, guild = ""): number {
    const r = this.sql(
      `SELECT COUNT(*) AS n FROM vars WHERE type = ? AND name = ? AND guild = ? AND ${NUMERIC} AND ${LIVE}`,
    ).get(type, name, guild, Date.now()) as { n: number }
    return Number(r.n)
  }

  private where(f: Filter): [string, unknown[]] {
    const parts = [LIVE]
    const params: unknown[] = [Date.now()]
    const add = (cond: string, v: unknown) => {
      parts.push(cond)
      params.push(v)
    }
    if (f.type) add("type = ?", f.type)
    if (f.name) add(f.name.includes("%") ? "name LIKE ?" : "name = ?", f.name)
    if (f.id) add("id = ?", f.id)
    if (f.guildId) add("guild = ?", f.guildId)
    if (f.value) add(f.value.includes("%") ? "value LIKE ?" : "CAST(value AS TEXT) = ?", f.value)
    return [parts.join(" AND "), params]
  }

  private toRecord = (r: Row): DBRecord => ({
    type: r.type,
    name: r.name,
    id: r.id,
    guildId: r.guild,
    value: decode(r.value, r.kind),
    expires: r.expires,
  })

  find(filter: Filter = {}): DBRecord[] {
    const [cond, params] = this.where(filter)
    return (this.sql(`SELECT * FROM vars WHERE ${cond} ORDER BY type, name, guild, id`).all(...params) as Row[]).map(
      this.toRecord,
    )
  }

  deleteWhere(filter: Filter = {}): number {
    if (this.listeners.size)
      return this.transaction(
        () => this.find(filter).filter((r) => this.delete(r.type, r.name, r.id, r.guildId)).length,
      )
    const [cond, params] = this.where(filter)
    return Number(this.sql(`DELETE FROM vars WHERE ${cond}`).run(...params).changes)
  }

  bulkSet(type: VarType, name: string, entries: [string, Value][], guild = ""): number {
    return this.transaction(() => {
      for (const [id, value] of entries) this.set(type, name, id, value, guild)
      return entries.length
    })
  }

  wipe(): void {
    this.driver.exec("DELETE FROM vars; DELETE FROM kv")
  }

  kvGet(key: string): Value | undefined {
    const r = this.sql(`SELECT value, kind FROM kv WHERE key = ? AND ${LIVE}`).get(key, Date.now()) as
      | { value: unknown; kind: number }
      | undefined
      | null
    return r ? decode(r.value, r.kind) : undefined
  }

  kvSet(key: string, value: Value, ttl = 0): void {
    const [stored, kind] = encode(value)
    this.sql(UPSERT_KV).run(key, stored, kind, ttl > 0 ? Date.now() + ttl : 0)
  }

  kvDelete(key: string): boolean {
    return Number(this.sql("DELETE FROM kv WHERE key = ?").run(key).changes) > 0
  }

  kvList(prefix: string): [string, Value][] {
    return (
      this.sql(`SELECT key, value, kind FROM kv WHERE substr(key, 1, length(?)) = ? AND ${LIVE} ORDER BY key`).all(
        prefix,
        prefix,
        Date.now(),
      ) as { key: string; value: unknown; kind: number }[]
    ).map((r) => [r.key, decode(r.value, r.kind)])
  }

  readonly store: Store = {
    get: (key) => {
      const m = VAR_KEY.exec(key)
      return m
        ? (this.get(m[1] as VarType, m[3] as string, m[1] === "global" ? "" : m[2]) ?? undefined)
        : this.kvGet(key)
    },
    set: (key, value, ttl) => {
      const m = VAR_KEY.exec(key)
      if (m) this.set(m[1] as VarType, m[3] as string, m[1] === "global" ? "" : (m[2] as string), value, "", ttl)
      else this.kvSet(key, value, ttl)
    },
    delete: (key) => {
      const m = VAR_KEY.exec(key)
      return m ? this.delete(m[1] as VarType, m[3] as string, m[1] === "global" ? "" : m[2]) : this.kvDelete(key)
    },
    list: (prefix) => this.kvList(prefix),
  }

  export(): Backup {
    const now = Date.now()
    return {
      version: 1,
      vars: (this.sql(`SELECT * FROM vars WHERE ${LIVE} ORDER BY type, name, guild, id`).all(now) as Row[]).map(
        this.toRecord,
      ),
      kv: (
        this.sql(`SELECT key, value, kind, expires FROM kv WHERE ${LIVE} ORDER BY key`).all(now) as {
          key: string
          value: unknown
          kind: number
          expires: number
        }[]
      ).map((r) => ({ key: r.key, value: decode(r.value, r.kind), expires: r.expires })),
    }
  }

  import(backup: Backup, clear = false): number {
    if (!isObject(backup) || backup.version !== 1 || !Array.isArray(backup.vars) || !Array.isArray(backup.kv))
      throw new DefeatError("Invalid DefeatDB backup")
    const str = (v: unknown) => typeof v === "string"
    return this.transaction(() => {
      if (clear) this.wipe()
      for (const r of backup.vars) {
        if (
          !isObject(r) ||
          !VAR_TYPES.includes(r.type) ||
          !str(r.name) ||
          !str(r.id) ||
          !str(r.guildId) ||
          r.value === undefined
        )
          throw new DefeatError(`Invalid backup record ${JSON.stringify(r)}`)
        const [stored, kind] = encode(r.value)
        this.sql(UPSERT_VAR).run(r.type, r.name, r.guildId, r.id, stored, kind, Number(r.expires) || 0)
      }
      for (const r of backup.kv) {
        if (!isObject(r) || !str(r.key) || r.value === undefined)
          throw new DefeatError(`Invalid backup entry ${JSON.stringify(r)}`)
        const [stored, kind] = encode(r.value)
        this.sql(UPSERT_KV).run(r.key, stored, kind, Number(r.expires) || 0)
      }
      return backup.vars.length + backup.kv.length
    })
  }

  ping(): number {
    const start = performance.now()
    this.sql("SELECT 1").get()
    return performance.now() - start
  }

  close(): void {
    clearInterval(this.sweeper)
    for (const s of this.statements.values()) s.finalize?.()
    this.statements.clear()
    this.driver.close()
  }
}

const anyGuild = (ctx: Ctx): string => {
  try {
    return contextGuild(ctx, "")
  } catch {
    return ""
  }
}

const target = (ctx: Ctx, type: VarType, fn: string, id?: string, guild?: string): [string, string] => {
  const required = (what: string) => {
    if (!id) throw new DefeatError(`${fn} needs a ${what}`)
    return id
  }
  switch (type) {
    case "user":
      return [contextUser(ctx, fn, id), ""]
    case "member":
      return [contextUser(ctx, fn, id), contextGuild(ctx, fn, guild)]
    case "channel":
      return [contextChannel(ctx, fn, id), guild || anyGuild(ctx)]
    case "role":
      return [required("role ID"), contextGuild(ctx, fn, guild)]
    case "guild":
      return [contextGuild(ctx, fn, id), ""]
    case "message":
      return [id || currentMessage(ctx, fn).id, ""]
    case "global":
      return ["", ""]
    default:
      return [required("ID"), ""]
  }
}

const returned = (r: Result): Result => (r instanceof Signal && r.type === "return" ? r.value : r)

const each = (
  n: number,
  f: (i: number) => MaybePromise<Signal | undefined>,
  i = 0,
): MaybePromise<Signal | undefined> => {
  for (; i < n; i++) {
    const r = f(i)
    if (r instanceof Promise) return r.then((s) => s ?? each(n, f, i + 1))
    if (r) return r
  }
  return undefined
}

const alias = (fn: FunctionDef, ...names: string[]): FunctionDef[] => [fn, ...names.map((name) => ({ ...fn, name }))]

const SORT = ["asc", "desc"] as const

const labelOf = (ctx: Ctx, type: VarType, id: string): string => {
  const cache = discord(ctx).client.cache
  if (type === "guild") return cache.guilds.get(id)?.name ?? id
  if (type === "channel") return cache.channels.get(id)?.name ?? id
  return cache.users.get(id)?.username ?? id
}

export function functions(db: DefeatDB): FunctionDef[] {
  const scoped = (label: string, type: VarType, extra: Arg[]): FunctionDef[] => {
    const at = (ctx: Ctx, fn: string, rest: unknown[]) => target(ctx, type, fn, rest[0] as string, rest[1] as string)
    return [
      defineFunction({
        name: `$set${label}Var`,
        args: [arg.string(), arg.any(), ...extra],
        run: (ctx, name, value, ...rest) => {
          const [id, guild] = at(ctx, `$set${label}Var`, rest)
          db.set(type, name, id, value, guild)
        },
      }),
      defineFunction({
        name: `$get${label}Var`,
        args: [arg.string(), ...extra, arg.any().optional()],
        run: (ctx, name, ...rest) => {
          const fallback = rest.pop() as Value | undefined
          const [id, guild] = at(ctx, `$get${label}Var`, rest)
          return db.has(type, name, id, guild) || fallback === undefined ? db.get(type, name, id, guild) : fallback
        },
      }),
      defineFunction({
        name: `$delete${label}Var`,
        args: [arg.string(), ...extra],
        run: (ctx, name, ...rest) => {
          const [id, guild] = at(ctx, `$delete${label}Var`, rest)
          return db.delete(type, name, id, guild)
        },
      }),
    ]
  }

  const typed = () => arg.enum(VAR_TYPES)
  const opt = () => arg.string().optional()

  const board = (label: string, type: VarType, guildArg: boolean, ...aliases: string[]): FunctionDef[] => {
    const g = guildArg ? [opt()] : []
    const part = (ctx: Ctx, fn: string, guild?: string) =>
      type === "member" ? contextGuild(ctx, fn, guild) : type === "channel" ? guild || anyGuild(ctx) : ""
    const prefixed = (suffix: string, extra: string[] = []) => [
      `$get${label}Leaderboard${suffix}`,
      ...aliases.map((a) => `$get${a}Leaderboard${suffix}`),
      ...extra,
    ]
    const [idName, ...idAliases] = prefixed("ID")
    const [valueName, ...valueAliases] = prefixed("Value", [
      `$get${label}LeaderboardPosition`,
      ...aliases.map((a) => `$get${a}LeaderboardPosition`),
    ])
    const [lengthName, ...lengthAliases] = prefixed("Length")
    const listName = `$${label.toLowerCase()}Leaderboard`
    return [
      ...alias(
        defineFunction({
          name: listName,
          args: [
            arg.string(),
            ...g,
            arg.enum(SORT).optional(),
            arg.number().optional(),
            arg.number().optional(),
            opt(),
            opt(),
            opt(),
            arg.lazy().optional(),
          ],
          run: (ctx, name, ...rest) => {
            const guild = guildArg ? (rest.shift() as string | undefined) : undefined
            const [order, max, page, separator, envValue, envPosition, code] = rest as [
              string | undefined,
              number | undefined,
              number | undefined,
              string | undefined,
              string | undefined,
              string | undefined,
              Lazy | undefined,
            ]
            const limit = max && max > 0 ? max : 10
            const offset = ((page && page > 0 ? page : 1) - 1) * limit
            const rows = db.leaderboard(type, name, { guild: part(ctx, listName, guild), order, limit, offset })
            const out: string[] = []
            const signal = each(rows.length, (i) => {
              const r = rows[i] as (typeof rows)[number]
              const row = { ...r, label: labelOf(ctx, type, r.id) }
              if (!code) {
                out.push(`${r.position}. ${row.label} ~ ${r.value}`)
                return undefined
              }
              ctx.scope.set(envValue || "row", row)
              ctx.scope.set(envPosition || "position", r.position)
              return then(code(), (res) => {
                const v = returned(res)
                if (v instanceof Signal) return v
                const text = stringify(v)
                if (text) out.push(text)
                return undefined
              })
            })
            return then(signal, (s) => s ?? out.join(separator ?? "\n"))
          },
        }),
        ...aliases.map((a) => `$${a.toLowerCase()}Leaderboard`),
      ),
      ...alias(
        defineFunction({
          name: idName as string,
          args: [arg.string(), arg.enum(SORT).optional(), arg.number(), ...(type === "member" ? [opt()] : [])],
          run: (ctx, name, order, position, guild) =>
            position < 1
              ? null
              : (db.leaderboard(type, name, {
                  guild: part(ctx, idName as string, guild as string | undefined),
                  order,
                  limit: 1,
                  offset: position - 1,
                })[0]?.id ?? null),
        }),
        ...idAliases,
      ),
      ...alias(
        defineFunction({
          name: valueName as string,
          args: [arg.string(), arg.enum(SORT).optional(), opt(), ...(type === "member" ? [opt()] : [])],
          run: (ctx, name, order, id, guild) => {
            const fn = valueName as string
            const [who, partition] =
              type === "member"
                ? target(ctx, "member", fn, id, guild as string | undefined)
                : [target(ctx, type, fn, id)[0], part(ctx, fn)]
            return db.rank(type, name, who, { guild: partition, order })
          },
        }),
        ...valueAliases,
      ),
      ...alias(
        defineFunction({
          name: lengthName as string,
          args: [arg.string(), ...g, arg.number().optional(), arg.bool().optional()],
          run: (ctx, name, ...rest) => {
            const guild = guildArg ? (rest.shift() as string | undefined) : undefined
            const [length, decimals] = rest as [number | undefined, boolean | undefined]
            const n = db.count(type, name, part(ctx, lengthName as string, guild)) / (length && length > 0 ? length : 1)
            return decimals ? n : Math.ceil(n)
          },
        }),
        ...lengthAliases,
      ),
    ]
  }

  const changeField = (name: string, key: "event" | "old") =>
    defineFunction({
      name,
      args: [opt()],
      run: (ctx, field) => {
        const data = discord(ctx)[key] as Change | undefined
        if (!data) return null
        return field ? ((data as unknown as { [k: string]: Value })[field] ?? null) : (data as unknown as Value)
      },
    })

  const cooldowns = (label: string, type: VarType, extra: Arg[]): FunctionDef[] => {
    const lower = label.toLowerCase()
    const key = (ctx: Ctx, fn: string, name: string, rest: unknown[]) => {
      if (type === "global") return `cd:${name}_global`
      const [id, guild] = target(ctx, type, fn, rest[0] as string, rest[1] as string)
      return `cd:${[name, lower, ...(type === "member" ? [guild, id] : [id])].join("_")}`
    }
    const left = (k: string) => Math.max(0, Number(db.kvGet(k) ?? 0) - Date.now())
    return [
      defineFunction({
        name: `$${lower}Cooldown`,
        args: [arg.string(), arg.string(), arg.lazy().optional(), ...extra],
        run: (ctx, name, time, code, ...rest): Result | Promise<Result> => {
          const k = key(ctx, `$${lower}Cooldown`, name, rest)
          const remaining = left(k)
          if (remaining > 0) {
            if (!code) return new Signal("stop")
            ctx.scope.set("cooldown", remaining)
            return then(code(), (r) => (r instanceof Signal ? r : new Signal("return", stringify(r))))
          }
          const ms = parseDuration(time)
          db.kvSet(k, Date.now() + ms, ms)
          return null
        },
      }),
      defineFunction({
        name: `$get${label}CooldownTime`,
        args: [arg.string(), ...extra],
        run: (ctx, name, ...rest) => left(key(ctx, `$get${label}CooldownTime`, name, rest)),
      }),
      defineFunction({
        name: `$delete${label}Cooldown`,
        args: [arg.string(), ...extra],
        run: (ctx, name, ...rest) => db.kvDelete(key(ctx, `$delete${label}Cooldown`, name, rest)),
      }),
    ]
  }

  return [
    ...scoped("User", "user", [opt()]),
    ...scoped("Guild", "guild", [opt()]),
    ...scoped("Global", "global", []),
    ...scoped("Member", "member", [opt(), opt()]),
    ...scoped("Channel", "channel", [opt()]),
    ...scoped("Role", "role", [arg.string()]),
    ...scoped("Message", "message", [opt()]),
    ...scoped("Server", "guild", [opt()]),
    defineFunction({
      name: "$setVar",
      args: [arg.string(), arg.string(), arg.any()],
      run: (_ctx, name, id, value) => db.set("custom", name, id, value),
    }),
    defineFunction({
      name: "$getVar",
      args: [arg.string(), arg.string(), arg.any().optional()],
      run: (_ctx, name, id, fallback) =>
        db.has("custom", name, id) || fallback === undefined ? db.get("custom", name, id) : fallback,
    }),
    defineFunction({
      name: "$deleteVar",
      args: [arg.string(), arg.string()],
      run: (_ctx, name, id) => db.delete("custom", name, id),
    }),
    defineFunction({
      name: "$hasVar",
      args: [typed(), arg.string(), opt(), opt()],
      run: (ctx, type, name, id, guild) =>
        db.has(type as VarType, name, ...target(ctx, type as VarType, "$hasVar", id, guild)),
    }),
    defineFunction({
      name: "$incrementVar",
      args: [typed(), arg.string(), arg.number().optional(), opt(), opt()],
      run: (ctx, type, name, amount, id, guild) => {
        const [who, partition] = target(ctx, type as VarType, "$incrementVar", id, guild)
        return db.increment(type as VarType, name, who, amount ?? 1, partition)
      },
    }),
    defineFunction({
      name: "$expireVar",
      args: [typed(), arg.string(), arg.string(), opt(), opt()],
      run: (ctx, type, name, time, id, guild) => {
        const [who, partition] = target(ctx, type as VarType, "$expireVar", id, guild)
        return db.expire(type as VarType, name, who, parseDuration(time), partition)
      },
    }),
    defineFunction({
      name: "$getVarExpiry",
      args: [typed(), arg.string(), opt(), opt()],
      run: (ctx, type, name, id, guild) => {
        const [who, partition] = target(ctx, type as VarType, "$getVarExpiry", id, guild)
        return db.ttl(type as VarType, name, who, partition)
      },
    }),
    defineFunction({
      name: "$bulkSetVar",
      args: [typed(), arg.string(), arg.string(), opt()],
      run: (ctx, type, name, json, guild) => {
        let entries: { [id: string]: Value }
        try {
          entries = JSON.parse(json)
        } catch {
          throw new DefeatError("$bulkSetVar expects a JSON object of id: value")
        }
        if (!isObject(entries) || Array.isArray(entries))
          throw new DefeatError("$bulkSetVar expects a JSON object of id: value")
        const partition =
          type === "member" || type === "role"
            ? contextGuild(ctx, "$bulkSetVar", guild)
            : type === "channel"
              ? guild || anyGuild(ctx)
              : ""
        return db.bulkSet(type as VarType, name, Object.entries(entries), partition)
      },
    }),
    ...board("User", "user", false),
    ...board("Member", "member", true),
    ...board("Channel", "channel", true),
    ...board("Guild", "guild", false, "Server"),
    ...cooldowns("Global", "global", []),
    ...cooldowns("User", "user", [opt()]),
    ...cooldowns("Guild", "guild", [opt()]),
    ...cooldowns("Channel", "channel", [opt()]),
    ...cooldowns("Member", "member", [opt(), opt()]),
    changeField("$data", "event"),
    changeField("$newData", "event"),
    changeField("$oldData", "old"),
    ...alias(
      defineFunction({
        name: "$dbPing",
        args: [arg.bool().optional()],
        run: (_ctx, full) => {
          const ms = db.ping()
          return full ? ms : Number(ms.toFixed(2))
        },
      }),
      "$dbLatency",
    ),
    ...alias(
      defineFunction({ name: "$getDB", run: () => db.find() as unknown as Value }),
      "$getDataBase",
      "$getRecords",
    ),
    ...alias(
      defineFunction({
        name: "$searchDB",
        args: [opt(), opt(), typed().optional(), opt(), opt()],
        run: (_ctx, name, id, type, value, guildId) =>
          db.find({ name, id, type: type as VarType | undefined, value, guildId }) as unknown as Value,
      }),
      "$searchRecords",
      "$searchDataBase",
    ),
    ...alias(
      defineFunction({
        name: "$deleteRecords",
        args: [opt(), opt(), typed().optional(), opt(), opt()],
        run: (_ctx, name, id, type, value, guildId) =>
          db.deleteWhere({ name, id, type: type as VarType | undefined, value, guildId }),
      }),
      "$deleteVars",
      "$deleteVariables",
    ),
    ...alias(defineFunction({ name: "$wipeDB", run: () => db.wipe() }), "$deleteDB", "$clearDB"),
    defineFunction({
      name: "$dbTransaction",
      args: [arg.lazy()],
      run: (_ctx, code) => db.transaction(() => code()),
    }),
    defineFunction({ name: "$dbExport", run: () => db.export() as unknown as Value }),
    defineFunction({
      name: "$dbImport",
      args: [arg.string(), arg.bool().optional()],
      run: (_ctx, json, clear) => {
        let backup: Backup
        try {
          backup = JSON.parse(json)
        } catch {
          throw new DefeatError("$dbImport expects a JSON backup")
        }
        return db.import(backup, clear ?? false)
      },
    }),
  ]
}

export function defeatDB(options: DefeatDBOptions = {}): Extension & { db: DefeatDB } {
  const db = new DefeatDB(options)
  return {
    db,
    ...defineExtension({
      name: "@bydefeat/defeatdb",
      functions: functions(db),
      events: DB_EVENTS,
      store: db.store,
      setup(client: DefeatClient) {
        db.listeners.add((event, data, old) => client.emit(event, { event: data, old }))
      },
    }),
  }
}

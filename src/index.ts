import { AsyncLocalStorage, AsyncResource } from "node:async_hooks"
import {
  type Arg,
  arg,
  type Ctx,
  contextChannel,
  contextGuild,
  contextUser,
  currentMessage,
  currentTenant,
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
  type Tenant,
  then,
  type Value,
} from "@bydefeat/defeatscript"

import {
  type Backend,
  type Driver,
  type KvRow,
  openSqlite,
  openUrl,
  type Row,
  SqliteBackend,
  type TxOutcome,
} from "./backends"

export {
  type Backend,
  DenoKvBackend,
  type Driver,
  type Key,
  type KvRow,
  MongoBackend,
  RedisBackend,
  type Row,
  type Scope,
  SqlBackend,
  SqliteBackend,
  type Statement,
  type TxOutcome,
} from "./backends"

export const VAR_TYPES = ["user", "member", "channel", "role", "guild", "message", "global", "custom"] as const
export type VarType = (typeof VAR_TYPES)[number]
export const VALUE_TYPES = ["number", "string", "bool", "json", "any"] as const
export type ValueType = (typeof VALUE_TYPES)[number]
export type VarSpec = { type: ValueType; default?: Value | (() => Value) }
export type DBEvent = "variableCreate" | "variableUpdate" | "variableDelete"
export const DB_EVENTS: DBEvent[] = ["variableCreate", "variableUpdate", "variableDelete"]
export type DBRecord = { type: VarType; name: string; id: string; guildId: string; value: Value; expires: number }
export type Change = Omit<DBRecord, "expires">
/** tenant: the sandbox tenant whose code made the change, so handlers of the event run as that tenant. */
export type Listener = (event: DBEvent, data: Change, old?: Change, tenant?: Tenant) => void
/** bigint: the value is a bigint written as a string, since JSON has none (backups without it import as before) */
export type Backup = {
  version: 1
  vars: (DBRecord & { bigint?: true })[]
  kv: { key: string; value: Value; expires: number; bigint?: true }[]
}
export type Filter = Partial<{ type: VarType; name: string; id: string; guildId: string; value: string }>

export interface DefeatDBOptions {
  path?: string
  database?: Driver
  url?: string
  backend?: Backend
  variables?: { [name: string]: VarSpec | Value }
}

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

/** Partition of rows that belong to no guild (user, global, custom...) for one sandbox tenant. */
const TENANT_PART = "@tenant:"

/**
 * A tenant's name in keys, as DefeatScript's tenantKey gives it: its guild, or for a DM its channel
 * (each DM is a tenant of its own), so the client's tenant store and these partitions line up.
 */
const keyOf = (tenant: Tenant): string => {
  const dm = (tenant as Tenant & { dm?: string }).dm
  return tenant.guild ?? (dm ? `dm-${dm}` : "dm")
}
const VAR_KEY = /^var:(user|guild|global):([^:]*):([\s\S]*)$/
const whole = (n: number) => Math.min(Number.MAX_SAFE_INTEGER, Math.max(0, Math.trunc(n) || 0))
/** A time in whole ms that every database stores exactly (PostgreSQL and MySQL as BIGINT). */
const time = (t: number) => Math.max(-Number.MAX_SAFE_INTEGER, Math.min(Number.MAX_SAFE_INTEGER, Math.round(t) || 0))
/** When a TTL from now runs out, 0 for none; a TTL too long to store is as good as none running out. */
const expiry = (ttl: number, now = Date.now()) => (ttl > 0 ? time(now + ttl) : 0)
/** A value as a backup holds it: bigints as tagged strings, so they survive JSON. */
const backupValue = (v: Value): { value: Value; bigint?: true } =>
  typeof v === "bigint" ? { value: String(v), bigint: true } : { value: v }
const restored = (r: { value: Value; bigint?: unknown }): Value =>
  r.bigint === true && typeof r.value === "string" ? BigInt(r.value) : r.value

const attempt = <T, U>(
  f: () => MaybePromise<T>,
  ok: (v: T) => MaybePromise<U>,
  fail: (e: unknown) => MaybePromise<U>,
): MaybePromise<U> => {
  let r: MaybePromise<T>
  try {
    r = f()
  } catch (e) {
    return fail(e)
  }
  return r instanceof Promise ? r.then(ok, fail) : ok(r)
}

const seq = <T>(items: readonly T[], f: (item: T) => MaybePromise<unknown>, i = 0): MaybePromise<void> => {
  for (; i < items.length; i++) {
    const r = f(items[i] as T)
    if (r instanceof Promise) return r.then(() => seq(items, f, i + 1))
  }
}

type Pending = [DBEvent, Change, Change | undefined, Tenant | undefined]

/** The most a sandbox tenant's data in DefeatDB may take: the client's store limits. */
export type StoreLimits = { storeKeys: number; storeBytes: number }

/** A tenant's stored keys and bytes, as last counted and kept up to date since. */
interface Usage {
  keys: number
  bytes: number
  /** what writes in flight may add, held for them so concurrent writes cannot all pass */
  heldKeys: number
  heldBytes: number
  /** when it was last counted from the database, 0 before */
  at: number
  /** the count in flight, and what writes added while it ran (it may have missed them) */
  counting?: Promise<void>
  since?: { keys: number; bytes: number }
}

/** How often at most a tenant's use is counted again before a write is refused (expired rows go uncounted). */
const RECOUNT_MS = 5_000

/** Bytes of a value as JSON text, as the client's store counts them. */
const jsonSize = (v: Value): number =>
  JSON.stringify(v, (_, x) => (typeof x === "bigint" ? x.toString() : x))?.length ?? 0
const rowSize = (type: VarType, name: string, id: string, value: Value): number =>
  type.length + name.length + id.length + 2 + jsonSize(value)

/** One transaction, or a nested one inside it, as code running inside it sees it. */
interface TxState {
  /**
   * Events of its writes, waiting for it to commit. Then they go to the transaction it is nested in, or
   * fire if it was the outermost; if it rolls back they are dropped, and nobody else's with them.
   */
  pending: Pending[]
  /** this transaction rolled back or refused its code: anything still running from it must not write */
  aborted: boolean
  /** over: events of code it started that outlives it go where its own went */
  done: boolean
  parent?: TxState
}

const abortedChain = (tx: TxState | undefined): boolean => !!tx && (tx.aborted || abortedChain(tx.parent))
/** The innermost transaction of tx's chain still running, which events of code in tx wait in. */
const collecting = (tx: TxState | undefined): TxState | undefined => (!tx?.done ? tx : collecting(tx.parent))

export class DefeatDB {
  readonly backend: Backend
  readonly variables = new Map<string, VarSpec>()
  readonly listeners = new Set<Listener>()
  /**
   * Told of an error a listener threw. The change it was told of was made all the same, and the other
   * listeners and events still run. The extension reports them to the client; otherwise console.error.
   */
  onError: (error: unknown) => void = (error) => console.error(error)
  private readonly queue = new AsyncLocalStorage<TxState>()
  private readonly sweeper: ReturnType<typeof setInterval>
  /**
   * Under sandbox: what each tenant's variables and key-value entries (cooldowns) may take, a budget of their
   * own next to the client's store. Set by the extension from the client's tenantLimits; undefined: no limit.
   */
  limits?: StoreLimits
  private readonly usage = new Map<string, Usage>()
  /** Runs fn outside any transaction: a tenant's use is counted from what is committed. */
  private readonly detached = AsyncResource.bind(<T>(fn: () => T): T => fn())

  constructor(options: DefeatDBOptions = {}) {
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
    if (problems.length) throw new Error(`@bydefeat/defeat.db: invalid variables:\n${problems.join("\n")}`)
    this.backend =
      options.backend ??
      (options.url
        ? openUrl(options.url)
        : new SqliteBackend(options.database ?? openSqlite(options.path ?? "defeatdb.sqlite")))
    const swept = this.sweep()
    if (swept instanceof Promise) swept.catch(() => {})
    this.sweeper = setInterval(
      () =>
        attempt(
          () => this.sweep(),
          () => {},
          () => {},
        ),
      60_000,
    )
    ;(this.sweeper as { unref?: () => void }).unref?.()
  }

  sweep(): MaybePromise<void> {
    return this.backend.sweep(Date.now())
  }

  private emit(event: DBEvent, data: Change, old?: Change): void {
    const tx = this.queue.getStore()
    // the write belongs to a transaction that rolled back: it did not happen, so neither did its event
    if (abortedChain(tx)) return
    const tenant = currentTenant()
    const shown = (c: Change): Change => ({ ...c, guildId: c.guildId.startsWith(TENANT_PART) ? "" : c.guildId })
    const item: Pending = [event, shown(data), old && shown(old), tenant]
    const waiting = collecting(tx)
    if (waiting) waiting.pending.push(item)
    else this.fire([item])
  }

  /** Tells every listener of the events, in order; one that throws is reported and the rest still run. */
  private fire(events: Pending[]): void {
    for (const [event, data, old, tenant] of events)
      for (const l of this.listeners) {
        try {
          l(event, data, old, tenant)
        } catch (e) {
          try {
            this.onError(e)
          } catch {}
        }
      }
  }

  /** A transaction is over and its writes stayed: its events go to the one it is nested in, or fire. */
  private deliver(tx: TxState): void {
    const events = tx.pending.splice(0)
    if (abortedChain(tx.parent)) return
    const waiting = collecting(tx.parent)
    if (waiting) waiting.pending.push(...events)
    else this.fire(events)
  }

  /**
   * The partition a row is stored under. Under a sandbox tenant, rows of no guild go to a partition of the
   * tenant's own, and a guild partition must be the tenant's guild: one guild's script never reaches
   * another guild's data, its user and global variables included.
   */
  private part(guild: string): string {
    const tenant = currentTenant()
    if (!tenant) return guild
    const own = `${TENANT_PART}${keyOf(tenant)}`
    if (!guild || guild === own) return own
    if (guild !== tenant.guild) throw new DefeatError(`Data of guild ${guild} is outside this script's sandbox`)
    return guild
  }

  /** Under a sandbox tenant, key-value entries live under the same prefix the client's tenant store uses. */
  private kvKey(key: string): [string, number] {
    const tenant = currentTenant()
    if (!tenant) return [key, 0]
    // always prefixed, like the client's tenant store: a key that looks prefixed already is still the tenant's own
    const prefix = `tenant:${keyOf(tenant)}:`
    return [prefix + key, prefix.length]
  }

  /** Refuses database-wide operations inside a sandboxed run. */
  private whole(what: string): void {
    if (currentTenant()) throw new DefeatError(`${what} works on the whole database, which a sandboxed script cannot`)
  }

  /** Refuses writes from code a failed transaction started, which would otherwise land outside it. */
  private writable(): void {
    if (abortedChain(this.queue.getStore()))
      throw new DefeatError("This write belongs to a transaction that was rolled back, so it was not made")
  }

  /** The current sandbox tenant and its use, when its data is limited. */
  private quota(): { tenant: Tenant; usage: Usage; limits: StoreLimits } | undefined {
    const tenant = currentTenant()
    const limits = this.limits
    if (!tenant || !limits) return undefined
    if (limits.storeKeys === Number.POSITIVE_INFINITY && limits.storeBytes === Number.POSITIVE_INFINITY)
      return undefined
    const key = keyOf(tenant)
    let usage = this.usage.get(key)
    if (!usage) {
      // forget the oldest tenants first: one entry per DM channel ever seen must not pile up
      if (this.usage.size >= 10_000)
        for (const [k, u] of this.usage) if (!u.heldKeys && this.usage.delete(k) && this.usage.size < 9_000) break
      usage = { keys: 0, bytes: 0, heldKeys: 0, heldBytes: 0, at: 0 }
      this.usage.set(key, usage)
    }
    return { tenant, usage, limits }
  }

  /** Counts a tenant's rows, in its partitions, and key-value entries, under its prefix, from the database. */
  private countUsage(tenant: Tenant, u: Usage): MaybePromise<void> {
    if (u.counting) return u.counting
    const name = keyOf(tenant)
    const prefix = `tenant:${name}:`
    const since = { keys: 0, bytes: 0 }
    u.since = since
    const now = Date.now()
    const vars = (guild: string | undefined) => (guild ? this.backend.find({ guildId: guild }, now) : [])
    const done = this.detached(() =>
      then(vars(`${TENANT_PART}${name}`), (own) =>
        then(vars(tenant.guild), (guild) =>
          then(this.backend.kvList(prefix, now), (kv: KvRow[]) => {
            const rows = [...own, ...guild]
            u.keys = rows.length + kv.length + since.keys
            u.bytes =
              rows.reduce((n, r) => n + rowSize(r.type, r.name, r.id, decode(r.value, r.kind)), 0) +
              kv.reduce((n, r) => n + r.key.length - prefix.length + jsonSize(decode(r.value, r.kind)), 0) +
              since.bytes
            u.at = Date.now()
          }),
        ),
      ),
    )
    if (!(done instanceof Promise)) {
      u.since = undefined
      return
    }
    u.counting = done.finally(() => {
      u.counting = undefined
      u.since = undefined
    })
    return u.counting
  }

  /** Records a change of the current tenant's use that was made. */
  private used(keys: number, bytes: number): void {
    const q = this.quota()
    if (!q?.usage.at) return
    const u = q.usage
    u.keys = Math.max(0, u.keys + keys)
    u.bytes = Math.max(0, u.bytes + bytes)
    if (u.since) {
      u.since.keys += keys
      u.since.bytes += bytes
    }
  }

  /**
   * Holds room for a write of the current tenant that adds keys and bytes, or refuses it once the tenant's
   * data would go over its limits (counted again first, at most every few seconds, so expired data frees
   * its room). The returned function is called with whether the write was made.
   */
  private reserve(keys: number, size: () => number): MaybePromise<((made: boolean) => void) | undefined> {
    const q = this.quota()
    if (!q) return undefined
    const { tenant, usage: u, limits } = q
    const bytes = size()
    const fits = () =>
      (keys <= 0 || u.keys + u.heldKeys + keys <= limits.storeKeys) &&
      (bytes <= 0 || u.bytes + u.heldBytes + bytes <= limits.storeBytes)
    const hold = () => {
      u.heldKeys += keys
      u.heldBytes += bytes
      return (made: boolean) => {
        u.heldKeys -= keys
        u.heldBytes -= bytes
        if (made) this.used(keys, bytes)
      }
    }
    const refuse = (): never => {
      throw new DefeatError(
        `${tenant.guild ? "This server" : "This DM"}'s scripts would store more than ${limits.storeKeys} keys or ${limits.storeBytes} bytes: the sandbox quota is reached`,
      )
    }
    return then(u.at ? undefined : this.countUsage(tenant, u), () => {
      if (fits()) return hold()
      if (Date.now() - u.at < RECOUNT_MS) refuse()
      return then(this.countUsage(tenant, u), () => (fits() ? hold() : refuse()))
    })
  }

  /** Runs a write that changes the current tenant's use by keys and size() bytes, within its limits. */
  private within<T>(keys: number, size: () => number, write: () => MaybePromise<T>): MaybePromise<T> {
    return then(this.reserve(keys, size), (held) => {
      // the transaction may have rolled back while the room was looked for
      this.writable()
      return attempt(
        write,
        (r) => {
          held?.(true)
          return r
        },
        (e) => {
          held?.(false)
          throw e
        },
      )
    })
  }

  transaction<T>(fn: () => MaybePromise<T>): MaybePromise<T> {
    this.writable()
    const tx: TxState = { pending: [], aborted: false, done: false, parent: this.queue.getStore() }
    const outcome: TxOutcome = {}
    return attempt(
      () => this.queue.run(tx, () => this.backend.transaction(fn, outcome)),
      (result) => {
        tx.done = true
        this.deliver(tx)
        return result
      },
      (e) => {
        tx.done = true
        // without a rollback (MongoDB on a standalone server, or nested there) its writes stayed: so do their
        // events, and code it started may go on writing like the rest of the code around it
        if (outcome.rolledBack === false) this.deliver(tx)
        else {
          // a nested transaction rolls back to its savepoint only and the outer one may still commit, but
          // code the failed one started must not write into the outer one
          tx.pending.length = 0
          tx.aborted = true
        }
        throw e
      },
    )
  }

  private defaultOf(name: string): Value | null {
    const spec = this.variables.get(name)
    const d = spec?.default
    if (d === undefined) return null
    return typeof d === "function" ? coerce(spec?.type ?? "any", name, d()) : d
  }

  private row(type: VarType, name: string, id: string, guild: string): MaybePromise<Row | undefined> {
    return this.backend.row([type, name, guild, id], Date.now())
  }

  private old(type: VarType, name: string, id: string, guild: string): MaybePromise<Row | undefined> {
    return this.listeners.size || this.quota() ? this.row(type, name, id, guild) : undefined
  }

  private changed(type: VarType, name: string, id: string, guild: string, value: Value, old?: Row): void {
    if (!this.listeners.size) return
    const data: Change = { type, name, id, guildId: guild, value }
    if (old) this.emit("variableUpdate", data, { ...data, value: decode(old.value, old.kind) })
    else this.emit("variableCreate", data)
  }

  has(type: VarType, name: string, id = "", guild = ""): MaybePromise<boolean> {
    guild = this.part(guild)
    return then(this.row(type, name, id, guild), (r) => r !== undefined)
  }

  get(type: VarType, name: string, id = "", guild = "", fallback?: Value): MaybePromise<Value | null> {
    guild = this.part(guild)
    return then(this.row(type, name, id, guild), (r) =>
      r ? decode(r.value, r.kind) : fallback !== undefined ? fallback : this.defaultOf(name),
    )
  }

  set(type: VarType, name: string, id: string, value: Value, guild = "", ttl = 0): MaybePromise<void> {
    this.writable()
    guild = this.part(guild)
    const spec = this.variables.get(name)
    const v = spec ? coerce(spec.type, name, value) : value
    const [stored, kind] = encode(v)
    return then(this.old(type, name, id, guild), (old) => {
      // the transaction may have rolled back while the old value was read
      this.writable()
      const size = () => rowSize(type, name, id, v) - (old ? rowSize(type, name, id, decode(old.value, old.kind)) : 0)
      return then(
        this.within(old ? 0 : 1, size, () =>
          this.backend.put({ type, name, guild, id, value: stored, kind, expires: expiry(ttl) }),
        ),
        () => this.changed(type, name, id, guild, v, old),
      )
    })
  }

  delete(type: VarType, name: string, id = "", guild = ""): MaybePromise<boolean> {
    this.writable()
    guild = this.part(guild)
    return then(this.old(type, name, id, guild), (old) => {
      this.writable()
      return then(this.backend.remove([type, name, guild, id], Date.now()), (gone) => {
        if (old) {
          const value = decode(old.value, old.kind)
          if (gone && this.quota()) this.used(-1, -rowSize(type, name, id, value))
          this.emit("variableDelete", { type, name, id, guildId: guild, value })
        }
        return gone
      })
    })
  }

  increment(type: VarType, name: string, id = "", amount = 1, guild = ""): MaybePromise<number> {
    this.writable()
    guild = this.part(guild)
    if (!Number.isFinite(amount)) throw new DefeatError(`Cannot increment by ${amount}`)
    const spec = this.variables.get(name)
    if (spec && spec.type !== "number" && spec.type !== "any")
      throw new DefeatError(`Variable "${name}" is ${spec.type}, it cannot be incremented`)
    const base = this.defaultOf(name)
    const initial = (typeof base === "number" ? base : 0) + amount
    return then(this.old(type, name, id, guild), (old) => {
      this.writable()
      const size = (v: Value) => rowSize(type, name, id, v)
      return then(
        this.within(
          old ? 0 : 1,
          () => (old ? 0 : size(initial)),
          () => this.backend.increment([type, name, guild, id], initial, amount, Date.now()),
        ),
        (n) => {
          if (n === undefined) throw new DefeatError(`Variable "${name}" does not hold a number`)
          // a number that grew or shrank by a few digits: counted, not checked
          if (this.quota()) this.used(0, size(n) - (old ? size(decode(old.value, old.kind)) : size(initial)))
          this.changed(type, name, id, guild, n, old)
          return n
        },
      )
    })
  }

  expire(type: VarType, name: string, id = "", ttl = 0, guild = ""): MaybePromise<boolean> {
    this.writable()
    guild = this.part(guild)
    const now = Date.now()
    return this.backend.expire([type, name, guild, id], expiry(ttl, now), now)
  }

  ttl(type: VarType, name: string, id = "", guild = ""): MaybePromise<number> {
    guild = this.part(guild)
    return then(this.row(type, name, id, guild), (r) => (r?.expires ? Math.max(0, r.expires - Date.now()) : 0))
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
  ): MaybePromise<{ id: string; value: number; position: number }[]> {
    limit = whole(limit)
    offset = whole(offset)
    guild = this.part(guild)
    if (!limit) return []
    return then(this.backend.leaderboard([type, name, guild], order !== "asc", limit, offset, Date.now()), (rows) =>
      rows.map((r, i) => ({ id: r.id, value: r.value, position: offset + i + 1 })),
    )
  }

  rank(type: VarType, name: string, id: string, { guild = "", order = "desc" } = {}): MaybePromise<number> {
    guild = this.part(guild)
    return then(this.row(type, name, id, guild), (mine) =>
      typeof mine?.value !== "number"
        ? 0
        : then(this.backend.rank([type, name, guild], id, mine.value, order !== "asc", Date.now()), (n) => n + 1),
    )
  }

  count(type: VarType, name: string, guild = ""): MaybePromise<number> {
    guild = this.part(guild)
    return this.backend.count([type, name, guild], Date.now())
  }

  private toRecord = (r: Row): DBRecord => ({
    type: r.type,
    name: r.name,
    id: r.id,
    guildId: r.guild,
    value: decode(r.value, r.kind),
    expires: r.expires,
  })

  find(filter: Filter = {}): MaybePromise<DBRecord[]> {
    const tenant = currentTenant()
    if (!tenant) return then(this.backend.find(filter, Date.now()), (rows) => rows.map(this.toRecord))
    // a tenant sees its own rows only, its no-guild partition shown as no guild
    // each partition is queried on its own, so the database filters by its index instead of this process
    const own = this.part("")
    const { guildId, ...rest } = filter
    const partitions = guildId
      ? [guildId === tenant.guild ? guildId : own]
      : [own, ...(tenant.guild ? [tenant.guild] : [])]
    if (guildId && guildId !== tenant.guild) return []
    const now = Date.now()
    return then(
      partitions.length === 1
        ? this.backend.find({ ...rest, guildId: partitions[0] }, now)
        : then(this.backend.find({ ...rest, guildId: own }, now), (a) =>
            then(this.backend.find({ ...rest, guildId: partitions[1] }, now), (b) => [...a, ...b]),
          ),
      (rows) => rows.map((r) => ({ ...this.toRecord(r), guildId: r.guild === own ? "" : r.guild })),
    )
  }

  deleteWhere(filter: Filter = {}): MaybePromise<number> {
    this.writable()
    if (!this.listeners.size && !currentTenant()) return this.backend.deleteWhere(filter, Date.now())
    return this.transaction(() =>
      then(this.find(filter), (records) => {
        let n = 0
        return then(
          seq(records, (r) =>
            then(this.delete(r.type, r.name, r.id, r.guildId), (gone) => {
              if (gone) n++
            }),
          ),
          () => n,
        )
      }),
    )
  }

  bulkSet(type: VarType, name: string, entries: [string, Value][], guild = ""): MaybePromise<number> {
    // a global variable has no ID: each entry would be a row nothing reads
    if (type === "global" && entries.some(([id]) => id !== ""))
      throw new DefeatError(
        "$bulkSetVar sets a variable for many IDs, and global variables have none: use $setGlobalVar",
      )
    return this.transaction(() =>
      then(
        seq(entries, ([id, value]) => this.set(type, name, id, value, guild)),
        () => entries.length,
      ),
    )
  }

  wipe(): MaybePromise<void> {
    this.writable()
    if (!currentTenant()) return this.backend.wipe()
    // a tenant's wipe removes its own variables and key-value entries only
    return then(this.deleteWhere(), () => then(this.kvList(""), (rows) => seq(rows, ([key]) => this.kvDelete(key))))
  }

  // The kv functions confine a sandbox tenant to its own prefix. store does not: the client hands each
  // tenant a store that already prefixes its keys, and its own entries (schedules) belong to no tenant.

  kvGet(key: string, scoped = true): MaybePromise<Value | undefined> {
    if (scoped) [key] = this.kvKey(key)
    return then(this.backend.kvGet(key, Date.now()), (r) => (r ? decode(r.value, r.kind) : undefined))
  }

  kvSet(key: string, value: Value, ttl = 0, scoped = true): MaybePromise<void> {
    this.writable()
    let cut = 0
    if (scoped) [key, cut] = this.kvKey(key)
    const [stored, kind] = encode(value)
    const put = () => this.backend.kvPut({ key, value: stored, kind, expires: expiry(ttl) })
    if (!scoped || !this.quota()) return put()
    const size = (v: Value) => key.length - cut + jsonSize(v)
    return then(this.backend.kvGet(key, Date.now()), (old) =>
      this.within(old ? 0 : 1, () => size(value) - (old ? size(decode(old.value, old.kind)) : 0), put),
    )
  }

  kvDelete(key: string, scoped = true): MaybePromise<boolean> {
    this.writable()
    let cut = 0
    if (scoped) [key, cut] = this.kvKey(key)
    // an entry past its expiry is gone already: it is cleared, but did not exist to delete
    return then(this.backend.kvGet(key, Date.now()), (live) =>
      then(this.backend.kvDelete(key), (deleted) => {
        const gone = deleted && live !== undefined && live !== null
        if (gone && scoped && this.quota()) this.used(-1, -(key.length - cut + jsonSize(decode(live.value, live.kind))))
        return gone
      }),
    )
  }

  kvList(prefix: string, scoped = true): MaybePromise<[string, Value][]> {
    const [full, cut] = scoped ? this.kvKey(prefix) : [prefix, 0]
    return then(this.backend.kvList(full, Date.now()), (rows) =>
      rows.map((r): [string, Value] => [r.key.slice(cut), decode(r.value, r.kind)]),
    )
  }

  readonly store: Store = {
    get: (key) => {
      const m = VAR_KEY.exec(key)
      return m
        ? then(this.get(m[1] as VarType, m[3] as string, m[1] === "global" ? "" : m[2]), (v) => v ?? undefined)
        : this.kvGet(key, false)
    },
    set: (key, value, ttl) => {
      const m = VAR_KEY.exec(key)
      return m
        ? this.set(m[1] as VarType, m[3] as string, m[1] === "global" ? "" : (m[2] as string), value, "", ttl)
        : this.kvSet(key, value, ttl, false)
    },
    delete: (key) => {
      const m = VAR_KEY.exec(key)
      return m ? this.delete(m[1] as VarType, m[3] as string, m[1] === "global" ? "" : m[2]) : this.kvDelete(key, false)
    },
    list: (prefix) => this.kvList(prefix, false),
  }

  export(): MaybePromise<Backup> {
    this.whole("$dbExport")
    return then(this.find(), (vars) =>
      then(this.backend.kvList("", Date.now()), (kv) => ({
        version: 1 as const,
        vars: vars.map((r) => ({ ...r, ...backupValue(r.value) })),
        kv: kv.map((r) => ({ key: r.key, ...backupValue(decode(r.value, r.kind)), expires: r.expires })),
      })),
    )
  }

  import(backup: Backup, clear = false): MaybePromise<number> {
    this.whole("$dbImport")
    this.writable()
    if (!isObject(backup) || backup.version !== 1 || !Array.isArray(backup.vars) || !Array.isArray(backup.kv))
      throw new DefeatError("Invalid DefeatDB backup")
    const str = (v: unknown) => typeof v === "string"
    return this.transaction(() =>
      then(clear ? this.wipe() : undefined, () =>
        then(
          seq(backup.vars, (r) => {
            if (
              !isObject(r) ||
              !VAR_TYPES.includes(r.type) ||
              !str(r.name) ||
              !str(r.id) ||
              !str(r.guildId) ||
              r.value === undefined
            )
              throw new DefeatError(`Invalid backup record ${JSON.stringify(r)}`)
            const [value, kind] = encode(restored(r))
            return this.backend.put({
              type: r.type,
              name: r.name,
              guild: r.guildId,
              id: r.id,
              value,
              kind,
              expires: time(Number(r.expires)),
            })
          }),
          () =>
            then(
              seq(backup.kv, (r) => {
                if (!isObject(r) || !str(r.key) || r.value === undefined)
                  throw new DefeatError(`Invalid backup entry ${JSON.stringify(r)}`)
                const [value, kind] = encode(restored(r))
                return this.backend.kvPut({ key: r.key, value, kind, expires: time(Number(r.expires)) })
              }),
              () => backup.vars.length + backup.kv.length,
            ),
        ),
      ),
    )
  }

  ping(): MaybePromise<number> {
    const start = performance.now()
    return then(this.backend.kvGet("", Date.now()), () => performance.now() - start)
  }

  close(): MaybePromise<void> {
    clearInterval(this.sweeper)
    return this.backend.close()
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
    if (!id) throw new DefeatError(`${fn} needs ${what}`)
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
      return [required("a role ID"), contextGuild(ctx, fn, guild)]
    case "guild":
      return [contextGuild(ctx, fn, id), ""]
    case "message":
      return [id || currentMessage(ctx, fn).id, ""]
    case "global":
      return ["", ""]
    default:
      return [required("an ID"), ""]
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
          return db.set(type, name, id, value, guild)
        },
      }),
      defineFunction({
        name: `$get${label}Var`,
        args: [arg.string(), ...extra, arg.any().optional()],
        run: (ctx, name, ...rest) => {
          const fallback = rest.pop() as Value | undefined
          const [id, guild] = at(ctx, `$get${label}Var`, rest)
          return db.get(type, name, id, guild, fallback)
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
            const out: string[] = []
            return then(
              db.leaderboard(type, name, { guild: part(ctx, listName, guild), order, limit, offset }),
              (rows) =>
                then(
                  each(rows.length, (i) => {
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
                  }),
                  (s) => s ?? out.join(separator ?? "\n"),
                ),
            )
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
              : then(
                  db.leaderboard(type, name, {
                    guild: part(ctx, idName as string, guild as string | undefined),
                    order,
                    limit: 1,
                    offset: position - 1,
                  }),
                  (rows) => rows[0]?.id ?? null,
                ),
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
            return then(db.count(type, name, part(ctx, lengthName as string, guild)), (count) => {
              const n = count / (length && length > 0 ? length : 1)
              return decimals ? n : Math.ceil(n)
            })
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

  const locks = new Map<string, Promise<unknown>>()
  /** Runs fn after every earlier fn for the same key has settled; synchronous when nothing is queued. */
  const exclusive = <T>(key: string, fn: () => T | Promise<T>): T | Promise<T> => {
    const prev = locks.get(key)
    const result = prev ? prev.then(fn, fn) : fn()
    if (!(result instanceof Promise)) return result
    const tail = result.then(
      () => {},
      () => {},
    )
    locks.set(key, tail)
    tail.then(() => locks.get(key) === tail && locks.delete(key))
    return result
  }

  const cooldowns = (label: string, type: VarType, extra: Arg[]): FunctionDef[] => {
    const lower = label.toLowerCase()
    const key = (ctx: Ctx, fn: string, name: string, rest: unknown[]) => {
      if (type === "global") return `cd:${name}_global`
      const [id, guild] = target(ctx, type, fn, rest[0] as string, rest[1] as string)
      return `cd:${[name, lower, ...(type === "member" ? [guild, id] : [id])].join("_")}`
    }
    const left = (k: string) => then(db.kvGet(k), (v) => Math.max(0, Number(v ?? 0) - Date.now()))
    // check and set as one step per key: with an async backend two runs could otherwise both see no
    // cooldown and both pass (it does not cover several processes sharing one database)
    const claim = (k: string, ms: () => number) =>
      exclusive(k, () =>
        then(left(k), (remaining) => (remaining > 0 ? remaining : then(db.kvSet(k, Date.now() + ms(), ms()), () => 0))),
      )
    return [
      defineFunction({
        name: `$${lower}Cooldown`,
        args: [arg.string(), arg.string(), arg.lazy().optional(), ...extra],
        run: (ctx, name, time, code, ...rest): Result | Promise<Result> => {
          const k = key(ctx, `$${lower}Cooldown`, name, rest)
          const ms = parseDuration(time)
          return then(
            claim(k, () => ms),
            (remaining) => {
              if (remaining <= 0) return null
              if (!code) return new Signal("stop")
              ctx.scope.set("cooldown", remaining)
              return then(code(), (r) => (r instanceof Signal ? r : new Signal("return", stringify(r))))
            },
          )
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
      run: (_ctx, name, id, fallback) => db.get("custom", name, id, "", fallback),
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
        run: (_ctx, full) => then(db.ping(), (ms) => (full ? ms : Number(ms.toFixed(2)))),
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
        run: (_ctx, name, id, type, value, guildId) => {
          // every filter empty (often a variable that happened to be empty) would delete every record
          if (![name, id, type, value, guildId].some(Boolean))
            throw new DefeatError("$deleteRecords needs at least one filter, use $wipeDB to delete everything")
          return db.deleteWhere({ name, id, type: type as VarType | undefined, value, guildId })
        },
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
    defineFunction({ name: "$dbExport", tier: "admin", run: () => db.export() as unknown as Value }),
    defineFunction({
      name: "$dbImport",
      tier: "admin",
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
      name: "@bydefeat/defeat.db",
      functions: functions(db),
      events: DB_EVENTS,
      store: db.store,
      setup(client: DefeatClient) {
        db.onError = (error) => client.report(error)
        // a guild's variables and cooldowns count against limits of their own, as large as its store's
        if (client.options.sandbox) db.limits = client.quotas.limits
        // handlers of a change run as the sandbox tenant whose code made it, not as whatever guild the
        // change's fields suggest. A change made by the bot's own code (no tenant) runs as the guild it
        // belongs to; one of no guild belongs to no tenant, so no sandboxed handler may see it.
        db.listeners.add((event, data, old, tenant) => {
          if (client.options.sandbox && !tenant) {
            if (!data.guildId) return
            tenant = { guild: data.guildId }
          }
          client.emit(event, { event: data, old, tenant })
        })
      },
    }),
  }
}

/**
 * The extension's functions for tools such as the language server, from an in-memory database: no file is
 * opened. Bots use defeatDB().
 */
export const definitions = (): Extension => {
  const ext = defeatDB({ path: ":memory:" })
  void ext.db.close()
  return ext
}

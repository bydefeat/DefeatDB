import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { DefeatDB } from "@/index"

const dir = mkdtempSync(join(tmpdir(), "defeatdb-bench-"))
const db = new DefeatDB({ path: join(dir, "bench.sqlite") })
const N = 50_000
const USERS = 10_000

const bench = (name: string, n: number, fn: (i: number) => unknown) => {
  const start = performance.now()
  for (let i = 0; i < n; i++) fn(i)
  const ms = performance.now() - start
  console.log(
    `${name.padEnd(28)} ${Math.round((n / ms) * 1000)
      .toLocaleString("en-US")
      .padStart(12)} ops/sec`,
  )
}

console.log(`DefeatDB on ${"Bun" in globalThis ? `Bun ${Bun.version}` : `Node ${process.version}`}, ${USERS} users`)
bench("set", N, (i) => db.set("user", "coins", `u${i % USERS}`, i))
bench(
  "set (transaction batch)",
  N,
  (i) =>
    i % 1000 === 0 &&
    db.bulkSet(
      "user",
      "coins",
      Array.from({ length: 1000 }, (_, j) => [`u${j % USERS}`, i + j]),
    ),
)
bench("get", N, (i) => db.get("user", "coins", `u${i % USERS}`))
bench("increment", N, (i) => db.increment("user", "coins", `u${i % USERS}`))
bench("leaderboard top 10", 5_000, () => db.leaderboard("user", "coins"))
bench("leaderboard page 50", 5_000, () => db.leaderboard("user", "coins", { offset: 500 }))
bench("rank lookup", 5_000, (i) => db.rank("user", "coins", `u${(i * 7) % USERS}`))
db.close()
rmSync(dir, { recursive: true, force: true })

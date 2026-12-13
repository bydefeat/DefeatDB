import { DefeatDB } from "@/index"

declare const self: Worker

self.onmessage = (e: MessageEvent<{ path: string; n: number; tx?: boolean }>) => {
  const db = new DefeatDB({ path: e.data.path })
  for (let i = 0; i < e.data.n; i++)
    if (e.data.tx) db.transaction(() => db.set("user", "tx", "shared", Number(db.get("user", "tx", "shared")) + 1))
    else db.increment("user", "coins", "shared")
  db.close()
  self.postMessage("done")
}

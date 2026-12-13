import { DefeatDB } from "@/index"

declare const self: Worker

self.onmessage = (e: MessageEvent<{ path: string; n: number }>) => {
  const db = new DefeatDB({ path: e.data.path })
  for (let i = 0; i < e.data.n; i++) db.increment("user", "coins", "shared")
  db.close()
  self.postMessage("done")
}

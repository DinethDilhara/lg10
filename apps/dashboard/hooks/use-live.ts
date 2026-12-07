"use client"

import { useEffect, useState } from "react"
import { message } from "@/lib/api"

export function useLive<T>(
  load: (signal: AbortSignal) => Promise<T>,
  {
    paused = false,
    interval = 3000,
    stopWhen,
  }: {
    paused?: boolean
    interval?: number
    stopWhen?: (value: T) => boolean
  } = {}
) {
  const [data, setData] = useState<T>()
  const [error, setError] = useState("")
  const [refresh, setRefresh] = useState(0)

  useEffect(() => {
    if (paused) return
    const controller = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function poll() {
      let terminal = false
      try {
        if (!document.hidden) {
          const next = await load(controller.signal)
          if (controller.signal.aborted) return
          terminal = stopWhen?.(next) ?? false
          setData(next)
          setError("")
        }
      } catch (error) {
        if (!controller.signal.aborted) setError(message(error))
      }
      if (!terminal && !controller.signal.aborted) {
        timer = setTimeout(poll, document.hidden ? 15000 : interval)
      }
    }
    void poll()
    return () => {
      controller.abort()
      clearTimeout(timer)
    }
  }, [load, paused, interval, stopWhen, refresh])

  return { data, error, retry: () => setRefresh((version) => version + 1) }
}

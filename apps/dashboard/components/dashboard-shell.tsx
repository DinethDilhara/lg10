"use client"

import { Button } from "@/components/ui/button"

export function Status({ value }: { value: string }) {
  return (
    <span className="rounded border px-2 py-0.5 text-xs capitalize">
      {value}
    </span>
  )
}

export function DataError({
  error,
  retry,
  stale,
}: {
  error: string
  retry: () => void
  stale?: boolean
}) {
  return (
    <div
      role="alert"
      className="flex flex-wrap items-center gap-3 rounded-xl border border-destructive/30 bg-card p-3 text-sm"
    >
      <span>
        {stale && "Showing last available data. "}
        {error}
      </span>
      <Button size="sm" variant="outline" onClick={retry}>
        Retry
      </Button>
    </div>
  )
}

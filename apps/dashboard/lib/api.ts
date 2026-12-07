export type SourceConfig = {
  source_id: string
  name: string
  endpoint: string
  index_pattern: string
  credentials_env_ref: "SOURCE" | null
}

export type Source = SourceConfig & {
  status: "connected" | "untested" | "error"
  last_error: string | null
}

export type Status =
  "pending" | "running" | "completed" | "inconclusive" | "failed"
export type Page<T> = { items: T[]; next_cursor: string | null }
export type Log = {
  event_id: string
  index: string
  log: {
    event_time: string
    ingested_at: string
    severity: string
    host: string
    service: string
    message: string
    attributes?: Record<string, unknown>
  }
}
export type Metrics = {
  start: string
  end: string
  total: number
  activity: { time: string; count: number }[]
  severity: { name: string; count: number }[]
}
export type Alert = {
  created_at: string
  investigation_id: string | null
  investigation_status: Status | null
  anomaly: {
    anomaly_id: string
    score: number
    model_version: string
    window_start: string
    window_end: string
    log_ids: string[]
    feature_summary: {
      event_count: number
      error_count: number
      unique_message_count: number
    }
  }
}
export type Evidence = {
  evidence_id: string
  source_id: string
  index: string
  event_id: string
  timestamp: string
  excerpt: string
}
export type Investigation = {
  status: Status
  anomaly_id: string
  duration_ms: number | null
  report: {
    hypotheses: {
      hypothesis_id: string
      claim: string
      confidence: number
      uncertainty: string
      evidence_ids: string[]
    }[]
    evidence: Evidence[]
    verification: {
      status: string
      checks: {
        hypothesis_id: string
        citation_valid: boolean
        semantic_support: string
        summary: string
      }[]
    }
  } | null
}
export type Step = {
  execution_event_id: string
  agent: string
  status: "started" | "completed" | "failed"
  occurred_at: string
  summary: string
}

export async function api<T>(
  path: string,
  options: RequestInit = {}
): Promise<T> {
  let response: Response
  try {
    response = await fetch("/api" + path, { ...options, cache: "no-store" })
  } catch (error) {
    if (options.signal?.aborted) throw error
    throw new Error(
      "The API could not be reached. Check that the API and connector are running."
    )
  }
  const body = await response.json().catch(() => null)
  if (!response.ok) {
    const detail = typeof body?.detail === "string" ? body.detail : null
    throw new Error(
      detail ??
        (response.status === 422
          ? "Check the source settings or request parameters."
          : `API request failed (HTTP ${response.status}).`)
    )
  }
  if (!body || typeof body !== "object")
    throw new Error("The API returned an invalid response.")
  return body as T
}

export const post = (body: unknown, signal?: AbortSignal): RequestInit => ({
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify(body),
  signal,
})
export const stamp = (value: string) => new Date(value).toLocaleString()
export const shortTime = (value: string) =>
  new Date(value).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })
export const message = (error: unknown) =>
  error instanceof Error ? error.message : "Request failed."

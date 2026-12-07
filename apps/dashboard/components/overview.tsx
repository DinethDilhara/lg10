"use client"

import { useCallback, useRef, useState } from "react"
import { EvilAreaChart } from "@/components/evilcharts/charts/recharts-area-chart"
import { InvestigationDetail } from "@/components/investigation-detail"
import { DataError } from "@/components/dashboard-shell"
import { Button } from "@/components/ui/button"
import { useLive } from "@/hooks/use-live"
import {
  api,
  message,
  post,
  shortTime,
  stamp,
  type Alert,
  type Log,
  type Metrics,
  type Page,
  type Source,
} from "@/lib/api"

const sources = (signal: AbortSignal) =>
  api<{ items: Source[] }>("/sources", { signal })
const logs = (signal: AbortSignal) =>
  api<Page<Log>>("/logs?limit=30", { signal })
const metrics = (signal: AbortSignal) =>
  api<Metrics>("/logs/metrics?minutes=15", { signal })

export function Overview({
  sourceId,
  provider,
}: {
  sourceId: string
  provider: "gpt" | "gemini"
}) {
  const sourceState = useLive(sources)
  const source = sourceState.data?.items.find(
    (item) => item.source_id === sourceId
  )
  const loadAlerts = useCallback(
    (signal: AbortSignal) =>
      api<Page<Alert>>(
        `/anomalies?limit=200&source_id=${encodeURIComponent(sourceId)}`,
        { signal }
      ),
    [sourceId]
  )
  const options = { paused: !source }
  const logState = useLive(logs, options)
  const chart = useLive(metrics, options)
  const alerts = useLive(loadAlerts, options)
  const rows = alerts.data?.items ?? []
  const latestLog = logState.data?.items[0]?.log.ingested_at
  const quiet =
    latestLog &&
    chart.data &&
    Date.parse(chart.data.end) - Date.parse(latestLog) > 30_000
  const [selected, setSelected] = useState("")
  const [investigation, setInvestigation] = useState("")
  const [error, setError] = useState("")
  const [busy, setBusy] = useState(false)
  const submitting = useRef(false)
  const selectedAlert = rows.find((row) => row.anomaly.anomaly_id === selected)
  const counts = new Map<number, number>()
  for (const row of rows) {
    const minute = Math.floor(Date.parse(row.created_at) / 60_000)
    counts.set(minute, (counts.get(minute) ?? 0) + 1)
  }
  const series = chart.data?.activity.map((bucket) => ({
    ...bucket,
    anomalies: alerts.data
      ? (counts.get(Math.floor(Date.parse(bucket.time) / 60_000)) ?? 0)
      : null,
  }))

  function selectAnomaly(id: string) {
    if (submitting.current) return
    setSelected(id)
    setInvestigation("")
    setError("")
  }

  async function investigate() {
    if (!selectedAlert || submitting.current) return
    submitting.current = true
    setBusy(true)
    setError("")
    try {
      const id =
        selectedAlert.investigation_id ??
        (
          await api<{ investigation_id: string }>(
            `/anomalies/${encodeURIComponent(selected)}/investigation`,
            post({ provider })
          )
        ).investigation_id
      setInvestigation(id)
    } catch (error) {
      setError(message(error))
    } finally {
      setBusy(false)
      submitting.current = false
    }
  }

  if (!source) {
    if (sourceState.error)
      return <DataError error={sourceState.error} retry={sourceState.retry} />
    return (
      <p role="status">
        {sourceState.data ? "Source not found." : "Loading source…"}
      </p>
    )
  }

  return (
    <>
      <header className="flex flex-wrap items-baseline justify-between gap-2">
        <h1 className="text-2xl font-semibold">LG1(0)</h1>
        <p className="text-sm text-muted-foreground">
          {source.name} · {source.status}
        </p>
      </header>
      <section className="space-y-2 border p-4">
        <h2 className="font-medium">Live log activity</h2>
        <p className="text-xs text-muted-foreground">
          Last 15 minutes · logs by ingestion time · anomaly spikes by detection
          time
        </p>
        {chart.error && (
          <DataError
            error={chart.error}
            retry={chart.retry}
            stale={Boolean(chart.data)}
          />
        )}
        {alerts.error && (
          <DataError
            error={alerts.error}
            retry={alerts.retry}
            stale={Boolean(alerts.data)}
          />
        )}
        {series ? (
          <EvilAreaChart
            className="aspect-auto h-56 w-full"
            data={series}
            chartProps={{
              onClick: ({ activeLabel }) => {
                if (typeof activeLabel !== "string") return
                const minute = Math.floor(Date.parse(activeLabel) / 60_000)
                const alert = rows.find(
                  (row) =>
                    Math.floor(Date.parse(row.created_at) / 60_000) === minute
                )
                if (alert) selectAnomaly(alert.anomaly.anomaly_id)
              },
            }}
            config={{
              count: {
                label: "Logs",
                colors: { light: ["#171717"], dark: ["#fafafa"] },
              },
              anomalies: {
                label: "Detected anomalies",
                colors: { light: ["#737373"], dark: ["#a3a3a3"] },
              },
            }}
            curveType="linear"
            animationType="none"
          >
            <EvilAreaChart.Grid vertical={false} />
            <EvilAreaChart.XAxis
              dataKey="time"
              tickFormatter={shortTime}
              minTickGap={35}
            />
            <EvilAreaChart.YAxis yAxisId="logs" allowDecimals={false} />
            <EvilAreaChart.YAxis
              yAxisId="alerts"
              orientation="right"
              allowDecimals={false}
              domain={[0, "auto"]}
            />
            <EvilAreaChart.Tooltip />
            <EvilAreaChart.Area
              dataKey="count"
              strokeVariant="solid"
              areaProps={{ yAxisId: "logs", isAnimationActive: false }}
            />
            <EvilAreaChart.Area
              dataKey="anomalies"
              strokeVariant="dashed"
              areaProps={{ yAxisId: "alerts", isAnimationActive: false }}
            />
          </EvilAreaChart>
        ) : (
          <p role="status">
            {chart.error ? "Chart unavailable." : "Loading chart…"}
          </p>
        )}
        <p className="text-xs text-muted-foreground">
          {chart.data ? `${chart.data.total} indexed logs` : ""} · Left axis:
          logs · Right axis: detected anomalies (latest 200 alerts)
        </p>
        <div className="flex flex-wrap items-end gap-2">
          <label className="min-w-0 text-sm">
            Select anomaly
            <select
              className="block max-w-full rounded border bg-background p-2"
              value={selected}
              disabled={busy || !rows.length}
              onChange={(event) => selectAnomaly(event.target.value)}
            >
              <option value="">
                {rows.length
                  ? "Choose an anomaly"
                  : alerts.data
                    ? "No anomalies detected"
                    : "Loading anomalies…"}
              </option>
              {rows.map((row) => (
                <option
                  key={row.anomaly.anomaly_id}
                  value={row.anomaly.anomaly_id}
                >
                  {stamp(row.created_at)} · score {row.anomaly.score.toFixed(4)}{" "}
                  · {row.anomaly.anomaly_id.slice(0, 8)}
                </option>
              ))}
            </select>
          </label>
          <Button disabled={!selectedAlert || busy} onClick={investigate}>
            {busy
              ? "Opening…"
              : selectedAlert?.investigation_id
                ? "Open investigation"
                : `Investigate with Agent`
                }
          </Button>
        </div>
        {error && (
          <p role="alert" className="text-sm">
            {error}
          </p>
        )}
      </section>
      <section className="space-y-2 border p-4">
        <h2 className="font-medium">Live logs</h2>
        {latestLog && (
          <p className="text-xs text-muted-foreground">
            Last indexed {stamp(latestLog)}.
          </p>
        )}
        {quiet && (
          <p className="text-xs text-muted-foreground">
            No new logs in the last 30 seconds. For the local demo, run{" "}
            <code>pnpm replay:live</code>.
          </p>
        )}
        {logState.error && (
          <DataError
            error={logState.error}
            retry={logState.retry}
            stale={Boolean(logState.data)}
          />
        )}
        {logState.data?.items.length ? (
          <div className="max-h-72 overflow-auto">
            <ul className="divide-y font-mono text-xs">
              {logState.data.items.map(({ event_id, index, log }) => (
                <li
                  className="py-2 [overflow-wrap:anywhere]"
                  key={`${index}:${event_id}`}
                >
                  <span className="text-muted-foreground">
                    {stamp(log.ingested_at)} · {log.severity} · {log.service}
                    {typeof log.attributes?.original_timestamp === "string" &&
                      " · BGL"}
                  </span>
                  <p className="whitespace-pre-wrap">{log.message}</p>
                </li>
              ))}
            </ul>
          </div>
        ) : (
          <p className="text-sm text-muted-foreground">
            {logState.data
              ? "Waiting for logs."
              : logState.error
                ? "Logs unavailable."
                : "Loading logs…"}
          </p>
        )}
      </section>
      <section className="space-y-3 border p-4">
        <h2 className="font-medium">Agent investigation</h2>
        {investigation ? (
          <InvestigationDetail
            key={investigation}
            sourceId={sourceId}
            id={investigation}
            inline
          />
        ) : (
          <p className="text-sm text-muted-foreground">
            Select an anomaly and choose Investigate to see live agent progress.
          </p>
        )}
      </section>
    </>
  )
}

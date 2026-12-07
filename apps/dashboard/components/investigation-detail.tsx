"use client"

import { useCallback } from "react"
import Link from "next/link"
import AILoadingState, {
  type AgentStep,
} from "@/components/kokonutui/ai-loading"
import { DataError } from "@/components/dashboard-shell"
import { Status } from "@/components/dashboard-shell"
import { useLive } from "@/hooks/use-live"
import { api, stamp, type Investigation, type Step } from "@/lib/api"

const terminal = ({ report }: { report: Investigation }) =>
  ["completed", "failed", "inconclusive"].includes(report.status)
const labels: Record<string, string> = {
  supervisor: "Supervisor",
  retrieval: "Evidence retrieval",
  analysis: "Root cause analysis",
  verification: "Evidence verification",
}

export function InvestigationDetail({
  sourceId,
  id,
  inline = false,
}: {
  sourceId: string
  id: string
  inline?: boolean
}) {
  const load = useCallback(
    async (signal: AbortSignal) => {
      const path = `/investigations/${encodeURIComponent(id)}`
      const report = await api<Investigation>(path, { signal })
      const { items: steps } = await api<{ items: Step[] }>(
        path + "/steps?limit=200",
        { signal }
      )
      return { report, steps }
    },
    [id]
  )
  const state = useLive(load, { interval: 1500, stopWhen: terminal })
  const data = state.data
  const root = `/sources/${encodeURIComponent(sourceId)}`
  if (!data)
    return state.error ? (
      <DataError error={state.error} retry={state.retry} />
    ) : (
      <p role="status">Loading investigation…</p>
    )

  const { report: detail, steps } = data
  const report = detail.report
  const laneSteps: AgentStep[] = Object.entries(labels).flatMap(
    ([agent, label]) => {
      const step = steps.findLast((item) => item.agent === agent)
      if (!step) return []
      const status =
        step.status === "completed"
          ? "done"
          : step.status === "failed" ||
              (step.status === "started" && terminal({ report: detail }))
            ? "error"
            : "running"
      return [{ id: agent, label, status, detail: [step.summary] }]
    }
  )
  const evidence = new Map(
    report?.evidence.map((item) => [item.evidence_id, item])
  )
  return (
    <>
      {state.error && (
        <DataError error={state.error} retry={state.retry} stale />
      )}
      {!inline && (
        <Link
          className="lg-link text-sm"
          href={`${root}/anomalies/${encodeURIComponent(detail.anomaly_id)}`}
        >
          Back to anomaly
        </Link>
      )}
      <div>
        <div className="flex flex-wrap items-center gap-3">
          {!inline && <h1 className="text-3xl font-semibold">Investigation</h1>}
          <Status value={detail.status} />
        </div>
        <p className="mt-2 font-mono text-xs break-all text-muted-foreground">
          {id}
        </p>
        <p className="mt-1 text-sm text-muted-foreground">
          {report?.evidence.length ?? 0} evidence records
          {detail.duration_ms !== null
            ? ` · ${(detail.duration_ms / 1000).toFixed(1)} seconds`
            : ""}
        </p>
      </div>
      <section className="lg-panel">
        <h2 className="mb-3 font-semibold">Agent progress</h2>
        {laneSteps.length ? (
          <AILoadingState
            steps={laneSteps}
            collapseWhenDone={false}
            showLocalTiming={false}
          />
        ) : (
          <p className="text-sm text-muted-foreground">
            {detail.status === "pending"
              ? "Queued. Waiting for the investigation worker…"
              : "Waiting for agent events…"}
          </p>
        )}
        {steps.length > 0 && (
          <details className="mt-4 text-sm" open={inline || undefined}>
            <summary className="cursor-pointer">
              Execution history ({steps.length})
            </summary>
            <ol className="mt-2 space-y-2">
              {steps.map((step) => (
                <li className="border-b py-2" key={step.execution_event_id}>
                  <span className="font-medium">
                    {labels[step.agent] ?? step.agent} · {step.status}
                  </span>{" "}
                  <span className="text-xs text-muted-foreground">
                    {stamp(step.occurred_at)}
                  </span>
                  <p>{step.summary}</p>
                </li>
              ))}
            </ol>
          </details>
        )}
      </section>
      <div className="grid items-start gap-4 lg:grid-cols-[1.1fr_1fr]">
        <section className="lg-panel space-y-4">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <h2 className="font-semibold">Root cause hypotheses</h2>
            {report && <Status value={report.verification.status} />}
          </div>
          {!report?.hypotheses.length && (
            <p className="text-sm text-muted-foreground">
              {detail.status === "failed"
                ? "Investigation failed. See the agent history for recorded details."
                : report
                  ? "The investigation returned no supported hypothesis."
                  : "The report will appear here when the investigation finishes."}
            </p>
          )}
          {report?.hypotheses.map((hypothesis) => (
            <article
              className="space-y-2 rounded-lg border p-3 text-sm"
              key={hypothesis.hypothesis_id}
            >
              <p className="font-medium">{hypothesis.claim}</p>
              <p className="text-muted-foreground">{hypothesis.uncertainty}</p>
              <p>
                Model confidence {(hypothesis.confidence * 100).toFixed(0)}%
              </p>
              <ul className="flex flex-wrap gap-3">
                {hypothesis.evidence_ids.map((eid, index) => (
                  <li key={eid}>
                    {evidence.has(eid) ? (
                      <a
                        className="lg-link"
                        href={`#evidence-${encodeURIComponent(eid)}`}
                      >
                        Citation {index + 1}
                      </a>
                    ) : (
                      <span>Evidence unavailable</span>
                    )}
                  </li>
                ))}
              </ul>
            </article>
          ))}
          {report && (
            <>
              <h3 className="font-medium">Verification checks</h3>
              <ul className="space-y-3 text-sm">
                {report.verification.checks.map((check) => (
                  <li key={check.hypothesis_id}>
                    <Status value={check.semantic_support} />{" "}
                    <span>
                      {check.citation_valid
                        ? "Citation matched"
                        : "Citation did not match"}
                    </span>
                    <p className="mt-1">{check.summary}</p>
                  </li>
                ))}
              </ul>
              <p className="text-xs text-muted-foreground">
                Verification assesses support in the retrieved evidence.
                Causality remains uncertain.
              </p>
            </>
          )}
        </section>
        <section className="lg-panel space-y-3">
          <h2 className="font-semibold">Retrieved evidence</h2>
          {!evidence.size && (
            <p className="text-sm text-muted-foreground">
              No evidence available.
            </p>
          )}
          {report?.evidence.map((item) => (
            <article
              className="scroll-mt-4 rounded-lg border p-3 target:border-foreground target:bg-muted"
              id={`evidence-${encodeURIComponent(item.evidence_id)}`}
              key={item.evidence_id}
            >
              <p className="text-xs break-all text-muted-foreground">
                {stamp(item.timestamp)} · {item.source_id} / {item.index}
              </p>
              <blockquote className="my-2 text-sm [overflow-wrap:anywhere] whitespace-pre-wrap">
                {item.excerpt}
              </blockquote>
              <p className="font-mono text-xs break-all text-muted-foreground">
                {item.event_id}
              </p>
            </article>
          ))}
        </section>
      </div>
    </>
  )
}

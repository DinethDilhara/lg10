# LG1(0)

```bash
pnpm simulation:up
pnpm framework:up
pnpm dashboard:dev
```

Open [localhost:3000](http://localhost:3000), paste the OpenSearch origin and
select **GPT** or **Gemini** in the prompt. The Compose demo origin is
`http://localhost:9200`. The connection uses the saved source ID, index pattern
and connector credential reference. Configure those through the existing source
API when changing the connector setup.

The dashboard shows one chart, the latest logs, and inline agent results.
The chart refreshes every three seconds while visible. The left scale counts
indexed logs by ingestion time and the right scale counts detected anomalies
by detection time. Select an anomaly and click **Investigate** to queue a report
or reopen an existing one.

GPT uses `OPENAI_API_KEY`. Gemini uses `GEMINI_API_KEY` and optionally
`GEMINI_MODEL` in the root `.env`. Keys belong to the worker. Each anomaly has
one durable investigation and its original provider remains attached to the run.
By default the worker processes jobs submitted by the dashboard.
`INVESTIGATION_AUTO_QUEUE=true` enables the previous automatic GPT dispatch.

The browser uses the same-origin `/api` proxy. Set `API_BASE_URL` for the Next.js
process if FastAPI uses a different address from `http://127.0.0.1:8000`.

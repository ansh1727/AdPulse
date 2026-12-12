import React, { useEffect, useRef, useState } from "react";
import {
  Activity,
  AlertTriangle,
  Cpu,
  Database,
  Flame,
  Globe2,
  Layers,
  Play,
  RefreshCw,
  ShieldAlert,
  Skull,
  Zap,
} from "lucide-react";
import { H3HexMap } from "./components/H3HexMap";
import { SparkChart } from "./components/SparkChart";
import { LivePayload } from "./types";

const WS_URL =
  window.location.protocol === "https:"
    ? `wss://${window.location.host}/ws/live`
    : `ws://${window.location.hostname}:8000/ws/live`;

const API_BASE = `http://${window.location.hostname}:8000`;

export default function App() {
  const [data, setData] = useState<LivePayload | null>(null);
  const [connected, setConnected] = useState(false);
  const [batchResult, setBatchResult] = useState<any>(null);
  const [batchLoading, setBatchLoading] = useState(false);
  const [chaosMsg, setChaosMsg] = useState<string | null>(null);
  const wsRef = useRef<WebSocket | null>(null);

  useEffect(() => {
    let cancelled = false;
    let retryTimer: number | undefined;

    const connect = () => {
      if (cancelled) return;
      const ws = new WebSocket(WS_URL);
      wsRef.current = ws;

      ws.onopen = () => setConnected(true);
      ws.onmessage = (ev) => {
        try {
          const parsed = JSON.parse(ev.data) as LivePayload;
          setData(parsed);
        } catch {
          // ignore malformed frames
        }
      };
      ws.onclose = () => {
        setConnected(false);
        if (!cancelled) {
          retryTimer = window.setTimeout(connect, 1200);
        }
      };
      ws.onerror = () => ws.close();
    };

    connect();
    return () => {
      cancelled = true;
      if (retryTimer) clearTimeout(retryTimer);
      wsRef.current?.close();
    };
  }, []);

  const postControl = async (path: string, body?: object) => {
    const res = await fetch(`${API_BASE}${path}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: body ? JSON.stringify(body) : undefined,
    });
    return res.json();
  };

  const handleSetRate = async (rate: number) => {
    await postControl("/api/control/rate", { rate });
  };

  const handleKillWorker = async () => {
    const res = await postControl("/api/control/chaos/kill-worker", {});
    setChaosMsg(
      res.ok
        ? `Killed ${res.killed} → Rebalanced partitions (rebalance #${res.rebalance_count}, 0 data lost)`
        : res.reason
    );
  };

  const handleRestoreWorkers = async () => {
    const res = await postControl("/api/control/chaos/restore-workers");
    setChaosMsg(`Restored workers (${res.restored?.join(", ") || "all active"}) → Rebalance #${res.rebalance_count}`);
  };

  const handleToggleFraud = async () => {
    const next = !(data?.simulator.fraud_mode ?? false);
    await postControl("/api/control/chaos/fraud", { enabled: next });
  };

  const handleRunBatch = async () => {
    setBatchLoading(true);
    try {
      const res = await postControl("/api/batch/run");
      setBatchResult(res);
    } finally {
      setBatchLoading(false);
    }
  };

  const ts = data?.timeseries ?? [];
  const epsSeries = ts.map((p) => p.eps);
  const lagSeries = ts.map((p) => p.lag);
  const e2eSeries = ts.map((p) => p.e2e_p95_ms);
  const aiSeries = ts.map((p) => p.ai_p95_ms);
  const actualCtrSeries = ts.map((p) => p.actual_ctr);
  const predCtrSeries = ts.map((p) => p.pred_ctr);

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      {/* Top Command Header */}
      <header className="sticky top-0 z-20 border-b border-slate-800/80 bg-slate-950/90 backdrop-blur-md">
        <div className="mx-auto flex max-w-[1440px] flex-wrap items-center justify-between gap-4 px-5 py-3.5">
          <div className="flex items-center gap-3">
            <div className="flex h-10 w-10 items-center justify-center rounded-xl bg-gradient-to-br from-sky-500 to-indigo-600 shadow-lg shadow-sky-500/20">
              <Zap className="h-5 w-5 text-white" />
            </div>
            <div>
              <div className="flex items-center gap-2.5">
                <h1 className="text-lg font-bold tracking-tight text-white">AdPulse</h1>
                <span className="rounded-full border border-sky-500/30 bg-sky-500/10 px-2 py-0.5 text-[11px] font-medium text-sky-300">
                  Avazu · Criteo · Faker · H3
                </span>
                <span
                  className={`inline-flex items-center gap-1.5 rounded-full px-2 py-0.5 text-[11px] font-medium ${
                    connected
                      ? "bg-emerald-500/15 text-emerald-300 border border-emerald-500/30"
                      : "bg-rose-500/15 text-rose-300 border border-rose-500/30"
                  }`}
                >
                  <span className={`h-1.5 w-1.5 rounded-full ${connected ? "bg-emerald-400 animate-pulse" : "bg-rose-400"}`} />
                  {connected ? "WS PUSH LIVE" : "RECONNECTING"}
                </span>
              </div>
              <p className="text-xs text-slate-400">
                Real-Time Big Data AdTech &amp; CTR Intelligence Command Center
              </p>
            </div>
          </div>

          {/* Control Bar */}
          <div className="flex flex-wrap items-center gap-2">
            <div className="flex items-center gap-1 rounded-lg border border-slate-800 bg-slate-900 p-1 text-xs">
              <span className="px-2 text-slate-400">Rate:</span>
              {[1500, 3000, 5500].map((r) => (
                <button
                  key={r}
                  onClick={() => handleSetRate(r)}
                  className={`rounded-md px-2.5 py-1 font-medium transition ${
                    data?.simulator.target_rate === r
                      ? "bg-sky-500 text-slate-950"
                      : "text-slate-300 hover:bg-slate-800"
                  }`}
                >
                  {r.toLocaleString()}/s
                </button>
              ))}
            </div>

            <button
              onClick={handleKillWorker}
              className="inline-flex items-center gap-1.5 rounded-lg border border-rose-500/40 bg-rose-500/10 px-3 py-1.5 text-xs font-medium text-rose-300 hover:bg-rose-500/20 transition"
            >
              <Skull className="h-3.5 w-3.5" />
              Kill Worker
            </button>

            <button
              onClick={handleRestoreWorkers}
              className="inline-flex items-center gap-1.5 rounded-lg border border-emerald-500/40 bg-emerald-500/10 px-3 py-1.5 text-xs font-medium text-emerald-300 hover:bg-emerald-500/20 transition"
            >
              <RefreshCw className="h-3.5 w-3.5" />
              Restore
            </button>

            <button
              onClick={handleToggleFraud}
              className={`inline-flex items-center gap-1.5 rounded-lg border px-3 py-1.5 text-xs font-medium transition ${
                data?.simulator.fraud_mode
                  ? "border-amber-400 bg-amber-500/20 text-amber-200"
                  : "border-slate-700 bg-slate-900 text-slate-300 hover:bg-slate-800"
              }`}
            >
              <Flame className="h-3.5 w-3.5" />
              {data?.simulator.fraud_mode ? "Fraud Spike ON" : "Fraud Spike"}
            </button>

            <button
              onClick={handleRunBatch}
              disabled={batchLoading}
              className="inline-flex items-center gap-1.5 rounded-lg bg-indigo-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-indigo-500 disabled:opacity-50 transition"
            >
              <Play className="h-3.5 w-3.5" />
              {batchLoading ? "Running ETL..." : "Run Batch ETL"}
            </button>
          </div>
        </div>
      </header>

      <main className="mx-auto max-w-[1440px] space-y-5 px-5 py-5">
        {chaosMsg && (
          <div className="flex items-center justify-between rounded-xl border border-amber-500/40 bg-amber-500/10 px-4 py-2.5 text-xs text-amber-200">
            <span className="flex items-center gap-2">
              <AlertTriangle className="h-4 w-4 text-amber-400" />
              {chaosMsg}
            </span>
            <button onClick={() => setChaosMsg(null)} className="text-amber-300 hover:underline">
              Dismiss
            </button>
          </div>
        )}

        {/* SLA Targets & KPI Strip */}
        <section className="grid grid-cols-2 gap-3.5 md:grid-cols-3 lg:grid-cols-6">
          <KpiCard
            title="Live Throughput"
            value={`${(data?.kpis.current_eps ?? 0).toLocaleString()} /s`}
            sub={`Target: ${data?.simulator.target_rate.toLocaleString() ?? 0}/s (5k SLA)`}
            accent="sky"
          />
          <KpiCard
            title="E2E Latency (p95)"
            value={`${data?.latency.e2e_p95_ms.toFixed(1) ?? "0.0"} ms`}
            sub={`SLA < 3,000 ms · p99: ${data?.latency.e2e_p99_ms.toFixed(1) ?? 0}ms`}
            accent={data?.sla.e2e_ok ? "emerald" : "rose"}
          />
          <KpiCard
            title="AI Scoring (p95)"
            value={`${data?.latency.ai_p95_ms.toFixed(2) ?? "0.00"} ms`}
            sub={`SLA < 500 ms · AUC: ${data?.model_meta.val_roc_auc ?? "—"}`}
            accent={data?.sla.ai_ok ? "emerald" : "rose"}
          />
          <KpiCard
            title="Consumer Lag"
            value={(data?.broker.total_lag ?? 0).toLocaleString()}
            sub={`${data?.broker.num_partitions ?? 6} partitions · 0 loss`}
            accent="indigo"
          />
          <KpiCard
            title="Actual vs AI CTR"
            value={`${data?.kpis.overall_actual_ctr ?? 0}%`}
            sub={`AI Predicted: ${data?.kpis.overall_pred_ctr ?? 0}%`}
            accent="purple"
          />
          <KpiCard
            title="Total Processed"
            value={(data?.kpis.total_events ?? 0).toLocaleString()}
            sub={`Spend: $${(data?.kpis.total_spend_usd ?? 0).toLocaleString()}`}
            accent="amber"
          />
        </section>

        {/* Real-Time Metrics Panel (EPS, Lag, Latency, CTR) */}
        <section className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-4">
          <Panel title="Events / Sec (Throughput)" icon={<Activity className="h-4 w-4 text-sky-400" />}>
            <SparkChart data={epsSeries} color="#38bdf8" unit=" /s" />
          </Panel>
          <Panel title="Consumer Lag (Messages)" icon={<Layers className="h-4 w-4 text-indigo-400" />}>
            <SparkChart data={lagSeries} color="#818cf8" unit="" />
          </Panel>
          <Panel title="Latency p95 (E2E vs AI ms)" icon={<Cpu className="h-4 w-4 text-emerald-400" />}>
            <SparkChart data={e2eSeries} secondaryData={aiSeries} color="#34d399" secondaryColor="#f472b6" unit=" ms" />
          </Panel>
          <Panel title="Actual CTR vs AI Pred CTR (%)" icon={<Zap className="h-4 w-4 text-purple-400" />}>
            <SparkChart data={actualCtrSeries} secondaryData={predCtrSeries} color="#a855f7" secondaryColor="#38bdf8" unit="%" />
          </Panel>
        </section>

        {/* Middle Row: H3 Spatial Geo Map + Stream Workers / Partitions */}
        <section className="grid grid-cols-1 gap-4 lg:grid-cols-12">
          <div className="lg:col-span-7">
            <Panel title="Uber H3 Spatial Ad Heatmap (Resolution 7)" icon={<Globe2 className="h-4 w-4 text-sky-400" />}>
              <H3HexMap cells={data?.h3_cells ?? []} />
            </Panel>
          </div>

          <div className="lg:col-span-5">
            <Panel
              title={`Stream Workers & Partitions (Rebalances: ${data?.workers.rebalance_count ?? 0})`}
              icon={<Database className="h-4 w-4 text-emerald-400" />}
            >
              <div className="space-y-2.5">
                {data?.workers.workers.map((w) => (
                  <div
                    key={w.worker_id}
                    className={`flex items-center justify-between rounded-lg border px-3 py-2 text-xs ${
                      w.alive
                        ? "border-emerald-500/30 bg-emerald-500/5"
                        : "border-rose-500/30 bg-rose-500/10 opacity-75"
                    }`}
                  >
                    <div className="flex items-center gap-2.5">
                      <span
                        className={`h-2 w-2 rounded-full ${w.alive ? "bg-emerald-400" : "bg-rose-500"}`}
                      />
                      <span className="font-mono font-semibold text-white">{w.worker_id}</span>
                      <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] text-slate-300">
                        {w.alive ? "ALIVE" : "KILLED"}
                      </span>
                    </div>
                    <div className="text-right">
                      <div className="font-mono text-slate-300">
                        Partitions: [{w.partitions.join(", ")}]
                      </div>
                      <div className="text-[11px] text-slate-400">
                        Processed: {w.processed_count.toLocaleString()}
                      </div>
                    </div>
                  </div>
                ))}

                <div className="grid grid-cols-6 gap-1.5 pt-1">
                  {data?.broker.partitions.map((p) => (
                    <div key={p.partition} className="rounded border border-slate-800 bg-slate-900/70 p-1.5 text-center text-[10px]">
                      <div className="font-mono text-slate-400">P{p.partition}</div>
                      <div className="font-semibold text-sky-300">lag {p.lag}</div>
                    </div>
                  ))}
                </div>
              </div>
            </Panel>
          </div>
        </section>

        {/* Bottom Row: Campaign Leaderboard + Live Scored Events + Batch ETL */}
        <section className="grid grid-cols-1 gap-4 lg:grid-cols-12">
          <div className="lg:col-span-6">
            <Panel title="Live Campaign Performance & AI CTR" icon={<Activity className="h-4 w-4 text-purple-400" />}>
              <div className="overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead className="border-b border-slate-800 text-slate-400">
                    <tr>
                      <th className="py-2">Campaign</th>
                      <th className="py-2 text-right">Impr</th>
                      <th className="py-2 text-right">Clicks</th>
                      <th className="py-2 text-right">Actual CTR</th>
                      <th className="py-2 text-right">AI Pred</th>
                      <th className="py-2 text-right">Spend</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/60">
                    {(data?.campaigns ?? []).slice(0, 7).map((c) => (
                      <tr key={c.campaign_id} className="hover:bg-slate-900/60">
                        <td className="py-2">
                          <div className="font-medium text-slate-100">{c.campaign_name}</div>
                          <div className="text-[10px] text-slate-400">{c.advertiser}</div>
                        </td>
                        <td className="py-2 text-right font-mono">{c.impressions.toLocaleString()}</td>
                        <td className="py-2 text-right font-mono">{c.clicks.toLocaleString()}</td>
                        <td className="py-2 text-right font-mono text-emerald-400">{c.actual_ctr}%</td>
                        <td className="py-2 text-right font-mono text-purple-400">{c.pred_ctr}%</td>
                        <td className="py-2 text-right font-mono text-slate-200">${c.spend_usd.toFixed(2)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </Panel>
          </div>

          <div className="lg:col-span-6 space-y-4">
            <Panel title="Live Scored Stream (Avazu + Criteo + H3)" icon={<Zap className="h-4 w-4 text-amber-400" />}>
              <div className="max-h-52 overflow-y-auto space-y-1.5 pr-1">
                {(data?.recent_events ?? []).slice(0, 8).map((ev) => (
                  <div
                    key={ev.event_id}
                    className="flex items-center justify-between rounded-lg border border-slate-800/80 bg-slate-900/60 px-2.5 py-1.5 text-[11px]"
                  >
                    <div className="flex items-center gap-2">
                      <span
                        className={`rounded px-1.5 py-0.5 font-mono text-[10px] uppercase ${
                          ev.fraud_flag
                            ? "bg-rose-500/20 text-rose-300"
                            : ev.is_click
                            ? "bg-emerald-500/20 text-emerald-300"
                            : "bg-slate-800 text-slate-300"
                        }`}
                      >
                        {ev.fraud_flag ? "FRAUD" : ev.event_type}
                      </span>
                      <span className="font-medium text-slate-200">{ev.campaign_name}</span>
                      <span className="text-slate-400">{ev.city}</span>
                    </div>
                    <div className="flex items-center gap-3 font-mono">
                      <span className="text-slate-400">{ev.h3_index.slice(0, 9)}…</span>
                      <span className="text-purple-300">pCTR {(ev.pred_ctr * 100).toFixed(1)}%</span>
                    </div>
                  </div>
                ))}
              </div>
            </Panel>

            <Panel title="Batch Lakehouse (Bronze → Silver → Gold)" icon={<ShieldAlert className="h-4 w-4 text-indigo-400" />}>
              {batchResult ? (
                <div className="grid grid-cols-2 gap-2 text-xs sm:grid-cols-4">
                  <div className="rounded-lg border border-slate-800 bg-slate-900/70 p-2.5">
                    <div className="text-slate-400">Raw Bronze</div>
                    <div className="text-base font-bold text-white">{batchResult.silver?.raw_count ?? 0}</div>
                  </div>
                  <div className="rounded-lg border border-slate-800 bg-slate-900/70 p-2.5">
                    <div className="text-slate-400">Valid Silver</div>
                    <div className="text-base font-bold text-emerald-400">{batchResult.silver?.valid_count ?? 0}</div>
                  </div>
                  <div className="rounded-lg border border-slate-800 bg-slate-900/70 p-2.5">
                    <div className="text-slate-400">Quality Pass</div>
                    <div className="text-base font-bold text-sky-400">{batchResult.silver?.quality_pass_rate ?? 100}%</div>
                  </div>
                  <div className="rounded-lg border border-slate-800 bg-slate-900/70 p-2.5">
                    <div className="text-slate-400">Duration</div>
                    <div className="text-base font-bold text-purple-400">{batchResult.duration_ms ?? 0} ms</div>
                  </div>
                </div>
              ) : (
                <p className="text-xs text-slate-400">
                  Click <strong className="text-slate-200">Run Batch ETL</strong> in the top bar to validate Bronze Parquet,
                  deduplicate into Silver, and materialize Gold campaign/H3 marts.
                </p>
              )}
            </Panel>
          </div>
        </section>
      </main>
    </div>
  );
}

function KpiCard({
  title,
  value,
  sub,
  accent,
}: {
  title: string;
  value: string;
  sub: string;
  accent: "sky" | "emerald" | "rose" | "indigo" | "purple" | "amber";
}) {
  const colors = {
    sky: "border-sky-500/30 text-sky-300",
    emerald: "border-emerald-500/30 text-emerald-300",
    rose: "border-rose-500/30 text-rose-300",
    indigo: "border-indigo-500/30 text-indigo-300",
    purple: "border-purple-500/30 text-purple-300",
    amber: "border-amber-500/30 text-amber-300",
  };
  return (
    <div className={`rounded-xl border bg-slate-900/60 p-3.5 ${colors[accent].split(" ")[0]}`}>
      <div className="text-[11px] font-medium uppercase tracking-wider text-slate-400">{title}</div>
      <div className={`mt-1 text-xl font-bold tracking-tight ${colors[accent].split(" ")[1]}`}>{value}</div>
      <div className="mt-1 truncate text-[11px] text-slate-400">{sub}</div>
    </div>
  );
}

function Panel({
  title,
  icon,
  children,
}: {
  title: string;
  icon: React.ReactNode;
  children: React.ReactNode;
}) {
  return (
    <div className="rounded-xl border border-slate-800/90 bg-slate-900/50 p-4 shadow-sm">
      <div className="mb-3 flex items-center gap-2 text-xs font-semibold uppercase tracking-wider text-slate-300">
        {icon}
        <span>{title}</span>
      </div>
      {children}
    </div>
  );
}

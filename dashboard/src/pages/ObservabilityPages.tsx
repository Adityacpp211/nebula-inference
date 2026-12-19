import React, { useEffect, useRef, useState } from 'react';
import {
  ApiConfig,
  apiFetch,
  buildHeaders,
  buildUrl,
  DeploymentItem,
  ListResponse,
  LogLine,
  MetricsResponse,
  NodeItem,
  parseSSELine,
} from '../api';
import { Sparkline } from '../components/Sparkline';

export const InferencePage: React.FC<{ cfg: ApiConfig }> = ({ cfg }) => {
  const [model, setModel] = useState('qwen2.5-chat');
  const [prompt, setPrompt] = useState('Explain Kubernetes readiness probes in two sentences.');
  const [output, setOutput] = useState('');
  const [status, setStatus] = useState('');
  const [running, setRunning] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const abortRef = useRef<AbortController | null>(null);

  const send = async () => {
    setOutput('');
    setError(null);
    setRunning(true);
    setStatus('connecting...');
    const ctrl = new AbortController();
    abortRef.current = ctrl;
    const t0 = performance.now();
    let ttft: number | null = null;
    try {
      const res = await fetch(buildUrl(cfg.baseUrl, '/v1/chat/completions'), {
        method: 'POST',
        headers: buildHeaders(cfg.apiKey, true),
        signal: ctrl.signal,
        body: JSON.stringify({
          model,
          stream: true,
          stream_options: { include_usage: true },
          messages: [{ role: 'user', content: prompt }],
        }),
      });
      if (!res.ok || !res.body) {
        const text = await res.text();
        throw new Error(`HTTP ${res.status}: ${text}`);
      }
      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buf = '';
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        buf += decoder.decode(value, { stream: true });
        const lines = buf.split('\n');
        buf = lines.pop() ?? '';
        for (const raw of lines) {
          const payload = parseSSELine(raw.trim());
          if (!payload) continue;
          if (payload === '[DONE]') {
            setStatus(
              `done · ${Math.round(performance.now() - t0)} ms` +
                (ttft !== null ? ` · ttft ${Math.round(ttft)} ms` : ''),
            );
            continue;
          }
          try {
            const chunk = JSON.parse(payload) as {
              choices?: Array<{ delta?: { content?: string } }>;
            };
            const delta = chunk.choices?.[0]?.delta?.content ?? '';
            if (delta) {
              if (ttft === null) ttft = performance.now() - t0;
              setOutput((prev) => prev + delta);
            }
          } catch {
            // ignore non-json comment chunks
          }
        }
      }
    } catch (e) {
      if ((e as Error).name !== 'AbortError') {
        setError(e instanceof Error ? e.message : String(e));
      }
      setStatus('stopped');
    } finally {
      setRunning(false);
    }
  };

  return (
    <div>
      <div className="page-header">
        <h1>Inference Playground</h1>
        <span className="mono" style={{ color: 'var(--muted)', fontSize: 11 }}>
          POST /v1/chat/completions (SSE stream)
        </span>
      </div>
      {error && <div className="error-box">{error}</div>}
      <div className="card" style={{ marginBottom: 12 }}>
        <div className="row" style={{ marginBottom: 8 }}>
          <label className="mono" style={{ fontSize: 11, color: 'var(--muted)' }}>
            Model
          </label>
          <input value={model} onChange={(e) => setModel(e.target.value)} style={{ width: 220 }} />
          <button className="btn primary" disabled={running} onClick={() => void send()}>
            {running ? 'Streaming...' : 'Send'}
          </button>
          {running && (
            <button className="btn danger" onClick={() => abortRef.current?.abort()}>
              Cancel
            </button>
          )}
          <span className="mono" style={{ color: 'var(--muted)', fontSize: 11 }}>
            {status}
          </span>
        </div>
        <textarea
          rows={4}
          style={{ width: '100%' }}
          value={prompt}
          onChange={(e) => setPrompt(e.target.value)}
        />
      </div>
      <div className="card">
        <div className="card-title">Streamed Output</div>
        <div className="log-view" style={{ minHeight: 160 }}>
          {output || <span style={{ color: 'var(--muted)' }}>Send a prompt to stream tokens from the live gateway.</span>}
        </div>
      </div>
    </div>
  );
};

export const NodesPage: React.FC<{ cfg: ApiConfig; gpuOnly?: boolean }> = ({ cfg, gpuOnly = false }) => {
  const [nodes, setNodes] = useState<NodeItem[]>([]);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    apiFetch<ListResponse<NodeItem>>(cfg, 'GET', '/v1/nodes')
      .then((res) => setNodes(res.data ?? []))
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  }, [cfg]);

  const shown = gpuOnly ? nodes.filter((n) => (n.gpu_capacity ?? 0) > 0) : nodes;

  return (
    <div>
      <div className="page-header">
        <h1>{gpuOnly ? 'GPU' : 'Nodes'}</h1>
      </div>
      {error && <div className="error-box">{error}</div>}
      <div className="card">
        {shown.length === 0 ? (
          <div className="empty-box">
            {gpuOnly
              ? 'No GPU nodes reported by /v1/nodes (CPU-only cluster).'
              : 'No node inventory records returned by /v1/nodes.'}
          </div>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Node</th>
                <th>Ready</th>
                <th>CPU (milli)</th>
                <th>Memory (MiB)</th>
                <th>GPU</th>
              </tr>
            </thead>
            <tbody>
              {shown.map((n) => {
                const cpuPct = n.cpu_capacity_milli
                  ? Math.min(100, Math.round(((n.cpu_requested_milli ?? 0) / n.cpu_capacity_milli) * 100))
                  : 0;
                return (
                  <tr key={n.name}>
                    <td className="mono">{n.name}</td>
                    <td>
                      <span className={n.ready ? 'badge ok' : 'badge err'}>{n.ready ? 'ready' : 'not_ready'}</span>
                    </td>
                    <td className="mono">
                      <div>
                        {n.cpu_requested_milli ?? 0} / {n.cpu_capacity_milli}
                      </div>
                      <div className="bar-track">
                        <div className="bar-fill" style={{ width: `${cpuPct}%` }} />
                      </div>
                    </td>
                    <td className="mono">
                      {n.memory_requested_mib ?? 0} / {n.memory_capacity_mib}
                    </td>
                    <td className="mono">
                      {n.gpu_requested ?? 0} / {n.gpu_capacity ?? 0}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
};

export const MetricsPage: React.FC<{ cfg: ApiConfig }> = ({ cfg }) => {
  const [deployments, setDeployments] = useState<DeploymentItem[]>([]);
  const [selected, setSelected] = useState('');
  const [windowVal, setWindowVal] = useState('1h');
  const [metrics, setMetrics] = useState<MetricsResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    apiFetch<ListResponse<DeploymentItem>>(cfg, 'GET', '/v1/deployments')
      .then((res) => {
        const list = res.data ?? [];
        setDeployments(list);
        if (list.length > 0 && !selected) setSelected(list[0].id);
      })
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  }, [cfg]);

  useEffect(() => {
    if (!selected) return;
    setError(null);
    apiFetch<MetricsResponse>(cfg, 'GET', `/v1/deployments/${selected}/metrics`, {
      query: { window: windowVal },
    })
      .then(setMetrics)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  }, [cfg, selected, windowVal]);

  return (
    <div>
      <div className="page-header">
        <h1>Metrics</h1>
        <div className="row">
          <select value={selected} onChange={(e) => setSelected(e.target.value)}>
            {deployments.map((d) => (
              <option key={d.id} value={d.id}>
                {d.name}
              </option>
            ))}
          </select>
          <select value={windowVal} onChange={(e) => setWindowVal(e.target.value)}>
            <option value="15m">15m</option>
            <option value="1h">1h</option>
            <option value="6h">6h</option>
            <option value="24h">24h</option>
          </select>
        </div>
      </div>
      {error && <div className="error-box">{error}</div>}
      {!metrics ? (
        <div className="empty-box">Select a deployment to load Prometheus metrics.</div>
      ) : (
        <div className="grid-2">
          {Object.entries(metrics.series ?? {}).map(([name, s]) => (
            <div className="card" key={name}>
              <div className="card-title">{name}</div>
              <Sparkline points={s.points ?? []} unit={s.unit} />
            </div>
          ))}
        </div>
      )}
    </div>
  );
};

export const LogsPage: React.FC<{ cfg: ApiConfig }> = ({ cfg }) => {
  const [deployments, setDeployments] = useState<DeploymentItem[]>([]);
  const [selected, setSelected] = useState('');
  const [follow, setFollow] = useState(false);
  const [lines, setLines] = useState<LogLine[]>([]);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    apiFetch<ListResponse<DeploymentItem>>(cfg, 'GET', '/v1/deployments')
      .then((res) => {
        const list = res.data ?? [];
        setDeployments(list);
        if (list.length > 0 && !selected) setSelected(list[0].id);
      })
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  }, [cfg]);

  useEffect(() => {
    if (!selected) return;
    setError(null);
    if (!follow) {
      apiFetch<{ data: LogLine[] }>(cfg, 'GET', `/v1/deployments/${selected}/logs`, {
        query: { since: '10m' },
      })
        .then((res) => setLines(res.data ?? []))
        .catch((e) => setError(e instanceof Error ? e.message : String(e)));
      return;
    }

    const ctrl = new AbortController();
    void (async () => {
      try {
        const res = await fetch(buildUrl(cfg.baseUrl, `/v1/deployments/${selected}/logs`, { follow: 'true', since: '10m' }), {
          headers: { ...buildHeaders(cfg.apiKey, false), Accept: 'text/event-stream' },
          signal: ctrl.signal,
        });
        if (!res.ok || !res.body) throw new Error(`HTTP ${res.status}`);
        const reader = res.body.getReader();
        const decoder = new TextDecoder();
        let buf = '';
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += decoder.decode(value, { stream: true });
          const parts = buf.split('\n');
          buf = parts.pop() ?? '';
          for (const raw of parts) {
            const payload = parseSSELine(raw.trim());
            if (!payload || payload === '[DONE]') continue;
            try {
              const l = JSON.parse(payload) as LogLine;
              setLines((prev) => [...prev.slice(-400), l]);
            } catch {
              // skip malformed line
            }
          }
        }
      } catch (e) {
        if ((e as Error).name !== 'AbortError') setError(e instanceof Error ? e.message : String(e));
      }
    })();
    return () => ctrl.abort();
  }, [cfg, selected, follow]);

  return (
    <div>
      <div className="page-header">
        <h1>Logs</h1>
        <div className="row">
          <select value={selected} onChange={(e) => setSelected(e.target.value)}>
            {deployments.map((d) => (
              <option key={d.id} value={d.id}>
                {d.name}
              </option>
            ))}
          </select>
          <button className={follow ? 'btn primary' : 'btn'} onClick={() => setFollow((f) => !f)}>
            {follow ? 'Following (SSE)' : 'Follow (SSE)'}
          </button>
        </div>
      </div>
      {error && <div className="error-box">{error}</div>}
      <div className="log-view">
        {lines.length === 0
          ? 'No log lines returned by Loki.'
          : lines.map((l) => `${l.time}  ${l.line}`).join('\n')}
      </div>
    </div>
  );
};

import React, { useEffect, useState } from 'react';
import {
  ApiConfig,
  apiFetch,
  APIKeyItem,
  AuditLogItem,
  CostsResponse,
  ExperimentItem,
  ListResponse,
  MeResponse,
  RolloutItem,
  saveConfig,
  UsageResponse,
} from '../api';
import {
  IconCheckCircle,
  IconClock,
  IconCube,
  IconLayers,
  IconRocket,
} from '../components/Icons';
import { Sparkline } from '../components/Sparkline';
import { stateBadgeClass } from './CorePages';

export const RequestsPage: React.FC<{ cfg: ApiConfig }> = ({ cfg }) => {
  const [usage, setUsage] = useState<UsageResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    apiFetch<UsageResponse>(cfg, 'GET', '/v1/usage', { query: { group_by: 'deployment' } })
      .then(setUsage)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  }, [cfg]);

  return (
    <div>
      <div className="page-header">
        <h1>Requests & Usage</h1>
      </div>
      {error && <div className="error-box">{error}</div>}
      <div className="card">
        {!usage || (usage.data ?? []).length === 0 ? (
          <div className="empty-box">No usage records returned by /v1/usage.</div>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Group</th>
                <th>Requests</th>
                <th>Prompt Tokens</th>
                <th>Completion Tokens</th>
              </tr>
            </thead>
            <tbody>
              {usage.data.map((row, i) => (
                <tr key={i}>
                  <td className="mono">{String(row.group ?? row.deployment_id ?? '-')}</td>
                  <td className="mono">{String(row.requests ?? 0)}</td>
                  <td className="mono">{String(row.prompt_tokens ?? 0)}</td>
                  <td className="mono">{String(row.completion_tokens ?? 0)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
};

export const CostsPage: React.FC<{ cfg: ApiConfig }> = ({ cfg }) => {
  const [costs, setCosts] = useState<CostsResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    apiFetch<CostsResponse>(cfg, 'GET', '/v1/costs')
      .then(setCosts)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  }, [cfg]);

  return (
    <div>
      <div className="page-header">
        <h1>Costs</h1>
      </div>
      {error && <div className="error-box">{error}</div>}
      {costs ? (
        <>
          <div className="grid-2">
            <div className="card">
              <div className="card-title">Total Estimated Cost</div>
              <div className="stat-value">
                {costs.total?.micros ?? 0} µ {costs.total?.currency ?? 'USD'}
              </div>
              <div className="stat-sub">basis: {costs.basis ?? 'estimate'}</div>
            </div>
            <div className="card">
              <div className="card-title">Pricing Profile</div>
              <div className="mono">
                {costs.pricing_profile?.name ?? '-'} v{costs.pricing_profile?.version ?? '-'}
              </div>
              <div className="stat-sub">{costs.pricing_profile?.effective_from ?? ''}</div>
            </div>
          </div>
          <div className="card">
            <div className="card-title">Assumptions</div>
            {(costs.assumptions ?? []).length === 0 ? (
              <div className="empty-box">No assumptions returned.</div>
            ) : (
              <ul>
                {(costs.assumptions ?? []).map((a, i) => (
                  <li key={i}>{a}</li>
                ))}
              </ul>
            )}
          </div>
        </>
      ) : (
        <div className="empty-box">No cost data returned by /v1/costs.</div>
      )}
    </div>
  );
};

export const RolloutsPage: React.FC<{ cfg: ApiConfig }> = ({ cfg }) => {
  const [items, setItems] = useState<RolloutItem[]>([]);
  const [tab, setTab] = useState<'current' | 'history' | 'strategies'>('current');
  const [showNew, setShowNew] = useState(false);
  const [routeName, setRouteName] = useState('');
  const [canaryName, setCanaryName] = useState('');
  const [stepsInput, setStepsInput] = useState('10,25,50,100');
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    try {
      setError(null);
      const res = await apiFetch<ListResponse<RolloutItem>>(cfg, 'GET', '/v1/rollouts');
      setItems(res.data ?? []);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  useEffect(() => {
    void load();
    const t = window.setInterval(load, 5000);
    return () => window.clearInterval(t);
  }, [cfg]);

  const act = async (id: string, verb: 'pause' | 'resume' | 'promote' | 'abort') => {
    try {
      await apiFetch(cfg, 'POST', `/v1/rollouts/${id}/${verb}`);
      await load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const startRollout = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!routeName.trim() || !canaryName.trim()) return;
    try {
      setError(null);
      const steps = stepsInput
        .split(',')
        .map((s) => Number(s.trim()))
        .filter((n) => Number.isFinite(n) && n > 0 && n <= 100);
      await apiFetch(cfg, 'POST', '/v1/rollouts', {
        body: { route: routeName.trim(), canary: canaryName.trim(), steps },
      });
      setRouteName('');
      setCanaryName('');
      setShowNew(false);
      await load();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  };

  const active = items.filter((r) => r.state === 'running' || r.state === 'paused' || r.state === 'pending');
  const history = items.filter((r) => r.state !== 'running' && r.state !== 'paused' && r.state !== 'pending');
  const succeeded = items.filter((r) => r.state === 'promoted' || r.state === 'completed').length;
  const finished = history.length;
  const successRate = finished > 0 ? `${((succeeded / finished) * 100).toFixed(1)}%` : '—';

  const visible = tab === 'current' ? active : history;

  return (
    <div>
      <div className="page-header">
        <div>
          <h1>Rollouts</h1>
          <p className="page-subtitle">Manage model rollouts, canary releases, and traffic distribution.</p>
        </div>
        <button className="btn primary" onClick={() => setShowNew((v) => !v)}>
          + New Rollout
        </button>
      </div>

      {error && <div className="error-box">{error}</div>}

      <div className="grid-4">
        <div className="stat-card">
          <div className="icon-box">
            <IconRocket size={19} />
          </div>
          <div className="stat-meta">
            <div className="card-title">Active Rollouts</div>
            <div className="stat-value">{active.length}</div>
          </div>
        </div>
        <div className="stat-card">
          <div className="icon-box">
            <IconLayers size={19} />
          </div>
          <div className="stat-meta">
            <div className="card-title">Total Releases</div>
            <div className="stat-value">{items.length}</div>
          </div>
        </div>
        <div className="stat-card">
          <div className="icon-box">
            <IconCheckCircle size={19} />
          </div>
          <div className="stat-meta">
            <div className="card-title">Success Rate</div>
            <div className="stat-value">{successRate}</div>
          </div>
        </div>
        <div className="stat-card">
          <div className="icon-box">
            <IconClock size={19} />
          </div>
          <div className="stat-meta">
            <div className="card-title">Completed</div>
            <div className="stat-value">{succeeded}</div>
          </div>
        </div>
      </div>

      {showNew && (
        <form onSubmit={startRollout} className="card row" style={{ marginBottom: 18 }}>
          <input
            placeholder="Route name or ID"
            value={routeName}
            onChange={(e) => setRouteName(e.target.value)}
            style={{ width: 200 }}
          />
          <input
            placeholder="Canary deployment name or ID"
            value={canaryName}
            onChange={(e) => setCanaryName(e.target.value)}
            style={{ width: 230 }}
          />
          <input
            placeholder="Steps (e.g. 10,25,50,100)"
            value={stepsInput}
            onChange={(e) => setStepsInput(e.target.value)}
            style={{ width: 170 }}
          />
          <button className="btn primary" type="submit">
            Start Canary
          </button>
          <button className="btn" type="button" onClick={() => setShowNew(false)}>
            Cancel
          </button>
        </form>
      )}

      <div className="tabs">
        <button className={`tab-btn ${tab === 'current' ? 'active' : ''}`} onClick={() => setTab('current')}>
          Current
        </button>
        <button className={`tab-btn ${tab === 'history' ? 'active' : ''}`} onClick={() => setTab('history')}>
          History
        </button>
        <button className={`tab-btn ${tab === 'strategies' ? 'active' : ''}`} onClick={() => setTab('strategies')}>
          Strategies
        </button>
      </div>

      {tab === 'strategies' ? (
        <div className="grid-2">
          <div className="card">
            <div className="rollout-name">Canary (automated)</div>
            <p className="page-subtitle" style={{ marginTop: 6 }}>
              Steps traffic 10 → 25 → 50 → 100 using Prometheus error-rate and p95 latency checks per arm. Rolls back
              automatically on breach with the reason recorded.
            </p>
          </div>
          <div className="card">
            <div className="rollout-name">Rolling Update</div>
            <p className="page-subtitle" style={{ marginTop: 6 }}>
              Replaces pods in place with maxUnavailable: 0. Old pods continue serving if the new model fails to load.
            </p>
          </div>
        </div>
      ) : visible.length === 0 ? (
        <div className="card">
          <div className="empty-box">
            {tab === 'current'
              ? 'No active canary rollouts reported by /v1/rollouts. Click "+ New Rollout" to start one.'
              : 'No completed or aborted rollouts in history yet.'}
          </div>
        </div>
      ) : (
        visible.map((r) => {
          const steps = r.steps && r.steps.length > 0 ? r.steps : [10, 25, 50, 100];
          const canaryPct = Math.min(100, Math.max(0, steps[r.current_step] ?? r.current_step ?? 0));
          const stablePct = Math.max(0, 100 - canaryPct);
          return (
            <div className="rollout-card" key={r.id}>
              <div className="rollout-top">
                <div className="rollout-identity">
                  <div className="icon-box" style={{ width: 40, height: 40 }}>
                    <IconCube size={19} />
                  </div>
                  <div>
                    <div className="row">
                      <span className="rollout-name">{r.canary_deployment_id || r.id.slice(0, 8)}</span>
                      <span className="badge">Canary</span>
                    </div>
                    <div className="rollout-sub">
                      route: {r.route_id || '—'} · step {r.current_step + 1}/{steps.length}
                    </div>
                  </div>
                </div>
                <div className="row">
                  <span className="status-dot ok" />
                  <span style={{ fontSize: 12.5, textTransform: 'capitalize', marginRight: 6 }}>{r.state}</span>
                  {(r.state === 'running' || r.state === 'paused') && (
                    <>
                      <button className="btn" onClick={() => void act(r.id, r.state === 'paused' ? 'resume' : 'pause')}>
                        {r.state === 'paused' ? 'Resume' : 'Pause'}
                      </button>
                      <button className="btn primary" onClick={() => void act(r.id, 'promote')}>
                        Promote
                      </button>
                      <button className="btn danger" onClick={() => void act(r.id, 'abort')}>
                        Abort
                      </button>
                    </>
                  )}
                </div>
              </div>
              <div className="rollout-bottom">
                <div>
                  <div className="metric-col-label" style={{ marginBottom: 8 }}>
                    Traffic Distribution
                  </div>
                  <div className="traffic-bars">
                    <div>
                      <div className="traffic-label-row">
                        <span>Baseline</span>
                        <strong>{stablePct}%</strong>
                      </div>
                      <div className="dist-track">
                        <div className="dist-fill" style={{ width: `${stablePct}%` }} />
                      </div>
                    </div>
                    <div>
                      <div className="traffic-label-row">
                        <span>Canary</span>
                        <strong>{canaryPct}%</strong>
                      </div>
                      <div className="dist-track">
                        <div className="dist-fill" style={{ width: `${canaryPct}%` }} />
                      </div>
                    </div>
                  </div>
                </div>
                <div className="metric-col">
                  <div className="metric-col-label">Step</div>
                  <div className="metric-col-val">
                    {r.current_step + 1} / {steps.length}
                  </div>
                </div>
                <div className="metric-col">
                  <div className="metric-col-label">State</div>
                  <div className="metric-col-val" style={{ fontSize: 13 }}>
                    <span className={stateBadgeClass(r.state)}>{r.state}</span>
                  </div>
                </div>
                <div className="metric-col">
                  <div className="metric-col-label">Reason</div>
                  <div className="metric-col-val" style={{ fontSize: 12, color: 'var(--muted)' }}>
                    {r.reason || '—'}
                  </div>
                </div>
                <Sparkline points={[]} height={34} compact />
              </div>
            </div>
          );
        })
      )}
    </div>
  );
};

export const ExperimentsPage: React.FC<{ cfg: ApiConfig }> = ({ cfg }) => {
  const [items, setItems] = useState<ExperimentItem[]>([]);
  const [results, setResults] = useState<Record<string, unknown> | null>(null);
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    try {
      const res = await apiFetch<ListResponse<ExperimentItem>>(cfg, 'GET', '/v1/experiments');
      setItems(res.data ?? []);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  useEffect(() => {
    void load();
  }, [cfg]);

  const viewResults = async (id: string) => {
    try {
      const r = await apiFetch<Record<string, unknown>>(cfg, 'GET', `/v1/experiments/${id}/results`);
      setResults(r);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  return (
    <div>
      <div className="page-header">
        <h1>Experiments</h1>
      </div>
      {error && <div className="error-box">{error}</div>}
      <div className="card" style={{ marginBottom: 12 }}>
        {items.length === 0 ? (
          <div className="empty-box">No A/B experiments found.</div>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Name</th>
                <th>State</th>
                <th>ID</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {items.map((ex) => (
                <tr key={ex.id}>
                  <td>{ex.name}</td>
                  <td>
                    <span className={stateBadgeClass(ex.state)}>{ex.state}</span>
                  </td>
                  <td className="mono">{ex.id}</td>
                  <td>
                    <button className="btn" onClick={() => void viewResults(ex.id)}>
                      Results
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
      {results && (
        <div className="card">
          <div className="card-title">Experiment Comparison (Bootstrap CIs)</div>
          <pre className="log-view">{JSON.stringify(results, null, 2)}</pre>
        </div>
      )}
    </div>
  );
};

export const APIKeysPage: React.FC<{ cfg: ApiConfig }> = ({ cfg }) => {
  const [keys, setKeys] = useState<APIKeyItem[]>([]);
  const [name, setName] = useState('');
  const [createdSecret, setCreatedSecret] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    try {
      setError(null);
      const res = await apiFetch<ListResponse<APIKeyItem>>(cfg, 'GET', '/v1/api-keys');
      setKeys(res.data ?? []);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  useEffect(() => {
    void load();
  }, [cfg]);

  const create = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!name.trim()) return;
    try {
      setError(null);
      const res = await apiFetch<{ key?: string }>(cfg, 'POST', '/v1/api-keys', {
        body: { name: name.trim(), scopes: ['inference:invoke'], priority: 'NORMAL' },
      });
      setCreatedSecret(res.key ?? null);
      setName('');
      await load();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  };

  const revoke = async (id: string) => {
    try {
      await apiFetch(cfg, 'DELETE', `/v1/api-keys/${id}`);
      await load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  return (
    <div>
      <div className="page-header">
        <h1>API Keys</h1>
      </div>
      {error && <div className="error-box">{error}</div>}
      {createdSecret && (
        <div className="card" style={{ borderColor: 'var(--warn)', marginBottom: 12 }}>
          <div className="card-title">Store this key now — shown once</div>
          <div className="mono">{createdSecret}</div>
        </div>
      )}
      <form onSubmit={create} className="card row" style={{ marginBottom: 12 }}>
        <input placeholder="Key name" value={name} onChange={(e) => setName(e.target.value)} />
        <button className="btn primary" type="submit">
          Create Key
        </button>
      </form>
      <div className="card">
        {keys.length === 0 ? (
          <div className="empty-box">No API keys found.</div>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Name</th>
                <th>Prefix</th>
                <th>Scopes</th>
                <th>Priority</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {keys.map((k) => (
                <tr key={k.id}>
                  <td>{k.name}</td>
                  <td className="mono">{k.prefix}</td>
                  <td className="mono">{(k.scopes ?? []).join(', ')}</td>
                  <td className="mono">{k.priority}</td>
                  <td>
                    <button className="btn danger" onClick={() => void revoke(k.id)}>
                      Revoke
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
};

export const SettingsPage: React.FC<{
  cfg: ApiConfig;
  onChangeConfig: (cfg: ApiConfig) => void;
}> = ({ cfg, onChangeConfig }) => {
  const [baseUrl, setBaseUrl] = useState(cfg.baseUrl);
  const [apiKey, setApiKey] = useState(cfg.apiKey);
  const [me, setMe] = useState<MeResponse | null>(null);
  const [audits, setAudits] = useState<AuditLogItem[]>([]);
  const [error, setError] = useState<string | null>(null);

  const test = async (next: ApiConfig) => {
    try {
      setError(null);
      const res = await apiFetch<MeResponse>(next, 'GET', '/v1/me');
      setMe(res);
      apiFetch<ListResponse<AuditLogItem>>(next, 'GET', '/v1/audit-logs', { query: { limit: 20 } })
        .then((a) => setAudits(a.data ?? []))
        .catch(() => setAudits([]));
    } catch (e) {
      setMe(null);
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  useEffect(() => {
    if (cfg.apiKey) void test(cfg);
  }, []);

  const save = (e: React.FormEvent) => {
    e.preventDefault();
    const next = { baseUrl: baseUrl.trim(), apiKey: apiKey.trim() };
    saveConfig(next);
    onChangeConfig(next);
    void test(next);
  };

  return (
    <div>
      <div className="page-header">
        <h1>Settings & Audit</h1>
      </div>
      {error && <div className="error-box">{error}</div>}
      <form onSubmit={save} className="card" style={{ marginBottom: 14 }}>
        <div className="card-title">Connection</div>
        <div className="row">
          <input
            placeholder="API URL (blank uses same origin / Vite proxy)"
            style={{ width: 320 }}
            value={baseUrl}
            onChange={(e) => setBaseUrl(e.target.value)}
          />
          <input
            type="password"
            placeholder="API Key (nbk_...)"
            style={{ width: 280 }}
            value={apiKey}
            onChange={(e) => setApiKey(e.target.value)}
          />
          <button className="btn primary" type="submit">
            Save & Verify
          </button>
        </div>
        {me && (
          <div className="mono" style={{ marginTop: 10, color: 'var(--ok)', fontSize: 12 }}>
            Connected: org={me.org_slug} role={me.role} actor={me.actor_label} scopes={me.scopes.join(',')}
          </div>
        )}
      </form>
      <div className="card">
        <div className="card-title">Recent Audit Logs</div>
        {audits.length === 0 ? (
          <div className="empty-box">No audit entries loaded.</div>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Time</th>
                <th>Action</th>
                <th>Resource</th>
                <th>Actor</th>
              </tr>
            </thead>
            <tbody>
              {audits.map((a) => (
                <tr key={a.id}>
                  <td className="mono">{a.created_at}</td>
                  <td className="mono">{a.action}</td>
                  <td className="mono">{a.resource_type}</td>
                  <td className="mono">{a.actor_label || a.actor_type || '-'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
};

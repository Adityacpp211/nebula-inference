import React, { useEffect, useState } from 'react';
import {
  ApiConfig,
  apiFetch,
  CostsResponse,
  DeploymentItem,
  ListResponse,
  ModelItem,
  NodeItem,
  RolloutItem,
} from '../api';

import {
  IconCheckCircle,
  IconCube,
  IconLayers,
  IconRocket,
} from '../components/Icons';

export function stateBadgeClass(state: string): string {
  switch (state) {
    case 'ready':
    case 'completed':
    case 'promoted':
    case 'running':
      return 'badge ok';
    case 'pending':
    case 'loading':
    case 'scaling':
    case 'draining':
    case 'paused':
    case 'verifying':
      return 'badge warn';
    case 'failed':
    case 'degraded':
    case 'aborted':
      return 'badge err';
    default:
      return 'badge';
  }
}

export const OverviewPage: React.FC<{
  cfg: ApiConfig;
  onSelectDeployment: (id: string) => void;
}> = ({ cfg, onSelectDeployment }) => {
  const [deployments, setDeployments] = useState<DeploymentItem[]>([]);
  const [models, setModels] = useState<ModelItem[]>([]);
  const [nodes, setNodes] = useState<NodeItem[]>([]);
  const [rollouts, setRollouts] = useState<RolloutItem[]>([]);
  const [costs, setCosts] = useState<CostsResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    const load = async () => {
      try {
        setError(null);
        const [d, m, r] = await Promise.all([
          apiFetch<ListResponse<DeploymentItem>>(cfg, 'GET', '/v1/deployments'),
          apiFetch<ListResponse<ModelItem>>(cfg, 'GET', '/v1/models/registry'),
          apiFetch<ListResponse<RolloutItem>>(cfg, 'GET', '/v1/rollouts'),
        ]);
        if (!active) return;
        setDeployments(d.data ?? []);
        setModels(m.data ?? []);
        setRollouts(r.data ?? []);

        // Nodes and costs may require admin/usage:read scopes; fail gracefully.
        apiFetch<ListResponse<NodeItem>>(cfg, 'GET', '/v1/nodes')
          .then((n) => active && setNodes(n.data ?? []))
          .catch(() => active && setNodes([]));
        apiFetch<CostsResponse>(cfg, 'GET', '/v1/costs')
          .then((c) => active && setCosts(c))
          .catch(() => active && setCosts(null));
      } catch (e) {
        if (active) setError(e instanceof Error ? e.message : String(e));
      }
    };
    void load();
    const timer = window.setInterval(load, 10000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, [cfg]);

  const readyDeployments = deployments.filter((d) => d.state === 'ready').length;
  const readyReplicas = deployments.reduce((acc, d) => acc + (d.ready_replicas ?? 0), 0);
  const desiredReplicas = deployments.reduce((acc, d) => acc + (d.desired_replicas ?? 0), 0);
  const activeRollouts = rollouts.filter((r) => r.state === 'running' || r.state === 'paused').length;

  return (
    <div>
      <div className="page-header">
        <div>
          <h1>Overview</h1>
          <p className="page-subtitle">Live fleet summary across deployments, models, and active rollouts.</p>
        </div>
        <span className="badge">live · polls 10s</span>
      </div>
      {error && <div className="error-box">{error}</div>}
      <div className="grid-4">
        <div className="stat-card">
          <div className="icon-box">
            <IconLayers size={19} />
          </div>
          <div className="stat-meta">
            <div className="card-title">Deployments</div>
            <div className="stat-value">
              {readyDeployments} / {deployments.length}
            </div>
            <div className="stat-sub">ready / total</div>
          </div>
        </div>
        <div className="stat-card">
          <div className="icon-box">
            <IconCheckCircle size={19} />
          </div>
          <div className="stat-meta">
            <div className="card-title">Replicas</div>
            <div className="stat-value">
              {readyReplicas} / {desiredReplicas}
            </div>
            <div className="stat-sub">ready / desired</div>
          </div>
        </div>
        <div className="stat-card">
          <div className="icon-box">
            <IconCube size={19} />
          </div>
          <div className="stat-meta">
            <div className="card-title">Models</div>
            <div className="stat-value">{models.length}</div>
            <div className="stat-sub">registered</div>
          </div>
        </div>
        <div className="stat-card">
          <div className="icon-box">
            <IconRocket size={19} />
          </div>
          <div className="stat-meta">
            <div className="card-title">Active Rollouts</div>
            <div className="stat-value">{activeRollouts}</div>
            <div className="stat-sub">
              {costs?.total ? `${costs.total.micros} µ ${costs.total.currency} est.` : `${nodes.length} nodes`}
            </div>
          </div>
        </div>
      </div>

      <div className="card">
        <div className="card-title">Deployments</div>
        {deployments.length === 0 ? (
          <div className="empty-box">No deployments returned by /v1/deployments.</div>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Name</th>
                <th>State</th>
                <th>Replicas</th>
                <th>Gen</th>
                <th>Reason</th>
              </tr>
            </thead>
            <tbody>
              {deployments.map((d) => (
                <tr key={d.id}>
                  <td>
                    <button
                      className="btn"
                      style={{ border: 'none', padding: 0, background: 'transparent', color: 'var(--accent)' }}
                      onClick={() => onSelectDeployment(d.id)}
                    >
                      {d.name}
                    </button>
                  </td>
                  <td>
                    <span className={stateBadgeClass(d.state)}>{d.state}</span>
                  </td>
                  <td className="mono">
                    {d.ready_replicas}/{d.desired_replicas}
                  </td>
                  <td className="mono">{d.generation}</td>
                  <td style={{ color: 'var(--muted)' }}>{d.state_reason || '-'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
};

export const ModelsPage: React.FC<{ cfg: ApiConfig }> = ({ cfg }) => {
  const [models, setModels] = useState<ModelItem[]>([]);
  const [name, setName] = useState('');
  const [task, setTask] = useState('chat');
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    try {
      setError(null);
      const res = await apiFetch<ListResponse<ModelItem>>(cfg, 'GET', '/v1/models/registry');
      setModels(res.data ?? []);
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
      await apiFetch(cfg, 'POST', '/v1/models', { body: { name: name.trim(), task } });
      setName('');
      await load();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  };

  return (
    <div>
      <div className="page-header">
        <h1>Models</h1>
      </div>
      {error && <div className="error-box">{error}</div>}
      <form onSubmit={create} className="card row" style={{ marginBottom: 14 }}>
        <input placeholder="Model name (e.g. qwen2.5)" value={name} onChange={(e) => setName(e.target.value)} />
        <select value={task} onChange={(e) => setTask(e.target.value)}>
          <option value="chat">chat</option>
          <option value="completion">completion</option>
          <option value="embedding">embedding</option>
        </select>
        <button className="btn primary" type="submit">
          Create Model
        </button>
      </form>
      <div className="card">
        {models.length === 0 ? (
          <div className="empty-box">No models registered yet.</div>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Name</th>
                <th>Task</th>
                <th>ID</th>
                <th>Created</th>
              </tr>
            </thead>
            <tbody>
              {models.map((m) => (
                <tr key={m.id}>
                  <td>{m.name}</td>
                  <td className="mono">{m.task}</td>
                  <td className="mono">{m.id}</td>
                  <td className="mono">{m.created_at}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
};

export const DeploymentsPage: React.FC<{
  cfg: ApiConfig;
  onSelect: (id: string) => void;
}> = ({ cfg, onSelect }) => {
  const [items, setItems] = useState<DeploymentItem[]>([]);
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    try {
      setError(null);
      const res = await apiFetch<ListResponse<DeploymentItem>>(cfg, 'GET', '/v1/deployments');
      setItems(res.data ?? []);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  useEffect(() => {
    void load();
  }, [cfg]);

  const act = async (id: string, action: 'stop' | 'start' | 'delete') => {
    try {
      setError(null);
      if (action === 'delete') {
        await apiFetch(cfg, 'DELETE', `/v1/deployments/${id}`);
      } else {
        await apiFetch(cfg, 'POST', `/v1/deployments/${id}/${action}`);
      }
      await load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  return (
    <div>
      <div className="page-header">
        <h1>Deployments</h1>
        <button className="btn" onClick={() => void load()}>
          Refresh
        </button>
      </div>
      {error && <div className="error-box">{error}</div>}
      <div className="card">
        {items.length === 0 ? (
          <div className="empty-box">No deployments found.</div>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Name</th>
                <th>State</th>
                <th>Ready</th>
                <th>Gen</th>
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {items.map((d) => (
                <tr key={d.id}>
                  <td>
                    <button
                      className="btn"
                      style={{ border: 'none', padding: 0, background: 'transparent', color: 'var(--accent)' }}
                      onClick={() => onSelect(d.id)}
                    >
                      {d.name}
                    </button>
                  </td>
                  <td>
                    <span className={stateBadgeClass(d.state)}>{d.state}</span>
                  </td>
                  <td className="mono">
                    {d.ready_replicas}/{d.desired_replicas}
                  </td>
                  <td className="mono">{d.generation}</td>
                  <td className="row">
                    <button className="btn" onClick={() => onSelect(d.id)}>
                      Inspect
                    </button>
                    <button className="btn" onClick={() => void act(d.id, d.state === 'stopped' ? 'start' : 'stop')}>
                      {d.state === 'stopped' ? 'Start' : 'Stop'}
                    </button>
                    <button className="btn danger" onClick={() => void act(d.id, 'delete')}>
                      Delete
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

export const DeploymentDetailPage: React.FC<{
  cfg: ApiConfig;
  deploymentId: string;
  onBack: () => void;
}> = ({ cfg, deploymentId, onBack }) => {
  const [detail, setDetail] = useState<DeploymentItem | null>(null);
  const [revisions, setRevisions] = useState<Array<Record<string, unknown>>>([]);
  const [transitions, setTransitions] = useState<Array<Record<string, unknown>>>([]);
  const [scaleTarget, setScaleTarget] = useState('1');
  const [error, setError] = useState<string | null>(null);

  const load = async () => {
    try {
      setError(null);
      const [d, rev, tr] = await Promise.all([
        apiFetch<DeploymentItem>(cfg, 'GET', `/v1/deployments/${deploymentId}`),
        apiFetch<ListResponse<Record<string, unknown>>>(cfg, 'GET', `/v1/deployments/${deploymentId}/revisions`),
        apiFetch<ListResponse<Record<string, unknown>>>(cfg, 'GET', `/v1/deployments/${deploymentId}/transitions`),
      ]);
      setDetail(d);
      setScaleTarget(String(d.desired_replicas ?? 1));
      setRevisions(rev.data ?? []);
      setTransitions(tr.data ?? []);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  useEffect(() => {
    void load();
  }, [cfg, deploymentId]);

  const scale = async () => {
    try {
      setError(null);
      await apiFetch(cfg, 'POST', `/v1/deployments/${deploymentId}/scale`, {
        body: { replicas: Number(scaleTarget) },
      });
      await load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  const rollback = async (revision?: number) => {
    try {
      setError(null);
      await apiFetch(cfg, 'POST', `/v1/deployments/${deploymentId}/rollback`, {
        body: revision ? { revision } : {},
      });
      await load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };

  return (
    <div>
      <div className="page-header">
        <div className="row">
          <button className="btn" onClick={onBack}>
            ← Back
          </button>
          <h1>{detail?.name || deploymentId}</h1>
          {detail && <span className={stateBadgeClass(detail.state)}>{detail.state}</span>}
        </div>
        <div className="row">
          <input
            type="number"
            min={0}
            style={{ width: 64 }}
            value={scaleTarget}
            onChange={(e) => setScaleTarget(e.target.value)}
          />
          <button className="btn primary" onClick={() => void scale()}>
            Scale
          </button>
          <button className="btn" onClick={() => void rollback()}>
            Rollback Prev
          </button>
        </div>
      </div>
      {error && <div className="error-box">{error}</div>}
      {detail && (
        <div className="grid-4">
          <div className="card">
            <div className="card-title">Ready / Desired</div>
            <div className="stat-value">
              {detail.ready_replicas}/{detail.desired_replicas}
            </div>
          </div>
          <div className="card">
            <div className="card-title">Generation</div>
            <div className="stat-value">{detail.generation}</div>
          </div>
          <div className="card">
            <div className="card-title">Reason</div>
            <div className="mono">{detail.state_reason || '-'}</div>
          </div>
          <div className="card">
            <div className="card-title">Model Version</div>
            <div className="mono" style={{ fontSize: 11 }}>
              {detail.model_version_id}
            </div>
          </div>
        </div>
      )}
      <div className="grid-2">
        <div className="card">
          <div className="card-title">Revisions</div>
          {revisions.length === 0 ? (
            <div className="empty-box">No revisions.</div>
          ) : (
            <table>
              <thead>
                <tr>
                  <th>Rev</th>
                  <th>Action</th>
                  <th>Hash</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {revisions.map((r, i) => (
                  <tr key={i}>
                    <td className="mono">{String(r.revision ?? i + 1)}</td>
                    <td className="mono">{String(r.change_kind ?? r.reason ?? '-')}</td>
                    <td className="mono">{String(r.spec_hash ?? '').slice(0, 10)}</td>
                    <td>
                      <button className="btn" onClick={() => void rollback(Number(r.revision))}>
                        Restore
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
        <div className="card">
          <div className="card-title">State Transitions</div>
          {transitions.length === 0 ? (
            <div className="empty-box">No transitions recorded.</div>
          ) : (
            <table>
              <thead>
                <tr>
                  <th>From → To</th>
                  <th>Reason</th>
                  <th>Time</th>
                </tr>
              </thead>
              <tbody>
                {transitions.map((t, i) => (
                  <tr key={i}>
                    <td className="mono">
                      {String(t.from_state ?? '-')} → {String(t.to_state ?? '-')}
                    </td>
                    <td className="mono">{String(t.reason ?? '-')}</td>
                    <td className="mono">{String(t.created_at ?? '-')}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      </div>
    </div>
  );
};

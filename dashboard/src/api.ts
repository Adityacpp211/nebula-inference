// Thin typed client over the live NEBULA API.
// Rule (Phase 15): zero mock data in production bundles. Every number rendered
// traces to an API field or Prometheus series.

export interface ApiConfig {
  baseUrl: string;
  apiKey: string;
}

const STORAGE_KEY = 'nebula.dashboard.config';

export function loadConfig(): ApiConfig {
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    if (raw) {
      const parsed = JSON.parse(raw) as Partial<ApiConfig>;
      return {
        baseUrl: (parsed.baseUrl ?? '').replace(/\/+$/, ''),
        apiKey: parsed.apiKey ?? '',
      };
    }
  } catch {
    // ignore storage errors
  }
  return { baseUrl: '', apiKey: '' };
}

export function saveConfig(cfg: ApiConfig): void {
  try {
    localStorage.setItem(
      STORAGE_KEY,
      JSON.stringify({
        baseUrl: cfg.baseUrl.replace(/\/+$/, ''),
        apiKey: cfg.apiKey,
      }),
    );
  } catch {
    // ignore storage errors
  }
}

export class ApiError extends Error {
  status: number;
  code: string;
  param?: string;

  constructor(status: number, code: string, message: string, param?: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
    this.param = param;
  }
}

export function buildUrl(baseUrl: string, path: string, query?: Record<string, string | number | undefined>): string {
  const cleanBase = baseUrl.replace(/\/+$/, '');
  let url = `${cleanBase}${path}`;
  if (query) {
    const params = new URLSearchParams();
    for (const [k, v] of Object.entries(query)) {
      if (v !== undefined && v !== '') params.set(k, String(v));
    }
    const qs = params.toString();
    if (qs) url += `?${qs}`;
  }
  return url;
}

export function buildHeaders(apiKey: string, hasBody: boolean): Record<string, string> {
  const headers: Record<string, string> = { Accept: 'application/json' };
  if (hasBody) headers['Content-Type'] = 'application/json';
  if (apiKey) headers['Authorization'] = `Bearer ${apiKey}`;
  return headers;
}

export async function apiFetch<T>(
  cfg: ApiConfig,
  method: string,
  path: string,
  options?: {
    query?: Record<string, string | number | undefined>;
    body?: unknown;
    signal?: AbortSignal;
  },
): Promise<T> {
  const url = buildUrl(cfg.baseUrl, path, options?.query);
  const res = await fetch(url, {
    method,
    headers: buildHeaders(cfg.apiKey, options?.body !== undefined),
    body: options?.body !== undefined ? JSON.stringify(options.body) : undefined,
    signal: options?.signal,
  });

  if (!res.ok) {
    let code = `http_${res.status}`;
    let message = res.statusText || `HTTP ${res.status}`;
    let param: string | undefined;
    try {
      const env = (await res.json()) as {
        error?: { code?: string; message?: string; param?: string };
      };
      if (env?.error) {
        if (env.error.code) code = env.error.code;
        if (env.error.message) message = env.error.message;
        param = env.error.param;
      }
    } catch {
      // non-JSON error body
    }
    throw new ApiError(res.status, code, message, param);
  }

  if (res.status === 204) return undefined as T;
  const text = await res.text();
  if (!text) return undefined as T;
  return JSON.parse(text) as T;
}

export function parseSSELine(line: string): string | null {
  if (!line || line.startsWith(':')) return null;
  if (!line.startsWith('data:')) return null;
  const payload = line.slice(5).trim();
  if (payload === '[DONE]') return '[DONE]';
  return payload;
}

export interface ListResponse<T> {
  data: T[];
  next_cursor?: string;
}

export interface MeResponse {
  org_id: string;
  org_slug: string;
  org_name: string;
  actor_type: string;
  actor_label: string;
  role: string;
  scopes: string[];
  priority: string;
}

export interface ModelItem {
  id: string;
  name: string;
  task: string;
  description?: string;
  created_at: string;
}

export interface DeploymentItem {
  id: string;
  name: string;
  model_version_id: string;
  state: string;
  state_reason?: string;
  state_message?: string;
  desired_replicas: number;
  ready_replicas: number;
  generation: number;
  observed_generation?: number;
  created_at: string;
  updated_at?: string;
}

export interface NodeItem {
  name: string;
  ready: boolean;
  cpu_capacity_milli: number;
  cpu_allocatable_milli?: number;
  cpu_requested_milli?: number;
  memory_capacity_mib: number;
  memory_allocatable_mib?: number;
  memory_requested_mib?: number;
  gpu_capacity?: number;
  gpu_requested?: number;
}

export interface RolloutItem {
  id: string;
  route_id?: string;
  canary_deployment_id?: string;
  state: string;
  current_step: number;
  steps?: number[];
  reason?: string;
  created_at?: string;
}

export interface ExperimentItem {
  id: string;
  name: string;
  route_id?: string;
  state: string;
  started_at?: string;
  ended_at?: string;
}

export interface APIKeyItem {
  id: string;
  name: string;
  prefix: string;
  scopes: string[];
  priority: string;
  revoked_at?: string;
  created_at?: string;
}

export interface AuditLogItem {
  id: string;
  action: string;
  resource_type: string;
  resource_id?: string;
  actor_label?: string;
  actor_type?: string;
  created_at: string;
}

export interface UsageResponse {
  data: Array<Record<string, unknown>>;
  totals?: Record<string, unknown>;
}

export interface CostsResponse {
  total?: { micros: number; currency: string };
  basis?: string;
  pricing_profile?: { name?: string; version?: number; effective_from?: string };
  assumptions?: string[];
  data?: Array<Record<string, unknown>>;
}

export interface MetricsResponse {
  deployment_id: string;
  deployment: string;
  window: string;
  step: string;
  replicas: { desired: number; ready: number };
  series: Record<string, { unit: string; points: Array<{ time: string; value: number }> }>;
}

export interface LogLine {
  time: string;
  line: string;
  pod?: string;
}

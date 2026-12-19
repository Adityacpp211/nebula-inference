import React, { useEffect, useState } from 'react';
import { ApiConfig, apiFetch, loadConfig, MeResponse } from './api';
import { DeploymentDetailPage, DeploymentsPage, ModelsPage, OverviewPage } from './pages/CorePages';
import { InferencePage, LogsPage, MetricsPage, NodesPage } from './pages/ObservabilityPages';
import {
  APIKeysPage,
  CostsPage,
  ExperimentsPage,
  RequestsPage,
  RolloutsPage,
  SettingsPage,
} from './pages/ControlPages';
import {
  IconChevronDown,
  IconCpu,
  IconCube,
  IconDollar,
  IconExperiments,
  IconGpu,
  IconHome,
  IconInference,
  IconKey,
  IconLayers,
  IconLogs,
  IconMetrics,
  IconRequests,
  IconRocket,
  IconSettings,
  NebulaLogo,
} from './components/Icons';

type Page =
  | 'overview'
  | 'models'
  | 'deployments'
  | 'deployment-detail'
  | 'inference'
  | 'nodes'
  | 'gpu'
  | 'requests'
  | 'metrics'
  | 'costs'
  | 'experiments'
  | 'rollouts'
  | 'logs'
  | 'api-keys'
  | 'settings';

export const App: React.FC = () => {
  const [cfg, setCfg] = useState<ApiConfig>(() => loadConfig());
  const [page, setPage] = useState<Page>(() => (loadConfig().apiKey ? 'overview' : 'settings'));
  const [selectedDeployment, setSelectedDeployment] = useState<string>('');
  const [me, setMe] = useState<MeResponse | null>(null);

  useEffect(() => {
    if (!cfg.apiKey) {
      setMe(null);
      return;
    }
    apiFetch<MeResponse>(cfg, 'GET', '/v1/me')
      .then(setMe)
      .catch(() => setMe(null));
  }, [cfg]);

  const openDeployment = (id: string) => {
    setSelectedDeployment(id);
    setPage('deployment-detail');
  };

  const navItem = (id: Page, label: string, icon: React.ReactNode) => (
    <button className={`nav-item ${page === id ? 'active' : ''}`} onClick={() => setPage(id)}>
      {icon}
      <span>{label}</span>
    </button>
  );

  const clusterLabel = me?.org_slug ? `Cluster: ${me.org_slug}` : 'Cluster: local';
  const avatarChar = (me?.org_slug?.[0] || me?.actor_label?.[0] || 'A').toUpperCase();

  return (
    <div className="layout">
      <aside className="sidebar">
        <div className="brand">
          <NebulaLogo size={20} />
          <span className="brand-name">NEBULA</span>
          <span className="brand-tag">v1.0.0</span>
        </div>

        <div className="nav-group">
          <div className="nav-label">Core</div>
          {navItem('overview', 'Overview', <IconHome />)}
          {navItem('models', 'Models', <IconCube />)}
          {navItem('deployments', 'Deployments', <IconLayers />)}
          {navItem('inference', 'Inference', <IconInference />)}
        </div>

        <div className="nav-group">
          <div className="nav-label">Infrastructure</div>
          {navItem('nodes', 'Nodes', <IconCpu />)}
          {navItem('gpu', 'GPU', <IconGpu />)}
          {navItem('metrics', 'Metrics', <IconMetrics />)}
          {navItem('logs', 'Logs', <IconLogs />)}
        </div>

        <div className="nav-group">
          <div className="nav-label">Traffic &amp; Experiment</div>
          {navItem('rollouts', 'Rollouts', <IconRocket />)}
          {navItem('experiments', 'Experiments', <IconExperiments />)}
          {navItem('requests', 'Requests', <IconRequests />)}
          {navItem('costs', 'Costs', <IconDollar />)}
        </div>

        <div className="nav-group">
          <div className="nav-label">Admin</div>
          {navItem('api-keys', 'API Keys', <IconKey />)}
          {navItem('settings', 'Settings', <IconSettings />)}
        </div>
      </aside>

      <div className="shell">
        <header className="topbar">
          <div className="cluster-pill">
            <span className={`status-dot ${me ? 'ok' : 'warn'}`} />
            <span>{clusterLabel}</span>
            <IconChevronDown size={13} />
          </div>
          <button
            className="avatar-btn"
            title={me ? `${me.org_slug} (${me.role})` : 'Configure connection'}
            onClick={() => setPage('settings')}
          >
            {avatarChar}
          </button>
        </header>

        <main className="main">
          {page === 'overview' && <OverviewPage cfg={cfg} onSelectDeployment={openDeployment} />}
          {page === 'models' && <ModelsPage cfg={cfg} />}
          {page === 'deployments' && <DeploymentsPage cfg={cfg} onSelect={openDeployment} />}
          {page === 'deployment-detail' && (
            <DeploymentDetailPage
              cfg={cfg}
              deploymentId={selectedDeployment}
              onBack={() => setPage('deployments')}
            />
          )}
          {page === 'inference' && <InferencePage cfg={cfg} />}
          {page === 'nodes' && <NodesPage cfg={cfg} />}
          {page === 'gpu' && <NodesPage cfg={cfg} gpuOnly />}
          {page === 'requests' && <RequestsPage cfg={cfg} />}
          {page === 'metrics' && <MetricsPage cfg={cfg} />}
          {page === 'costs' && <CostsPage cfg={cfg} />}
          {page === 'experiments' && <ExperimentsPage cfg={cfg} />}
          {page === 'rollouts' && <RolloutsPage cfg={cfg} />}
          {page === 'logs' && <LogsPage cfg={cfg} />}
          {page === 'api-keys' && <APIKeysPage cfg={cfg} />}
          {page === 'settings' && <SettingsPage cfg={cfg} onChangeConfig={setCfg} />}
        </main>
      </div>
    </div>
  );
};

import React from 'react';

interface SparklineProps {
  points: Array<{ time: string; value: number }>;
  unit?: string;
  height?: number;
  compact?: boolean;
}

export const Sparkline: React.FC<SparklineProps> = ({ points, unit = '', height = 64, compact = false }) => {
  const valid = points.filter((p) => Number.isFinite(p.value));
  if (valid.length === 0) {
    if (compact) {
      return (
        <svg width="100%" height={height} viewBox={`0 0 140 ${height}`} style={{ display: 'block' }}>
          <line x1="0" y1={height - 10} x2="140" y2={height - 10} stroke="#2b313d" strokeDasharray="3 3" />
        </svg>
      );
    }
    return <div className="empty-box">No samples returned by Prometheus for this window.</div>;
  }

  const width = compact ? 140 : 320;
  const min = Math.min(...valid.map((p) => p.value));
  const max = Math.max(...valid.map((p) => p.value));
  const span = max - min || 1;
  const stepX = valid.length > 1 ? width / (valid.length - 1) : 0;

  const coords = valid.map((p, i) => ({
    x: i * stepX,
    y: height - 8 - ((p.value - min) / span) * (height - 16),
  }));
  const linePath = coords.map((c, i) => `${i === 0 ? 'M' : 'L'}${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(' ');
  const areaPath = `${linePath} L${width},${height} L0,${height} Z`;
  const gradId = `neb-spark-${compact ? 'c' : 'f'}-${height}`;
  const latest = valid[valid.length - 1].value;

  return (
    <div>
      {!compact && (
        <div className="row" style={{ justifyContent: 'space-between', marginBottom: 6 }}>
          <span className="mono" style={{ fontSize: 12, color: 'var(--text)' }}>
            latest: <strong>{latest.toFixed(2)}</strong> {unit}
          </span>
          <span className="mono" style={{ fontSize: 11, color: 'var(--muted)' }}>
            min {min.toFixed(2)} / max {max.toFixed(2)}
          </span>
        </div>
      )}
      <svg
        width="100%"
        height={height}
        viewBox={`0 0 ${width} ${height}`}
        preserveAspectRatio="none"
        style={{
          background: compact ? 'transparent' : '#090a0d',
          border: compact ? 'none' : '1px solid var(--border)',
          borderRadius: compact ? 0 : 8,
          display: 'block',
        }}
      >
        <defs>
          <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor="rgba(255,255,255,0.16)" />
            <stop offset="100%" stopColor="rgba(255,255,255,0)" />
          </linearGradient>
        </defs>
        <path d={areaPath} fill={`url(#${gradId})`} />
        <path d={linePath} fill="none" stroke="#ffffff" strokeWidth="1.6" />
      </svg>
    </div>
  );
};

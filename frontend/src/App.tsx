import { useEffect, useMemo, useState } from 'react';

type CandleRow = {
  ticker: string;
  volume: number;
  open: number;
  close: number;
  high: number;
  low: number;
  window_start: number;
  transactions: number;
  date: string;
};

type AggregatedRow = {
  ticker: string;
  date: string;
  open: number;
  close: number;
  high: number;
  low: number;
  volume: number;
  transactions: number;
  rows: number;
  change: number;
  changePct: number;
};

const CSV_PATH = '/stocks_day_candlesticks_example.csv';

const palette = {
  bg: '#050816',
  card: '#0b1220',
  panel: '#0f172a',
  border: '#1e293b',
  text: '#e2e8f0',
  muted: '#94a3b8',
  accent: '#8b5cf6',
  up: '#22c55e',
  down: '#f43f5e',
};

function parseCsv(text: string): CandleRow[] {
  const lines = text.trim().split(/\r?\n/);
  const header = lines.shift();
  if (!header) return [];

  return lines
    .map((line) => line.split(','))
    .filter((cols) => cols.length >= 8)
    .map((cols) => {
      const [ticker, volume, open, close, high, low, window_start, transactions] = cols;
      const ts = Number(window_start);
      const date = new Date(ts / 1e6); // window_start is ns, Date wants ms
      const dateStr = date.toISOString().slice(0, 10);

      return {
        ticker,
        volume: Number(volume),
        open: Number(open),
        close: Number(close),
        high: Number(high),
        low: Number(low),
        window_start: ts,
        transactions: Number(transactions),
        date: dateStr,
      };
    });
}

function aggregate(rows: CandleRow[]): AggregatedRow[] {
  const byKey = new Map<string, CandleRow[]>();
  for (const row of rows) {
    const key = `${row.ticker}|${row.date}`;
    const list = byKey.get(key);
    if (list) list.push(row);
    else byKey.set(key, [row]);
  }

  const aggregated: AggregatedRow[] = [];
  for (const list of byKey.values()) {
    const sorted = [...list].sort((a, b) => a.window_start - b.window_start);
    const open = sorted[0].open;
    const close = sorted[sorted.length - 1].close;
    const change = close - open;
    const changePct = open === 0 ? 0 : change / open;

    aggregated.push({
      ticker: sorted[0].ticker,
      date: sorted[0].date,
      open,
      close,
      high: Math.max(...sorted.map((r) => r.high)),
      low: Math.min(...sorted.map((r) => r.low)),
      volume: sorted.reduce((sum, r) => sum + r.volume, 0),
      transactions: sorted.reduce((sum, r) => sum + r.transactions, 0),
      rows: sorted.length,
      change,
      changePct,
    });
  }

  return aggregated.sort((a, b) => b.volume - a.volume);
}

function formatNumber(value: number) {
  if (Math.abs(value) >= 1_000_000_000) return `${(value / 1_000_000_000).toFixed(1)}B`;
  if (Math.abs(value) >= 1_000_000) return `${(value / 1_000_000).toFixed(1)}M`;
  if (Math.abs(value) >= 1_000) return `${(value / 1_000).toFixed(1)}k`;
  return value.toLocaleString();
}

function formatChange(pct: number) {
  if (!Number.isFinite(pct)) return '–';
  const val = (pct * 100).toFixed(2);
  return `${pct >= 0 ? '+' : ''}${val}%`;
}

function StatCard({ label, value, hint }: { label: string; value: string; hint?: string }) {
  return (
    <div
      style={{
        background: palette.panel,
        padding: '0.9rem 1.1rem',
        borderRadius: 14,
        border: `1px solid ${palette.border}`,
        minWidth: 140,
        boxShadow: '0 12px 30px rgba(0,0,0,0.25)',
      }}
    >
      <div style={{ fontSize: '0.8rem', color: palette.muted }}>{label}</div>
      <div style={{ fontSize: '1.2rem', color: palette.text, marginTop: 6, fontWeight: 600 }}>
        {value}
      </div>
      {hint ? <div style={{ color: palette.muted, fontSize: '0.75rem', marginTop: 4 }}>{hint}</div> : null}
    </div>
  );
}

function Chip({ children, tone }: { children: React.ReactNode; tone?: 'up' | 'down' }) {
  const color = tone === 'up' ? palette.up : tone === 'down' ? palette.down : palette.accent;
  return (
    <span
      style={{
        display: 'inline-flex',
        alignItems: 'center',
        gap: 6,
        background: `${color}22`,
        color,
        padding: '0.2rem 0.55rem',
        borderRadius: 999,
        border: `1px solid ${color}55`,
        fontSize: '0.85rem',
      }}
    >
      {children}
    </span>
  );
}

function CandleChart({ rows }: { rows: CandleRow[] }) {
  if (!rows.length) return <p style={{ color: palette.muted }}>No bars for this ticker.</p>;

  const width = Math.max(360, rows.length * 42 + 80);
  const height = 320;
  const paddingX = 46;
  const paddingY = 40;

  const prices = rows.flatMap((r) => [r.high, r.low, r.open, r.close]);
  const minPrice = Math.min(...prices);
  const maxPrice = Math.max(...prices);
  const span = Math.max(maxPrice - minPrice, 1e-6);

  const scaleY = (price: number) =>
    paddingY + (1 - (price - minPrice) / span) * (height - paddingY * 2);

  const ticks = [minPrice, minPrice + span * 0.25, minPrice + span * 0.5, minPrice + span * 0.75, maxPrice];

  return (
    <div style={{ overflowX: 'auto', paddingBottom: '0.5rem' }}>
      <svg
        width={width}
        height={height}
        style={{
          background: `radial-gradient(circle at 20% 20%, #111827, ${palette.panel})`,
          borderRadius: 16,
          boxShadow: '0 18px 40px rgba(0,0,0,0.35)',
        }}
      >
        <defs>
          <linearGradient id="wickGlow" x1="0" x2="0" y1="0" y2="1">
            <stop offset="0%" stopColor="#ffffff" stopOpacity="0.08" />
            <stop offset="100%" stopColor="#ffffff" stopOpacity="0" />
          </linearGradient>
        </defs>
        <g transform={`translate(${paddingX / 2},0)`}>
          {ticks.map((t, idx) => {
            const y = scaleY(t);
            return (
              <g key={idx}>
                <line
                  x1={0}
                  x2={width - paddingX}
                  y1={y}
                  y2={y}
                  stroke="#1f2937"
                  strokeWidth={1}
                  strokeDasharray="4 4"
                />
                <text x={8} y={y - 4} fill={palette.muted} fontSize={10}>
                  {t.toFixed(2)}
                </text>
              </g>
            );
          })}

          {rows.map((row, idx) => {
            const x = idx * 42 + paddingX;
            const color = row.close >= row.open ? palette.up : palette.down;
            const yHigh = scaleY(row.high);
            const yLow = scaleY(row.low);
            const yOpen = scaleY(row.open);
            const yClose = scaleY(row.close);
            const bodyTop = Math.min(yOpen, yClose);
            const bodyHeight = Math.max(Math.abs(yOpen - yClose), 2);

            return (
              <g key={`${row.ticker}-${row.window_start}`}>
                <line
                  x1={x}
                  x2={x}
                  y1={yHigh}
                  y2={yLow}
                  stroke={color}
                  strokeWidth={3}
                  strokeLinecap="round"
                />
                <rect
                  x={x - 10}
                  y={bodyTop}
                  width={20}
                  height={bodyHeight}
                  fill={color}
                  opacity={0.82}
                  stroke={color}
                  rx={3}
                />
                <line x1={x - 10} x2={x + 10} y1={yClose} y2={yClose} stroke="url(#wickGlow)" strokeWidth={1} />
                <text
                  x={x}
                  y={height - paddingY + 24}
                  fill={palette.muted}
                  fontSize={10}
                  textAnchor="middle"
                >
                  {row.date.slice(5)}
                </text>
              </g>
            );
          })}
        </g>
        <text x={paddingX} y={paddingY - 14} fill={palette.muted} fontSize={12}>
          Price range {minPrice.toFixed(2)} – {maxPrice.toFixed(2)}
        </text>
      </svg>
    </div>
  );
}

export default function App() {
  const [rawRows, setRawRows] = useState<CandleRow[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const [query, setQuery] = useState('');

  useEffect(() => {
    let cancelled = false;
    const load = async () => {
      try {
        const res = await fetch(CSV_PATH);
        if (!res.ok) throw new Error(`Failed to fetch CSV (${res.status})`);
        const text = await res.text();
        if (cancelled) return;
        const rows = parseCsv(text);
        setRawRows(rows);
        setSelected(rows[0]?.ticker ?? null);
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err));
      } finally {
        if (!cancelled) setLoading(false);
      }
    };
    load();
    return () => {
      cancelled = true;
    };
  }, []);

  const aggregated = useMemo(() => aggregate(rawRows), [rawRows]);

  const filtered = useMemo(() => {
    const trimmed = query.trim().toLowerCase();
    if (!trimmed) return aggregated;
    return aggregated.filter((row) => row.ticker.toLowerCase().includes(trimmed));
  }, [aggregated, query]);

  useEffect(() => {
    if (selected && filtered.some((row) => row.ticker === selected)) return;
    if (filtered[0]) setSelected(filtered[0].ticker);
  }, [filtered, selected]);

  const selectedBars = useMemo(
    () => rawRows.filter((row) => row.ticker === selected).sort((a, b) => a.window_start - b.window_start),
    [rawRows, selected],
  );

  const selectedAgg = aggregated.find((r) => r.ticker === selected);

  const dateRange = useMemo(() => {
    if (!rawRows.length) return '–';
    const dates = rawRows.map((r) => r.date);
    const min = dates.reduce((a, b) => (a < b ? a : b));
    const max = dates.reduce((a, b) => (a > b ? a : b));
    return min === max ? min : `${min} → ${max}`;
  }, [rawRows]);

  const rollups = useMemo(() => {
    if (!aggregated.length) {
      return { totalVol: 0, totalTx: 0, avgClose: 0, best: null as AggregatedRow | null, worst: null as AggregatedRow | null };
    }
    const totalVol = aggregated.reduce((sum, r) => sum + r.volume, 0);
    const totalTx = aggregated.reduce((sum, r) => sum + r.transactions, 0);
    const avgClose = aggregated.reduce((sum, r) => sum + r.close, 0) / aggregated.length;
    const best = aggregated.reduce((a, b) => (a.changePct >= b.changePct ? a : b));
    const worst = aggregated.reduce((a, b) => (a.changePct <= b.changePct ? a : b));
    return { totalVol, totalTx, avgClose, best, worst };
  }, [aggregated]);

  return (
    <main
      style={{
        minHeight: '100vh',
        fontFamily: 'Inter, system-ui, -apple-system, sans-serif',
        background: `radial-gradient(circle at 20% 20%, #111827, ${palette.bg})`,
        color: palette.text,
        padding: '2.5rem',
      }}
    >
      <header
        style={{
          display: 'flex',
          flexWrap: 'wrap',
          gap: '1rem',
          alignItems: 'center',
          justifyContent: 'space-between',
        }}
      >
        <div>
          <div style={{ fontSize: '0.85rem', color: palette.muted, letterSpacing: '0.04em' }}>
            Massive sample · daily candlesticks · client-side
          </div>
          <h1 style={{ margin: '0.35rem 0 0', fontSize: '2.3rem', color: '#f8fafc' }}>
            Numitrade Market Glance
          </h1>
          <p style={{ margin: '0.4rem 0 0', color: '#cbd5e1', maxWidth: 760 }}>
            Zero backend calls: we parse, aggregate, and visualize the Massive CSV directly in the browser with ticker search, movers, and an at-a-glance chart.
          </p>
        </div>
        <Chip>UX-first prototype</Chip>
      </header>

      <section style={{ marginTop: '1.25rem', display: 'flex', flexWrap: 'wrap', gap: '0.75rem' }}>
        <StatCard
          label="Rows ingested"
          value={loading ? 'loading…' : rawRows.length.toLocaleString()}
          hint={dateRange === '–' ? '' : `Date window ${dateRange}`}
        />
        <StatCard
          label="Unique tickers"
          value={loading ? 'loading…' : aggregated.length.toLocaleString()}
          hint="Sorted by volume"
        />
        <StatCard
          label="Total volume"
          value={loading ? 'loading…' : formatNumber(rollups.totalVol)}
          hint={`${rollups.totalTx.toLocaleString()} transactions`}
        />
        <StatCard
          label="Avg close"
          value={loading ? 'loading…' : rollups.avgClose.toFixed(2)}
          hint="Simple mean across tickers"
        />
        {rollups.best && (
          <StatCard
            label="Top mover"
            value={`${rollups.best.ticker} ${formatChange(rollups.best.changePct)}`}
            hint={`Vol ${formatNumber(rollups.best.volume)}`}
          />
        )}
        {rollups.worst && (
          <StatCard
            label="Lagging mover"
            value={`${rollups.worst.ticker} ${formatChange(rollups.worst.changePct)}`}
            hint={`Vol ${formatNumber(rollups.worst.volume)}`}
          />
        )}
      </section>

      <section
        style={{
          marginTop: '1.75rem',
          display: 'grid',
          gap: '1rem',
          gridTemplateColumns: '1.2fr 1fr',
        }}
      >
        <div
          style={{
            background: palette.panel,
            border: `1px solid ${palette.border}`,
            borderRadius: 16,
            padding: '1.1rem 1.2rem',
            boxShadow: '0 16px 36px rgba(0,0,0,0.32)',
          }}
        >
          <div
            style={{
              display: 'flex',
              flexWrap: 'wrap',
              alignItems: 'center',
              gap: '0.75rem',
              justifyContent: 'space-between',
            }}
          >
            <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.6rem', alignItems: 'center' }}>
              <div style={{ color: palette.muted, fontSize: '0.9rem' }}>Ticker</div>
              <select
                value={selected ?? ''}
                onChange={(e) => setSelected(e.target.value || null)}
                style={{
                  background: '#111827',
                  color: '#e5e7eb',
                  borderRadius: 12,
                  padding: '0.48rem 0.65rem',
                  border: `1px solid ${palette.border}`,
                  minWidth: 140,
                  boxShadow: '0 8px 24px rgba(0,0,0,0.25) inset',
                }}
              >
                {filtered.map((row) => (
                  <option key={row.ticker} value={row.ticker}>
                    {row.ticker}
                  </option>
                ))}
              </select>
              <input
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder="Search tickers"
                style={{
                  background: '#0b1220',
                  color: palette.text,
                  borderRadius: 12,
                  padding: '0.48rem 0.65rem',
                  border: `1px solid ${palette.border}`,
                  minWidth: 180,
                }}
              />
            </div>
            {selectedAgg && (
              <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.55rem', alignItems: 'center' }}>
                <Chip tone={selectedAgg.change >= 0 ? 'up' : 'down'}>
                  {formatChange(selectedAgg.changePct)}
                </Chip>
                <StatCard label="Open" value={selectedAgg.open.toFixed(2)} />
                <StatCard label="Close" value={selectedAgg.close.toFixed(2)} />
                <StatCard label="High" value={selectedAgg.high.toFixed(2)} />
                <StatCard label="Low" value={selectedAgg.low.toFixed(2)} />
              </div>
            )}
          </div>

          <div style={{ marginTop: '1rem' }}>
            {error && <p style={{ color: palette.down }}>{error}</p>}
            {!error && loading && <p style={{ color: palette.muted }}>Loading CSV…</p>}
            {!loading && !selected && <p style={{ color: palette.muted }}>Select a ticker to view.</p>}
            {!loading && selected && <CandleChart rows={selectedBars} />}
          </div>
        </div>

        <div
          style={{
            background: palette.panel,
            border: `1px solid ${palette.border}`,
            borderRadius: 16,
            padding: '1rem 1.15rem',
            boxShadow: '0 16px 36px rgba(0,0,0,0.32)',
            minWidth: 340,
          }}
        >
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline', gap: '0.5rem' }}>
            <div>
              <h2 style={{ margin: 0, fontSize: '1.15rem', color: palette.text }}>Market movers</h2>
              <div style={{ color: palette.muted, fontSize: '0.9rem' }}>
                Ranked by volume · showing {Math.min(filtered.length, 24)} of {aggregated.length}
              </div>
            </div>
            <Chip>CSV driven</Chip>
          </div>
          <div style={{ overflowX: 'auto', marginTop: '0.8rem' }}>
            <table style={{ width: '100%', borderCollapse: 'collapse', fontSize: '0.95rem' }}>
              <thead>
                <tr style={{ color: palette.muted, textAlign: 'left' }}>
                  <th style={{ padding: '0.45rem 0.5rem' }}>Ticker</th>
                  <th style={{ padding: '0.45rem 0.5rem' }}>O</th>
                  <th style={{ padding: '0.45rem 0.5rem' }}>C</th>
                  <th style={{ padding: '0.45rem 0.5rem' }}>H</th>
                  <th style={{ padding: '0.45rem 0.5rem' }}>L</th>
                  <th style={{ padding: '0.45rem 0.5rem' }}>Δ%</th>
                  <th style={{ padding: '0.45rem 0.5rem' }}>Vol</th>
                  <th style={{ padding: '0.45rem 0.5rem' }}>Txns</th>
                  <th style={{ padding: '0.45rem 0.5rem' }}>Rows</th>
                </tr>
              </thead>
              <tbody>
                {filtered.slice(0, 24).map((row, idx) => (
                  <tr
                    key={row.ticker}
                    style={{
                      background: idx % 2 === 0 ? palette.card : 'transparent',
                      color: palette.text,
                    }}
                    onClick={() => setSelected(row.ticker)}
                  >
                    <td style={{ padding: '0.5rem 0.5rem', fontWeight: 600 }}>
                      {row.ticker}
                      {selected === row.ticker ? (
                        <span style={{ marginLeft: 6, color: palette.accent, fontSize: 12 }}>●</span>
                      ) : null}
                    </td>
                    <td style={{ padding: '0.5rem 0.5rem' }}>{row.open.toFixed(2)}</td>
                    <td style={{ padding: '0.5rem 0.5rem' }}>{row.close.toFixed(2)}</td>
                    <td style={{ padding: '0.5rem 0.5rem' }}>{row.high.toFixed(2)}</td>
                    <td style={{ padding: '0.5rem 0.5rem' }}>{row.low.toFixed(2)}</td>
                    <td
                      style={{
                        padding: '0.5rem 0.5rem',
                        color: row.change >= 0 ? palette.up : palette.down,
                        fontWeight: 600,
                      }}
                    >
                      {formatChange(row.changePct)}
                    </td>
                    <td style={{ padding: '0.5rem 0.5rem' }}>{formatNumber(row.volume)}</td>
                    <td style={{ padding: '0.5rem 0.5rem' }}>{row.transactions.toLocaleString()}</td>
                    <td style={{ padding: '0.5rem 0.5rem' }}>{row.rows}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </section>
    </main>
  );
}

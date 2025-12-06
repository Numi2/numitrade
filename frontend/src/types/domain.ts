// Shared domain types extracted from the legacy App.tsx for reuse in new UIs.

export type Market = {
  optionId: string;
  symbol: string;
  expiry: number;
  strike: number;
  isCall: boolean;
  underlying: string;
  mark?: number;
  bid?: number;
  ask?: number;
  last?: number;
  iv?: number;
  volume24h?: number;
  openInterest?: number;
};

export type DepthRow = { price: number; size: number };
export type Orderbook = { bids: DepthRow[]; asks: DepthRow[]; seq?: number; ts?: number };
export type Trade = { px: number; sz: number; side: 'buy' | 'sell'; ts: number };
export type Ticker = {
  last?: number;
  mark?: number;
  bid?: number;
  ask?: number;
  change24h?: number;
  volume24h?: number;
  openInterest?: number;
  iv?: number;
  underlying?: number;
};

export type BackendAccount = {
  equity?: number;
  freeCollateral?: number;
  marginUsed?: number;
  maintenanceMargin?: number;
  leverage?: number;
};

export type Position = {
  optionId: string;
  size: number;
  avgPrice?: number;
  pnl?: number;
  mark?: number;
  side?: 'long' | 'short';
  delta?: number;
  gamma?: number;
  vega?: number;
  theta?: number;
  iv?: number;
  realizedPnl?: number;
  unrealizedPnl?: number;
};

export type Order = {
  id: string;
  optionId: string;
  side: 'buy' | 'sell';
  price: number;
  size: number;
  filled: number;
  status: string;
  tif?: string;
  createdAt?: string;
};

export type Fill = {
  id: string;
  orderId?: string;
  optionId: string;
  side: 'buy' | 'sell';
  price: number;
  size: number;
  ts?: string;
};

export type BacktestMetrics = {
  total_return: number;
  annualized_return: number;
  max_drawdown: number;
  max_drawdown_duration: number;
  volatility: number;
  sharpe_like: number;
  risk_free_rate: number;
  win_rate: number;
  avg_win: number;
  avg_loss: number;
  payoff: number;
  exposure: number;
  time_in_market: number;
  max_leverage: number;
  pnl_per_instrument: Record<string, number>;
};

export type BacktestPoint = { ts_ns: number; equity: number };
export type BacktestReturnPoint = { ts_ns: number; return_pct: number };
export type BacktestDrawdownPoint = { ts_ns: number; equity: number; drawdown_pct: number };

export type MassiveStatus = 'idle' | 'connecting' | 'auth' | 'open' | 'closed' | 'error';
export type MassiveAgg = { sym: string; o: number; h: number; l: number; c: number; v: number; s?: number; e?: number };

export type BacktestResult = {
  id: string;
  version: string;
  trades: { symbol: string; side: 'Bid' | 'Ask'; qty: number; price: number; ts_ns: number }[];
  equity_curve: BacktestPoint[];
  return_series: BacktestReturnPoint[];
  drawdowns: BacktestDrawdownPoint[];
  leverage: { ts_ns: number; gross_exposure: number; leverage: number }[];
  metrics: BacktestMetrics;
  data_snapshot: any[];
  pnl_per_instrument: Record<string, number>;
  rng_seed?: number;
  engine_version: string;
};

export type BacktestStatus = 'idle' | 'queued' | 'running' | 'completed' | 'failed';

export type ApiKeyRecord = { id: string; label?: string; createdAt?: string };

export type AccountView = {
  walletUsdc?: bigint;
  collateral?: bigint;
  equity?: bigint;
  initMargin?: bigint;
  maintMargin?: bigint;
  healthy?: boolean;
};

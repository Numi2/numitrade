import { useEffect, useMemo, useRef, useState } from 'react';
import type { ReactNode } from 'react';
import {
  type Address,
  type Chain,
  type PublicClient,
  type WalletClient,
  createPublicClient,
  createWalletClient,
  custom,
  formatUnits,
  http,
  parseUnits,
} from 'viem';
import { arbitrum, base, mainnet, optimism, sepolia } from 'viem/chains';
import './App.css';

declare global {
  interface Window {
    ethereum?: unknown;
  }
}

type Market = {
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

type DepthRow = { price: number; size: number };
type Orderbook = { bids: DepthRow[]; asks: DepthRow[]; seq?: number; ts?: number };
type Trade = { px: number; sz: number; side: 'buy' | 'sell'; ts: number };
type Ticker = {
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

type BackendAccount = {
  equity?: number;
  freeCollateral?: number;
  marginUsed?: number;
  maintenanceMargin?: number;
  leverage?: number;
};

type Position = {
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

type Order = {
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

type Fill = {
  id: string;
  orderId?: string;
  optionId: string;
  side: 'buy' | 'sell';
  price: number;
  size: number;
  ts?: string;
};

// Backtesting result surface
type BacktestMetrics = {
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

type BacktestPoint = { ts_ns: number; equity: number };
type BacktestReturnPoint = { ts_ns: number; return_pct: number };
type BacktestDrawdownPoint = { ts_ns: number; equity: number; drawdown_pct: number };

type BacktestResult = {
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

type BacktestStatus = 'idle' | 'queued' | 'running' | 'completed' | 'failed';

type ApiKeyRecord = { id: string; label?: string; createdAt?: string };

type AccountView = {
  walletUsdc?: bigint;
  collateral?: bigint;
  equity?: bigint;
  initMargin?: bigint;
  maintMargin?: bigint;
  healthy?: boolean;
};

const USDC_DECIMALS = 6;
const STRIKE_DECIMALS = 8;
const chains: Chain[] = [arbitrum, base, optimism, mainnet, sepolia];

const marginEngineAbi = [
  { type: 'function', name: 'deposit', stateMutability: 'nonpayable', inputs: [{ name: 'amount', type: 'uint256' }], outputs: [] },
  { type: 'function', name: 'withdraw', stateMutability: 'nonpayable', inputs: [{ name: 'amount', type: 'uint256' }], outputs: [] },
  {
    type: 'function',
    name: 'writeOptions',
    stateMutability: 'nonpayable',
    inputs: [
      { name: 'optionId', type: 'uint256' },
      { name: 'amount', type: 'uint256' },
      { name: 'to', type: 'address' },
    ],
    outputs: [],
  },
  { type: 'function', name: 'burnToCloseShort', stateMutability: 'nonpayable', inputs: [{ name: 'optionId', type: 'uint256' }, { name: 'amount', type: 'uint256' }], outputs: [] },
  { type: 'function', name: 'settleExpiredSeries', stateMutability: 'nonpayable', inputs: [{ name: 'optionId', type: 'uint256' }], outputs: [] },
  { type: 'function', name: 'redeem', stateMutability: 'nonpayable', inputs: [{ name: 'optionId', type: 'uint256' }, { name: 'amount', type: 'uint256' }], outputs: [] },
  { type: 'function', name: 'liquidate', stateMutability: 'nonpayable', inputs: [{ name: 'user', type: 'address' }], outputs: [] },
  { type: 'function', name: 'getAccountEquity', stateMutability: 'view', inputs: [{ name: 'user', type: 'address' }], outputs: [{ name: 'equity', type: 'int256' }] },
  { type: 'function', name: 'getAccountMarginRequirement', stateMutability: 'view', inputs: [{ name: 'user', type: 'address' }, { name: 'initial', type: 'bool' }], outputs: [{ type: 'uint256' }] },
  { type: 'function', name: 'isAccountHealthy', stateMutability: 'view', inputs: [{ name: 'user', type: 'address' }], outputs: [{ type: 'bool' }] },
  { type: 'function', name: 'accounts', stateMutability: 'view', inputs: [{ name: 'user', type: 'address' }], outputs: [{ name: 'collateral', type: 'uint256' }] },
] as const;

const oracleManagerAbi = [
  { type: 'function', name: 'getPrice', stateMutability: 'view', inputs: [{ name: 'underlying', type: 'bytes32' }], outputs: [{ type: 'uint256' }, { type: 'uint256' }] },
  { type: 'function', name: 'getPriceStrict', stateMutability: 'view', inputs: [{ name: 'underlying', type: 'bytes32' }], outputs: [{ type: 'uint256' }] },
] as const;

const erc20Abi = [
  { type: 'function', name: 'balanceOf', stateMutability: 'view', inputs: [{ name: 'owner', type: 'address' }], outputs: [{ type: 'uint256' }] },
  { type: 'function', name: 'allowance', stateMutability: 'view', inputs: [{ name: 'owner', type: 'address' }, { name: 'spender', type: 'address' }], outputs: [{ type: 'uint256' }] },
  { type: 'function', name: 'approve', stateMutability: 'nonpayable', inputs: [{ name: 'spender', type: 'address' }, { name: 'amount', type: 'uint256' }], outputs: [{ type: 'bool' }] },
] as const;

const IDX_SEQ = 0;
const IDX_TS = 2;

function App() {
  const [chain, setChain] = useState<Chain>(arbitrum);
  const [rpcUrl, setRpcUrl] = useState<string>(() => import.meta.env.VITE_RPC_URL ?? arbitrum.rpcUrls.default.http[0] ?? '');
  const [apiBase, setApiBase] = useState<string>(() => (import.meta.env.VITE_API_URL as string | undefined) ?? 'http://localhost:8080');
  const [wsBase, setWsBase] = useState<string>(() => (import.meta.env.VITE_WS_URL as string | undefined) ?? apiBase.replace(/^http/, 'ws') + '/ws');
  const [publicClient, setPublicClient] = useState<PublicClient | null>(null);
  const [walletClient, setWalletClient] = useState<WalletClient | null>(null);
  const [account, setAccount] = useState<Address | null>(null);
  const [blockNumber, setBlockNumber] = useState<bigint | null>(null);
  const [status, setStatus] = useState<string>('');
  const [events, setEvents] = useState<string[]>([]);
  const [wsStatus, setWsStatus] = useState<'idle' | 'connecting' | 'open' | 'closed'>('idle');
  const wsRef = useRef<WebSocket | null>(null);

  const [contracts, setContracts] = useState({
    collateral: (import.meta.env.VITE_USDC as string | undefined) ?? '',
    marginEngine: (import.meta.env.VITE_MARGIN_ENGINE as string | undefined) ?? '',
    registry: (import.meta.env.VITE_PRODUCT_REGISTRY as string | undefined) ?? '',
    oracle: (import.meta.env.VITE_ORACLE_MANAGER as string | undefined) ?? '',
  });

  const [accountView, setAccountView] = useState<AccountView>({});
  const [backendAccount, setBackendAccount] = useState<BackendAccount>({});
  const [positions, setPositions] = useState<Position[]>([]);
  const [openOrders, setOpenOrders] = useState<Order[]>([]);
  const [fills, setFills] = useState<Fill[]>([]);
  const [markets, setMarkets] = useState<Market[]>([]);
  const [selectedMarketId, setSelectedMarketId] = useState<string | null>(null);
  const [orderbook, setOrderbook] = useState<Orderbook>({ bids: [], asks: [] });
  const [tape, setTape] = useState<Trade[]>([]);
  const [ticker, setTicker] = useState<Ticker>({});
  const [fundingInfo, setFundingInfo] = useState<{ rateBps?: number; nextTs?: number; history?: { ts: number; rateBps: number }[] }>({});

  const [orderForm, setOrderForm] = useState({ side: 'buy' as 'buy' | 'sell', size: '1', price: '', orderType: 'limit', tif: 'GTC', reduceOnly: false });
  const [cashAmount, setCashAmount] = useState('1000');
  const [allowance, setAllowance] = useState<bigint>(0n);
  const [apiKey, setApiKey] = useState<string>(() => localStorage.getItem('numitrade_api_key') ?? '');
  const [apiSecret, setApiSecret] = useState<string>(() => localStorage.getItem('numitrade_api_secret') ?? '');
  const [apiKeys, setApiKeys] = useState<ApiKeyRecord[]>([]);
  const bookWorkerRef = useRef<Worker | null>(null);
  const bookBuffersRef = useRef<{ control: Int32Array; bids: Int32Array; asks: Int32Array; levels: number } | null>(null);
  const [bookPath, setBookPath] = useState<'worker' | 'direct'>('direct');
  const [workerEnabled, setWorkerEnabled] = useState(true);

  const [targetUser, setTargetUser] = useState('');
  const [oraclePrice, setOraclePrice] = useState<{ price?: bigint; ts?: bigint }>({});
  const [uiError, setUiError] = useState<string>('');

  const [backtestForm, setBacktestForm] = useState({
    symbol: 'AAPL',
    start: new Date(Date.now() - 7 * 24 * 3600 * 1000).toISOString().slice(0, 10),
    end: new Date().toISOString().slice(0, 10),
    dataMode: 'bars',
    initialCapital: '100000',
    feeBps: '0',
    fixedFee: '0',
    slippageTicks: '0',
    seed: '42',
    tickSize: '1',
    qtyStep: '1',
    imBps: '500',
    mmBps: '500',
    strategyId: 'demo',
    strategyVersion: '1.0',
  });
  const [backtestJobId, setBacktestJobId] = useState<string | null>(null);
  const [backtestStatus, setBacktestStatus] = useState<BacktestStatus>('idle');
  const [backtestResult, setBacktestResult] = useState<BacktestResult | null>(null);
  const [backtestError, setBacktestError] = useState<string>('');
  const backtestPollRef = useRef<number | null>(null);
  const [backtestInstrumentFilter, setBacktestInstrumentFilter] = useState<string>('');
  const [backtestTradeSort, setBacktestTradeSort] = useState<'ts' | 'pnl'>('ts');

  // clients
  useEffect(() => {
    if (!rpcUrl) return;
    setPublicClient(createPublicClient({ chain, transport: http(rpcUrl) }));
  }, [chain, rpcUrl]);

  useEffect(() => {
    const stored = localStorage.getItem('numitrade_last_market');
    if (stored) setSelectedMarketId(stored);
  }, []);

  useEffect(() => {
    if (!publicClient) return;
    const pull = async () => {
      try {
        const bn = await publicClient.getBlockNumber();
        setBlockNumber(bn);
      } catch (err) {
        setStatus((err as Error).message);
      }
    };
    pull();
    const id = setInterval(pull, 12000);
    return () => clearInterval(id);
  }, [publicClient]);

  useEffect(() => {
    if (bookWorkerRef.current) return;
    try {
      const worker = new Worker(new URL('./worker/bookWorker.ts', import.meta.url), { type: 'module' });
      bookWorkerRef.current = worker;
      worker.onmessage = (evt: MessageEvent<any>) => {
        const data = evt.data;
        if (data.kind === 'ready') {
          const control = new Int32Array(data.controlBuf);
          const bids = new Int32Array(data.bidsBuf);
          const asks = new Int32Array(data.asksBuf);
          bookBuffersRef.current = { control, bids, asks, levels: data.levels };
          setBookPath('worker');
        } else if (data.kind === 'book') {
          readBookFromBuffers();
        }
      };
      worker.onerror = (err) => {
        console.error('book worker failed', err);
        setBookPath('direct');
        setWorkerEnabled(false);
      };
    } catch (err) {
      console.error('worker init failed', err);
      setBookPath('direct');
      setWorkerEnabled(false);
    }
  }, []);

  useEffect(() => {
    if (!bookWorkerRef.current || !selectedMarketId || !workerEnabled) return;
    const url = `${wsBase.replace(/\/$/, '')}?channels=book.${selectedMarketId}`;
    bookWorkerRef.current.postMessage({ kind: 'start', url, levels: 20 });
  }, [selectedMarketId, wsBase, workerEnabled]);

  const pushEvent = (msg: string) => setEvents((prev) => [msg, ...prev].slice(0, 80));
  const pushError = (msg: string) => {
    setUiError(msg);
    pushEvent(msg);
  };

  const authHeaders = useMemo(() => {
    const headers: Record<string, string> = { 'Content-Type': 'application/json' };
    if (apiKey) headers['X-API-KEY'] = apiKey;
    if (apiSecret) headers['X-API-SECRET'] = apiSecret;
    if (apiKey && !apiSecret) headers.Authorization = `Bearer ${apiKey}`;
    return headers;
  }, [apiKey, apiSecret]);

  const connect = async () => {
    const provider = window.ethereum as any;
    if (!provider) {
      setStatus('No injected wallet found');
      return;
    }
    const wc = createWalletClient({ chain, transport: custom(provider) });
    const [addr] = await wc.requestAddresses();
    setWalletClient(wc);
    setAccount(addr as Address);
    setStatus(`Connected ${addr}`);
    setEvents((prev) => [`wallet connected ${addr}`, ...prev].slice(0, 40));
  };

  const refreshAllowances = async () => {
    if (!publicClient || !account || !contracts.collateral || !contracts.marginEngine) return;
    try {
      const next = await publicClient.readContract({
        address: contracts.collateral as Address,
        abi: erc20Abi,
        functionName: 'allowance',
        args: [account, contracts.marginEngine as Address],
      });
      setAllowance(next as bigint);
    } catch (err) {
      pushEvent(`allowance read failed: ${(err as Error).message}`);
    }
  };

  const refreshAccount = async () => {
    if (!publicClient || !account || !contracts.marginEngine || !contracts.collateral) return;
    const next: AccountView = {};
    try {
      next.walletUsdc = (await publicClient.readContract({
        address: contracts.collateral as Address,
        abi: erc20Abi,
        functionName: 'balanceOf',
        args: [account],
      })) as bigint;
    } catch (err) {
      pushEvent(`wallet balance error: ${(err as Error).message}`);
    }
    try {
      next.collateral = (await publicClient.readContract({
        address: contracts.marginEngine as Address,
        abi: marginEngineAbi,
        functionName: 'accounts',
        args: [account],
      })) as bigint;
    } catch {
      // tolerate hidden mapping
    }
    try {
      next.equity = (await publicClient.readContract({
        address: contracts.marginEngine as Address,
        abi: marginEngineAbi,
        functionName: 'getAccountEquity',
        args: [account],
      })) as bigint;
    } catch (err) {
      pushEvent(`equity error: ${(err as Error).message}`);
    }
    try {
      next.initMargin = (await publicClient.readContract({
        address: contracts.marginEngine as Address,
        abi: marginEngineAbi,
        functionName: 'getAccountMarginRequirement',
        args: [account, true],
      })) as bigint;
      next.maintMargin = (await publicClient.readContract({
        address: contracts.marginEngine as Address,
        abi: marginEngineAbi,
        functionName: 'getAccountMarginRequirement',
        args: [account, false],
      })) as bigint;
    } catch (err) {
      pushEvent(`margin read error: ${(err as Error).message}`);
    }
    try {
      next.healthy = (await publicClient.readContract({
        address: contracts.marginEngine as Address,
        abi: marginEngineAbi,
        functionName: 'isAccountHealthy',
        args: [account],
      })) as boolean;
    } catch {
      // ignore
    }
    setAccountView(next);
    refreshAllowances();
  };

  useEffect(() => {
    refreshAccount();
  }, [publicClient, account, contracts.marginEngine, contracts.collateral]);

  useEffect(() => {
    localStorage.setItem('numitrade_api_key', apiKey);
  }, [apiKey]);
  useEffect(() => {
    localStorage.setItem('numitrade_api_secret', apiSecret);
  }, [apiSecret]);

  const approveUsdc = async () => {
    if (!walletClient || !account) return;
    const amt = parseUnits('100000000', USDC_DECIMALS);
    await walletClient.writeContract({
      chain,
      address: contracts.collateral as Address,
      abi: erc20Abi,
      functionName: 'approve',
      args: [contracts.marginEngine as Address, amt],
      account,
    });
    pushEvent('Approval submitted');
    refreshAllowances();
  };

  const deposit = async () => {
    if (!walletClient || !account || !cashAmount) return;
    const amt = parseUnits(cashAmount, USDC_DECIMALS);
    await walletClient.writeContract({
      chain,
      address: contracts.marginEngine as Address,
      abi: marginEngineAbi,
      functionName: 'deposit',
      args: [amt],
      account,
    });
    pushEvent(`Deposited ${cashAmount} USDC`);
    refreshAccount();
  };

  const withdraw = async () => {
    if (!walletClient || !account || !cashAmount) return;
    const amt = parseUnits(cashAmount, USDC_DECIMALS);
    await walletClient.writeContract({
      chain,
      address: contracts.marginEngine as Address,
      abi: marginEngineAbi,
      functionName: 'withdraw',
      args: [amt],
      account,
    });
    pushEvent(`Withdrawal ${cashAmount} USDC`);
    refreshAccount();
  };

  const redeem = async (optionId: bigint, amount: bigint) => {
    if (!walletClient || !account) return;
    await walletClient.writeContract({
      chain,
      address: contracts.marginEngine as Address,
      abi: marginEngineAbi,
      functionName: 'redeem',
      args: [optionId, amount],
      account,
    });
    pushEvent(`Redeem ${amount} optionId ${optionId}`);
    refreshAccount();
  };

  const liquidateUser = async () => {
    if (!walletClient || !account || !targetUser) return;
    try {
      await walletClient.writeContract({
        chain,
        address: contracts.marginEngine as Address,
        abi: marginEngineAbi,
        functionName: 'liquidate',
        args: [targetUser as Address],
        account,
      });
      pushEvent(`Liquidation submitted for ${targetUser}`);
    } catch (err) {
      pushEvent(`liquidation failed ${(err as Error).message}`);
    }
  };

  const queryOracle = async (underlying: string) => {
    if (!publicClient || !underlying) return;
    try {
      const res = (await publicClient.readContract({
        address: contracts.oracle as Address,
        abi: oracleManagerAbi,
        functionName: 'getPrice',
        args: [underlying as `0x${string}`],
      })) as [bigint, bigint];
      setOraclePrice({ price: res[0], ts: res[1] });
      pushEvent(`Oracle price ${formatUnits(res[0], STRIKE_DECIMALS)}`);
    } catch (err) {
      pushEvent(`oracle error: ${(err as Error).message}`);
    }
  };

  const mapErrorCode = (code?: string, fallback?: string) => {
    const mapping: Record<string, string> = {
      ORDER_REJECTED_REDUCE_ONLY_WOULD_INCREASE_POSITION: 'Reduce-only order would increase exposure',
      RISK_REDUCE_ONLY_WOULD_INCREASE: 'Reduce-only order would increase exposure',
      RISK_REDUCE_ONLY_FLAT: 'Reduce-only orders require an existing position',
      ReduceOnly: 'Reduce-only order would increase exposure',
      RISK_TICK_SIZE: 'Price does not align with tick size',
      RISK_QTY_STEP: 'Quantity does not align with step size',
      RISK_PRICE_BAND: 'Price outside allowed band',
      RISK_NOTIONAL_LIMIT: 'Order exceeds max notional',
      RISK_POSITION_LIMIT: 'Order exceeds max position size',
      RISK_INSUFFICIENT_MARGIN: 'Insufficient margin',
      RISK_SERIES_EXPIRED: 'Series expired',
      RISK_UNKNOWN_INSTRUMENT: 'Unknown instrument',
      InvalidPrice: 'Invalid or guarded price',
      PriceGuard: 'Price outside guard band',
      InvalidQty: 'Invalid size',
      PersistenceFailed: 'Backend temporarily unavailable',
    };
    if (code && mapping[code]) return mapping[code];
    return fallback ?? 'Request failed';
  };

  const fetchJson = async <T,>(path: string, init?: RequestInit): Promise<T | null> => {
    const url = path.startsWith('http') ? path : `${apiBase.replace(/\/$/, '')}${path}`;
    try {
      const res = await fetch(url, { ...init, headers: { ...authHeaders, ...(init?.headers ?? {}) } });
      if (!res.ok) {
        let msg = `${res.status} ${res.statusText}`;
        try {
          const body = await res.json();
          if (body?.error_code || body?.error) {
            msg = mapErrorCode(body.error_code, body.error);
          }
        } catch {
          // ignore parse failure
        }
        throw new Error(msg);
      }
      return (await res.json()) as T;
    } catch (err) {
      pushError(`api error ${path}: ${(err as Error).message}`);
      return null;
    }
  };

  const scheduleBacktestPoll = (id: string) => {
    if (backtestPollRef.current) {
      window.clearTimeout(backtestPollRef.current);
    }
    backtestPollRef.current = window.setTimeout(() => pollBacktestStatus(id), 800);
  };

  const pollBacktestStatus = async (id: string) => {
    const statusRes = await fetchJson<{ id: string; status: string; summary?: BacktestMetrics; error?: string }>(
      `/v1/backtests/${id}`,
    );
    if (!statusRes) return;
    const normalized = statusRes.status.toLowerCase() as BacktestStatus;
    setBacktestStatus(normalized);
    if (statusRes.summary && !backtestResult) {
      setBacktestResult((prev) =>
        prev
          ? { ...prev, metrics: statusRes.summary as BacktestMetrics }
          : {
              id: id,
              version: '',
              trades: [],
              equity_curve: [],
              return_series: [],
              drawdowns: [],
              leverage: [],
              metrics: statusRes.summary as BacktestMetrics,
              data_snapshot: [],
              pnl_per_instrument: {},
              engine_version: '',
            },
      );
    }
    if (statusRes.error) {
      setBacktestError(statusRes.error);
    }
    if (statusRes.status === 'Completed') {
      await loadBacktestResult(id);
      return;
    }
    if (statusRes.status === 'Failed') {
      setBacktestError(statusRes.error ?? 'Backtest failed');
      return;
    }
    scheduleBacktestPoll(id);
  };

  const loadBacktestResult = async (id: string) => {
    const res = await fetchJson<{ results: BacktestResult[]; rng_seed?: number; engine_version: string }>(
      `/v1/backtests/${id}/results`,
    );
    if (!res) return;
    if (Array.isArray(res.results) && res.results.length) {
      setBacktestResult(res.results[0]);
    }
    setBacktestStatus('completed');
  };

  const submitBacktest = async () => {
    setBacktestError('');
    setBacktestResult(null);
    if (!backtestForm.symbol || !backtestForm.start || !backtestForm.end) {
      setBacktestError('Symbol and date range are required');
      return;
    }
    const startTs = Math.floor(Date.parse(backtestForm.start) / 1000);
    const endTs = Math.floor(Date.parse(backtestForm.end) / 1000);
    if (!Number.isFinite(startTs) || !Number.isFinite(endTs) || endTs <= startTs) {
      setBacktestError('End date must be after start date');
      return;
    }
    const payload: any = {
      strategies: [{ id: backtestForm.strategyId, version: backtestForm.strategyVersion, params: {} }],
      universe: [
        {
          symbol: backtestForm.symbol,
          tick_size: Number(backtestForm.tickSize) || 1,
          qty_step: Number(backtestForm.qtyStep) || 1,
          im_bps: Number(backtestForm.imBps) || 500,
          mm_bps: Number(backtestForm.mmBps) || 500,
          funding_interval_secs: 3600,
          funding_bps: 0,
        },
      ],
      start: startTs,
      end: endTs,
      data_mode: backtestForm.dataMode,
      initial_capital: Number(backtestForm.initialCapital) || 100_000,
      fee_bps: backtestForm.feeBps ? Number(backtestForm.feeBps) : undefined,
      fixed_fee: backtestForm.fixedFee ? Number(backtestForm.fixedFee) : undefined,
      slippage_ticks: backtestForm.slippageTicks ? Number(backtestForm.slippageTicks) : undefined,
      rng_seed: backtestForm.seed ? Number(backtestForm.seed) : undefined,
    };
    setBacktestStatus('queued');
    const submit = await fetchJson<{ backtest_id: string }>('/v1/backtests', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
    if (!submit?.backtest_id) {
      setBacktestStatus('failed');
      setBacktestError('Submit failed');
      return;
    }
    setBacktestJobId(submit.backtest_id);
    setBacktestStatus('queued');
    scheduleBacktestPoll(submit.backtest_id);
  };

  const readBookFromBuffers = () => {
    const buffers = bookBuffersRef.current;
    if (!buffers) return;
    const { bids, asks, levels, control } = buffers;
    const toRows = (arr: Int32Array, desc: boolean): DepthRow[] => {
      const out: DepthRow[] = [];
      for (let i = 0; i < levels; i++) {
        const price = arr[i * 2];
        const qty = arr[i * 2 + 1];
        if (price === 0 || qty === 0) continue;
        out.push({ price, size: qty });
      }
      return desc ? out.sort((a, b) => b.price - a.price) : out.sort((a, b) => a.price - b.price);
    };
    setOrderbook({
      bids: toRows(bids, true),
      asks: toRows(asks, false),
      seq: control[IDX_SEQ],
      ts: control[IDX_TS],
    });
  };

  const loadMarkets = async () => {
    const data = await fetchJson<Market[]>('/v1/markets');
    if (data) {
      setMarkets(data);
      if (!selectedMarketId && data.length) {
        setSelectedMarketId(data[0].optionId);
        localStorage.setItem('numitrade_last_market', data[0].optionId);
      }
    }
  };

  const loadOrderbook = async (optionId: string) => {
    const data = await fetchJson<Orderbook>(`/v1/orderbook?optionId=${optionId}`);
    if (data) setOrderbook({ ...data, bids: data.bids ?? [], asks: data.asks ?? [] });
  };

  const loadTape = async (optionId: string) => {
    const data = await fetchJson<Trade[]>(`/v1/trades?optionId=${optionId}`);
    if (data) setTape(data.slice(-80));
  };

  const loadAccountBackend = async () => {
    const overview = (await fetchJson<any>('/v1/account/overview')) ?? (await fetchJson<any>('/v1/account'));
    if (overview) {
      setBackendAccount({
        equity: overview.equity ?? overview.nav,
        freeCollateral: overview.freeCollateral ?? overview.free_collateral ?? overview.available,
        marginUsed: overview.marginUsed ?? overview.margin_used ?? overview.im,
        maintenanceMargin: overview.maintenanceMargin ?? overview.mm,
        leverage: overview.leverage,
      });
      if (overview.positions) setPositions(overview.positions as Position[]);
      if (overview.orders) setOpenOrders(overview.orders as Order[]);
      if (overview.fills) setFills(overview.fills as Fill[]);
    }
  };

  const loadOrders = async () => {
    const data = await fetchJson<Order[]>('/v1/orders');
    if (data) setOpenOrders(data);
  };

  const loadFills = async () => {
    const data = await fetchJson<Fill[]>('/v1/fills');
    if (data) setFills(data);
  };

  const loadPositions = async () => {
    const data = await fetchJson<Position[]>('/v1/account/positions');
    if (data) setPositions(data);
  };

  const loadFunding = async (optionId: string) => {
    const data = await fetchJson<{ rateBps: number; nextTs: string | number; history: [string, number][] }>(`/v1/funding?optionId=${optionId}`);
    if (data) {
      setFundingInfo({
        rateBps: data.rateBps,
        nextTs: typeof data.nextTs === 'string' ? Date.parse(data.nextTs) : Number(data.nextTs),
        history: (data.history ?? []).map((h) => ({ ts: Date.parse(h[0]), rateBps: h[1] })),
      });
    }
  };

  const placeOrder = async () => {
    const market = markets.find((m) => m.optionId === selectedMarketId);
    if (!market) return;
    const payload = {
      optionId: market.optionId,
      side: orderForm.side,
      size: Number(orderForm.size),
      price: orderForm.orderType === 'market' ? undefined : Number(orderForm.price),
      type: orderForm.orderType,
      tif: orderForm.tif,
      reduce_only: orderForm.reduceOnly,
    };
    const res = await fetchJson<any>('/v1/orders', { method: 'POST', body: JSON.stringify(payload) });
    if (res) {
      pushEvent(`order placed ${market.optionId} ${orderForm.side} x${orderForm.size}`);
      loadOrders();
      loadAccountBackend();
    }
  };

  const cancelOrder = async (id: string) => {
    const res = await fetchJson(`/v1/orders/${id}`, { method: 'DELETE' });
    if (res !== null) {
      pushEvent(`cancelled ${id}`);
      loadOrders();
    }
  };

  const cancelAll = async (optionId?: string) => {
    const qs = optionId ? `?optionId=${optionId}` : '';
    const res = await fetchJson(`/v1/orders/cancel-all${qs}`, { method: 'POST' });
    if (res !== null) {
      pushEvent('cancel all submitted');
      loadOrders();
    }
  };

  const pullApiKeys = async () => {
    const data = await fetchJson<ApiKeyRecord[]>('/v1/account/api-keys');
    if (data) setApiKeys(data);
  };

  const createApiKey = async (label: string) => {
    const targetPath = apiKey ? '/v1/account/api-keys' : '/v1/auth/api-keys';
    const body = apiKey ? { label } : { wallet_address: account ?? '', label };
    const res = await fetchJson<{ apiKey: string; apiSecret: string }>(targetPath, { method: 'POST', body: JSON.stringify(body) });
    if (res) {
      setApiKey(res.apiKey);
      setApiSecret(res.apiSecret);
      pushEvent('API key created (secret shown once)');
      pullApiKeys();
    }
  };

  const deleteApiKey = async (id: string) => {
    const res = await fetchJson(`/v1/account/api-keys/${id}`, { method: 'DELETE' });
    if (res !== null) {
      pushEvent(`API key ${id} revoked`);
      pullApiKeys();
    }
  };

  // polling
  useEffect(() => {
    loadMarkets();
    const id = setInterval(loadMarkets, 20000);
    return () => clearInterval(id);
  }, [apiBase]);

  useEffect(() => {
    if (!selectedMarketId) return;
    loadOrderbook(selectedMarketId);
    loadTape(selectedMarketId);
    loadFunding(selectedMarketId);
  }, [selectedMarketId, apiBase]);

  useEffect(() => {
    loadAccountBackend();
    loadOrders();
    loadFills();
    loadPositions();
    const id = setInterval(() => {
      loadAccountBackend();
      loadOrders();
      loadPositions();
    }, 15000);
    return () => clearInterval(id);
  }, [apiBase, apiKey, apiSecret]);

  useEffect(() => {
    return () => {
      if (backtestPollRef.current) {
        clearTimeout(backtestPollRef.current);
      }
    };
  }, []);

  // websocket wiring
  useEffect(() => {
    if (!selectedMarketId) return;
    const channels = [
      `book.${selectedMarketId}`,
      `trades.${selectedMarketId}`,
      `ticker.${selectedMarketId}`,
      `index.${selectedMarketId}`,
      `funding.${selectedMarketId}`,
      'user.orders',
      'user.fills',
    ];
    const url = `${wsBase.replace(/\/$/, '')}?channels=${channels.join(',')}`;
    wsRef.current?.close();
    setWsStatus('connecting');
    try {
      const ws = new WebSocket(url);
      wsRef.current = ws;
      ws.onopen = () => setWsStatus('open');
      ws.onclose = () => setWsStatus('closed');
      ws.onerror = (ev) => pushError(`ws error ${String(ev)}`);
      ws.onmessage = (ev) => {
        try {
          const msg = JSON.parse(ev.data as string);
          const channel = msg.channel ?? msg.topic ?? msg.c;
          if (channel?.startsWith('book.')) {
            const ob = msg.data ?? msg.book ?? msg;
            if (bookPath === 'worker' && bookWorkerRef.current) {
              bookWorkerRef.current.postMessage({
                kind: 'book_json',
                bids: ob.bids ?? [],
                asks: ob.asks ?? [],
                seq: ob.seq ?? ob.sequence ?? 0,
                ts: ob.ts ?? ob.timestamp ?? Date.now(),
              });
              // Rendering will occur on the worker's `book` callback once buffers are updated.
            } else {
              setOrderbook({
                bids: ob.bids ?? [],
                asks: ob.asks ?? [],
                seq: ob.seq ?? ob.sequence,
                ts: ob.ts ?? ob.timestamp,
              });
            }
          } else if (channel?.startsWith('trades.')) {
            const trades: Trade[] = (msg.data ?? msg.trades ?? []).map((t: any) => ({
              px: Number(t.px ?? t.price ?? 0),
              sz: Number(t.sz ?? t.size ?? 0),
              side: (t.side ?? 'buy') as 'buy' | 'sell',
              ts: Number(t.ts ?? Date.now()),
            }));
            setTape((prev) => [...prev, ...trades].slice(-80));
          } else if (channel?.startsWith('ticker.')) {
            const t = msg.data ?? msg.ticker ?? msg;
            setTicker((prev) => ({
              ...prev,
              last: num(t.last ?? t.lp),
              mark: num(t.mark ?? t.mp),
              bid: num(t.bid),
              ask: num(t.ask),
              change24h: num(t.change24h ?? t.change),
              volume24h: num(t.volume24h ?? t.volume),
              openInterest: num(t.openInterest ?? t.oi),
              iv: num(t.iv),
              underlying: num(t.underlying ?? t.underlyingPx),
            }));
          } else if (channel?.startsWith('index.')) {
            const idx = msg.index ?? msg.data ?? msg;
            setTicker((prev) => ({
              ...prev,
              mark: num(idx.markPx ?? idx.indexPx ?? idx.mark),
            }));
          } else if (channel?.startsWith('funding.')) {
            const f = msg.funding ?? msg.data ?? msg;
            setFundingInfo((prev) => ({
              ...prev,
              rateBps: num(f.rateBps) ?? num(f.rate_bps),
              nextTs: f.nextTs ? Number(f.nextTs) : prev.nextTs,
            }));
          } else if (channel === 'user.orders') {
            setOpenOrders(msg.data ?? msg.orders ?? []);
          } else if (channel === 'user.fills') {
            setFills((prev) => [...prev, ...(msg.data ?? msg.fills ?? [])].slice(-120));
          }
        } catch (err) {
          pushError(`ws parse error ${(err as Error).message}`);
        }
      };
      return () => ws.close();
    } catch (err) {
      pushError(`ws create failed ${(err as Error).message}`);
      setWsStatus('closed');
    }
  }, [selectedMarketId, wsBase, apiKey, apiSecret, bookPath]);

  const healthBps = useMemo(() => {
    if (!accountView.equity || !accountView.maintMargin) return null;
    if (accountView.maintMargin === 0n) return null;
    const eq = Number(accountView.equity) / Number(accountView.maintMargin);
    return Math.round(eq * 100);
  }, [accountView.equity, accountView.maintMargin]);

  const selectedMarket = useMemo(() => markets.find((m) => m.optionId === selectedMarketId) ?? null, [markets, selectedMarketId]);

  const optionChain = useMemo(() => {
    const grouped: Record<string, Market[]> = {};
    markets.forEach((m) => {
      if (!grouped[m.symbol]) grouped[m.symbol] = [];
      grouped[m.symbol].push(m);
    });
    Object.values(grouped).forEach((rows) => rows.sort((a, b) => a.expiry - b.expiry || a.strike - b.strike));
    return grouped;
  }, [markets]);

  const marginUsage = useMemo(() => {
    if (!backendAccount.marginUsed || !backendAccount.freeCollateral) return null;
    const denom = backendAccount.marginUsed + backendAccount.freeCollateral;
    if (!denom) return null;
    return Math.round((backendAccount.marginUsed / denom) * 100);
  }, [backendAccount.marginUsed, backendAccount.freeCollateral]);

  const filteredBacktestTrades = useMemo(() => {
    if (!backtestResult) return [];
    let trades = backtestResult.trades.map((t) => ({
      ...t,
      pnl: (t.price ?? 0) * (t.qty ?? 0) * (t.side === 'Bid' ? 1 : -1),
    }));
    if (backtestInstrumentFilter.trim()) {
      trades = trades.filter((t) => t.symbol.toLowerCase().includes(backtestInstrumentFilter.toLowerCase()));
    }
    trades = trades.sort((a, b) => {
      if (backtestTradeSort === 'pnl') {
        return (b.pnl ?? 0) - (a.pnl ?? 0);
      }
      return (b.ts_ns ?? 0) - (a.ts_ns ?? 0);
    });
    return trades;
  }, [backtestResult, backtestInstrumentFilter, backtestTradeSort]);

  const selectMarket = (id: string) => {
    setSelectedMarketId(id);
    localStorage.setItem('numitrade_last_market', id);
  };

  return (
    <div className="page">
      <header className="hero">
        <div className="brand">
          <div className="logo">OPT</div>
          <div>
            <div className="brand-title">Numitrade Options Desk</div>
            <div className="brand-sub">On-chain clearing · backend bridged</div>
          </div>
        </div>
        <div className="chipRow">
          <span className="chip neutral">Chain {chain.name}</span>
          <span className="chip subtle">RPC {rpcUrl || 'set RPC'}</span>
          <span className={`chip ${account ? 'success' : 'warn'}`}>{account ? account.slice(0, 10) : 'Connect wallet'}</span>
          <span className="chip subtle">Block {blockNumber?.toString() ?? '—'}</span>
          <span className={`chip ${wsStatus === 'open' ? 'success' : 'warn'}`}>WS {wsStatus}</span>
        </div>
      </header>
      {uiError && <div className="alert warn">{uiError}</div>}

      <section className="stat-grid">
        <Stat label="Wallet USDC" value={displayAmount(accountView.walletUsdc, USDC_DECIMALS)} hint="wallet balance" />
        <Stat label="Collateral" value={displayAmount(accountView.collateral, USDC_DECIMALS)} hint="clearinghouse" />
        <Stat label="Backend equity" value={fmtUsd(backendAccount.equity)} hint="backend NAV" />
        <Stat label="Free collateral" value={fmtUsd(backendAccount.freeCollateral)} hint="backend" />
        <Stat label="Margin used" value={fmtUsd(backendAccount.marginUsed)} />
        <Stat label="Maint margin" value={fmtUsd(backendAccount.maintenanceMargin)} />
        <Stat label="Health" value={healthBps != null ? `${healthBps}%` : '—'} tone={accountView.healthy ? 'success' : 'warn'} />
        <Stat label="Leverage" value={backendAccount.leverage ? `${backendAccount.leverage.toFixed(2)}x` : '—'} />
      </section>

      <Section title="Connectivity & config">
        <div className="form-grid">
          <label>
            Chain
            <select value={chain.id} onChange={(e) => setChain(chains.find((c) => c.id === Number(e.target.value)) ?? chain)}>
              {chains.map((c) => (
                <option key={c.id} value={c.id}>
                  {c.name}
                </option>
              ))}
            </select>
          </label>
          <label>
            RPC URL
            <input value={rpcUrl} onChange={(e) => setRpcUrl(e.target.value)} placeholder="https://arb-mainnet..." />
          </label>
          <label>
            API base
            <input value={apiBase} onChange={(e) => setApiBase(e.target.value)} placeholder="http://localhost:8080" />
          </label>
          <label>
            WS base
            <input value={wsBase} onChange={(e) => setWsBase(e.target.value)} placeholder="ws://localhost:8080/ws" />
          </label>
          <label>
            Margin Engine
            <input value={contracts.marginEngine} onChange={(e) => setContracts((p) => ({ ...p, marginEngine: e.target.value }))} />
          </label>
          <label>
            Product Registry
            <input value={contracts.registry} onChange={(e) => setContracts((p) => ({ ...p, registry: e.target.value }))} />
          </label>
          <label>
            Oracle Manager
            <input value={contracts.oracle} onChange={(e) => setContracts((p) => ({ ...p, oracle: e.target.value }))} />
          </label>
          <label>
            USDC
            <input value={contracts.collateral} onChange={(e) => setContracts((p) => ({ ...p, collateral: e.target.value }))} />
          </label>
        </div>
        <div className="chipRow">
          <button onClick={connect} className="primary">
            {account ? 'Reconnect wallet' : 'Connect wallet'}
          </button>
          <button onClick={refreshAccount}>Refresh on-chain</button>
          <button onClick={loadAccountBackend}>Refresh backend</button>
          <span className="chip subtle">{status || 'ready'}</span>
        </div>
      </Section>

      <div className="layout">
        <div className="col">
          <Section title="Markets / chain">
            <div className="chipRow">
              <span className="chip subtle">Markets {markets.length}</span>
              <button onClick={loadMarkets}>Reload</button>
            </div>
            {Object.entries(optionChain).map(([sym, rows]) => (
              <div key={sym} className="watch-row">
                <div className="watch-left">
                  <div className="watch-symbol">{sym}</div>
                  <div className="muted small">Expiries {new Set(rows.map((r) => r.expiry)).size}</div>
                </div>
                <div className="watch-bars">
                  {rows.slice(0, 6).map((m) => (
                    <button key={m.optionId} onClick={() => selectMarket(m.optionId)} className={selectedMarketId === m.optionId ? 'primary' : ''}>
                      {fmtExpiry(m.expiry)} · {fmtStrike(m.strike)} {m.isCall ? 'C' : 'P'} · {fmtCountdown(m.expiry)}
                    </button>
                  ))}
                </div>
                <div className="watch-mid">
                  <span className="chip subtle">Bid {fmtPx(maybeNum(rows[0]?.bid))}</span>
                  <span className="chip subtle">Ask {fmtPx(maybeNum(rows[0]?.ask))}</span>
                </div>
              </div>
            ))}
            {!markets.length && <div className="muted small">No markets yet. Check API base.</div>}
          </Section>

          <Section title="Orderbook & tape">
            <div className="book">
              <div className="book-col">
                <div className="book-header">Bids</div>
                {orderbook.bids.slice(0, 14).map((b, idx) => (
                  <div key={idx} className="row bid">
                    <span>{fmtPx(b.price)}</span>
                    <span>{fmtSize(b.size)}</span>
                  </div>
                ))}
                {!orderbook.bids.length && <div className="muted small">No bids</div>}
              </div>
              <div className="book-col">
                <div className="book-header">Asks</div>
                {orderbook.asks.slice(0, 14).map((a, idx) => (
                  <div key={idx} className="row ask">
                    <span>{fmtPx(a.price)}</span>
                    <span>{fmtSize(a.size)}</span>
                  </div>
                ))}
                {!orderbook.asks.length && <div className="muted small">No asks</div>}
              </div>
            </div>
            <div className="chipRow">
              <span className="chip subtle">Last {fmtPx(ticker.last)}</span>
              <span className="chip subtle">Mark {fmtPx(ticker.mark)}</span>
              <span className="chip info">Bid {fmtPx(ticker.bid)}</span>
              <span className="chip warn">Ask {fmtPx(ticker.ask)}</span>
              <span className="chip subtle">IV {ticker.iv ? `${ticker.iv.toFixed(2)}%` : '—'}</span>
              <span className="chip subtle">24h Δ {ticker.change24h ? `${ticker.change24h.toFixed(2)}%` : '—'}</span>
              <span className="chip subtle">Vol24h {ticker.volume24h ?? '—'}</span>
              <span className="chip subtle">Funding {fundingInfo.rateBps ? `${fundingInfo.rateBps} bps` : '—'}</span>
              <span className="chip subtle">Next {fundingInfo.nextTs ? new Date(fundingInfo.nextTs).toLocaleTimeString() : '—'}</span>
            </div>
            <div className="orders">
              <div className="orders-header trades">
                <span>Time</span>
                <span>Side</span>
                <span>Price</span>
                <span>Size</span>
                <span>Option</span>
              </div>
              {tape.slice(-30).reverse().map((t, idx) => (
                <div key={idx} className={`orders-row trades tape-${t.side === 'buy' ? 'bid' : 'ask'}`}>
                  <span className="muted small">{new Date(t.ts).toLocaleTimeString()}</span>
                  <span className={t.side === 'buy' ? 'pos' : 'neg'}>{t.side}</span>
                  <span>{fmtPx(t.px)}</span>
                  <span>{fmtSize(t.sz)}</span>
                  <span className="muted small">{selectedMarketId}</span>
                </div>
              ))}
              {!tape.length && <div className="muted small empty">No recent trades</div>}
            </div>
          </Section>

          <Section title="Ticket">
            <div className="form-grid">
              <label>
                Side
                <select value={orderForm.side} onChange={(e) => setOrderForm((p) => ({ ...p, side: e.target.value as 'buy' | 'sell' }))}>
                  <option value="buy">Buy (long)</option>
                  <option value="sell">Sell (short)</option>
                </select>
              </label>
              <label>
                Size (contracts)
                <input type="number" value={orderForm.size} onChange={(e) => setOrderForm((p) => ({ ...p, size: e.target.value }))} />
              </label>
              <label>
                Order type
                <select value={orderForm.orderType} onChange={(e) => setOrderForm((p) => ({ ...p, orderType: e.target.value }))}>
                  <option value="limit">Limit</option>
                  <option value="market">Market</option>
                </select>
              </label>
              <label>
                Limit price
                <input type="number" value={orderForm.price} onChange={(e) => setOrderForm((p) => ({ ...p, price: e.target.value }))} placeholder="Required for limit" />
              </label>
              <label>
                TIF
                <select value={orderForm.tif} onChange={(e) => setOrderForm((p) => ({ ...p, tif: e.target.value }))}>
                  <option value="GTC">GTC</option>
                  <option value="IOC">IOC</option>
                  <option value="FOK">FOK</option>
                </select>
              </label>
              <label className="switch">
                <input type="checkbox" checked={orderForm.reduceOnly} onChange={(e) => setOrderForm((p) => ({ ...p, reduceOnly: e.target.checked }))} /> Reduce only
              </label>
            </div>
            <div className="chipRow">
              <button onClick={placeOrder} className="primary" disabled={!selectedMarketId}>
                Submit order
              </button>
              <button onClick={() => cancelAll(selectedMarketId ?? undefined)} className="ghost warn">
                Cancel all in market
              </button>
            </div>
            {selectedMarket && (
              <div className="chipRow">
                <span className="chip subtle">
                  {selectedMarket.symbol} {fmtStrike(selectedMarket.strike)} {selectedMarket.isCall ? 'C' : 'P'}
                </span>
                <span className="chip info">Bid {fmtPx(selectedMarket.bid)}</span>
                <span className="chip warn">Ask {fmtPx(selectedMarket.ask)}</span>
                <span className="chip subtle">IV {selectedMarket.iv ? `${selectedMarket.iv.toFixed(2)}%` : '—'}</span>
              </div>
            )}
          </Section>
        </div>

        <div className="col">
          <Section title="Risk & margin">
            <div className="form-grid">
              <label>
                Amount (USDC)
                <input type="number" value={cashAmount} onChange={(e) => setCashAmount(e.target.value)} />
              </label>
              <label>
                Allowance → MarginEngine
                <input value={displayAmount(allowance, USDC_DECIMALS)} readOnly />
              </label>
              <label>
                Margin usage
                <input value={marginUsage != null ? `${marginUsage}%` : '—'} readOnly />
              </label>
            </div>
            <div className="chipRow">
              <button onClick={approveUsdc}>Approve max</button>
              <button onClick={deposit} className="primary">
                Deposit
              </button>
              <button onClick={withdraw} className="ghost warn">
                Withdraw
              </button>
            </div>
          </Section>

          <Section title="Open orders">
            <div className="orders">
              <div className="orders-header">
                <span>Id</span>
                <span>Option</span>
                <span>Side</span>
                <span>Px</span>
                <span>Size</span>
                <span>Filled</span>
                <span>Status</span>
              </div>
              {openOrders.map((o) => (
                <div key={o.id} className="orders-row">
                  <span className="muted small">{o.id.slice(0, 8)}</span>
                  <span className="muted small">{o.optionId}</span>
                  <span className={o.side === 'buy' ? 'pos' : 'neg'}>{o.side}</span>
                  <span>{fmtPx(o.price)}</span>
                  <span>{fmtSize(o.size)}</span>
                  <span>{fmtSize(o.filled)}</span>
                  <span className="chip subtle">{o.status}</span>
                  <button onClick={() => cancelOrder(o.id)} className="ghost warn">
                    Cancel
                  </button>
                </div>
              ))}
              {!openOrders.length && <div className="muted small empty">No open orders</div>}
            </div>
          </Section>

          <Section title="Positions">
            <div className="orders">
              <div className="orders-header">
                <span>Option</span>
                <span>Side</span>
                <span>Size</span>
                <span>Avg</span>
                <span>PnL</span>
                <span>Mark</span>
                <span>Action</span>
              </div>
              {positions.map((p) => (
                <div key={p.optionId} className="orders-row">
                  <span className="muted small">{p.optionId}</span>
                  <span className={p.side === 'long' ? 'pos' : 'neg'}>{p.side ?? (p.size >= 0 ? 'long' : 'short')}</span>
                  <span>{fmtSize(p.size)}</span>
                  <span>{fmtPx(p.avgPrice)}</span>
                  <span className={Number(p.pnl ?? 0) >= 0 ? 'pos' : 'neg'}>{fmtUsd(p.pnl)}</span>
                  <span>{fmtPx(p.mark)}</span>
              <button onClick={() => redeem(BigInt(p.optionId), BigInt(Math.round(Math.abs(p.size))))} className="ghost">
                    Redeem
                  </button>
                </div>
              ))}
              {!positions.length && <div className="muted small empty">No positions</div>}
            </div>
          </Section>

          <Section title="Fills">
            <div className="orders trades">
              <div className="orders-header trades">
                <span>Time</span>
                <span>Side</span>
                <span>Px</span>
                <span>Size</span>
                <span>Option</span>
              </div>
              {fills.slice(-40).reverse().map((f) => (
                <div key={f.id} className="orders-row trades">
                  <span className="muted small">{f.ts ? new Date(f.ts).toLocaleTimeString() : '—'}</span>
                  <span className={f.side === 'buy' ? 'pos' : 'neg'}>{f.side}</span>
                  <span>{fmtPx(f.price)}</span>
                  <span>{fmtSize(f.size)}</span>
                  <span className="muted small">{f.optionId}</span>
                </div>
              ))}
              {!fills.length && <div className="muted small empty">No fills</div>}
            </div>
          </Section>

          <Section title="API keys">
            <div className="form-grid">
              <label>
                API key
                <input value={apiKey} onChange={(e) => setApiKey(e.target.value)} placeholder="paste key" />
              </label>
              <label>
                API secret
                <input value={apiSecret} onChange={(e) => setApiSecret(e.target.value)} placeholder="paste secret" />
              </label>
            </div>
            <div className="chipRow">
              <button onClick={() => createApiKey('web')} className="primary">
                Create key
              </button>
              <button onClick={pullApiKeys}>List keys</button>
            </div>
            <div className="orders">
              <div className="orders-header">
                <span>Id</span>
                <span>Label</span>
                <span>Created</span>
                <span>Action</span>
              </div>
              {apiKeys.map((k) => (
                <div key={k.id} className="orders-row">
                  <span className="muted small">{k.id}</span>
                  <span>{k.label ?? '—'}</span>
                  <span className="muted small">{k.createdAt ? new Date(k.createdAt).toLocaleString() : '—'}</span>
                  <button onClick={() => deleteApiKey(k.id)} className="ghost warn">
                    Revoke
                  </button>
                </div>
              ))}
              {!apiKeys.length && <div className="muted small empty">No API keys loaded</div>}
            </div>
          </Section>

          <Section title="Monitoring">
            <div className="form-grid">
              <label>
                Liquidation target
                <input value={targetUser} onChange={(e) => setTargetUser(e.target.value)} placeholder="0x..." />
              </label>
              <label>
                Oracle underlying
                <input value={selectedMarket?.underlying ?? ''} readOnly />
              </label>
              <label>
                Oracle price (x1e8)
                <input value={oraclePrice.price?.toString() ?? ''} readOnly />
              </label>
            </div>
            <div className="chipRow">
              <button onClick={() => queryOracle(selectedMarket?.underlying ?? '')}>Query oracle</button>
              <button onClick={liquidateUser} className="ghost warn">
                Liquidate user
              </button>
              <span className="chip subtle">{oraclePrice.price ? `Oracle ${formatUnits(oraclePrice.price, STRIKE_DECIMALS)}` : 'No oracle data'}</span>
            </div>
          </Section>
        </div>
      </div>

      <Section title="Backtesting">
        {backtestError && <div className="alert warn">{backtestError}</div>}
        <div className="form-grid backtest-grid">
          <label>
            Symbol
            <input value={backtestForm.symbol} onChange={(e) => setBacktestForm((p) => ({ ...p, symbol: e.target.value }))} />
          </label>
          <label>
            Start date
            <input type="date" value={backtestForm.start} onChange={(e) => setBacktestForm((p) => ({ ...p, start: e.target.value }))} />
          </label>
          <label>
            End date
            <input type="date" value={backtestForm.end} onChange={(e) => setBacktestForm((p) => ({ ...p, end: e.target.value }))} />
          </label>
          <label>
            Data mode
            <select value={backtestForm.dataMode} onChange={(e) => setBacktestForm((p) => ({ ...p, dataMode: e.target.value }))}>
              <option value="bars">Bars</option>
              <option value="trades">Trades</option>
            </select>
          </label>
          <label>
            Initial capital
            <input type="number" value={backtestForm.initialCapital} onChange={(e) => setBacktestForm((p) => ({ ...p, initialCapital: e.target.value }))} />
          </label>
          <label>
            Fee bps
            <input type="number" value={backtestForm.feeBps} onChange={(e) => setBacktestForm((p) => ({ ...p, feeBps: e.target.value }))} />
          </label>
          <label>
            Fixed fee
            <input type="number" value={backtestForm.fixedFee} onChange={(e) => setBacktestForm((p) => ({ ...p, fixedFee: e.target.value }))} />
          </label>
          <label>
            Slippage ticks
            <input type="number" value={backtestForm.slippageTicks} onChange={(e) => setBacktestForm((p) => ({ ...p, slippageTicks: e.target.value }))} />
          </label>
          <label>
            Seed
            <input aria-label="Seed" type="number" value={backtestForm.seed} onChange={(e) => setBacktestForm((p) => ({ ...p, seed: e.target.value }))} />
          </label>
          <label>
            Tick size
            <input type="number" value={backtestForm.tickSize} onChange={(e) => setBacktestForm((p) => ({ ...p, tickSize: e.target.value }))} />
          </label>
          <label>
            Qty step
            <input type="number" value={backtestForm.qtyStep} onChange={(e) => setBacktestForm((p) => ({ ...p, qtyStep: e.target.value }))} />
          </label>
          <label>
            IM bps
            <input type="number" value={backtestForm.imBps} onChange={(e) => setBacktestForm((p) => ({ ...p, imBps: e.target.value }))} />
          </label>
          <label>
            MM bps
            <input type="number" value={backtestForm.mmBps} onChange={(e) => setBacktestForm((p) => ({ ...p, mmBps: e.target.value }))} />
          </label>
          <label>
            Strategy id
            <input value={backtestForm.strategyId} onChange={(e) => setBacktestForm((p) => ({ ...p, strategyId: e.target.value }))} />
          </label>
          <label>
            Strategy version
            <input value={backtestForm.strategyVersion} onChange={(e) => setBacktestForm((p) => ({ ...p, strategyVersion: e.target.value }))} />
          </label>
        </div>
        <div className="chipRow">
          <span className="chip subtle">Status {backtestStatus}</span>
          {backtestJobId && <span className="chip subtle">Job {backtestJobId.slice(0, 8)}</span>}
          <button onClick={submitBacktest} className="primary">
            Submit backtest
          </button>
          {backtestJobId && (
            <a
              className="ghost"
              href={`${apiBase.replace(/\/$/, '')}/v1/backtests/${backtestJobId}/results`}
              target="_blank"
              rel="noreferrer"
            >
              Download JSON
            </a>
          )}
        </div>

        {backtestResult && (
          <>
            <div className="stat-grid backtest-metrics">
              <Stat label="Total return" value={fmtPct(backtestResult.metrics.total_return)} />
              <Stat label="Annualized" value={fmtPct(backtestResult.metrics.annualized_return)} />
              <Stat label="Max drawdown" value={fmtPct(-backtestResult.metrics.max_drawdown)} />
              <Stat label="Sharpe-like" value={backtestResult.metrics.sharpe_like.toFixed(3)} />
              <Stat label="Win rate" value={fmtPct(backtestResult.metrics.win_rate)} />
              <Stat label="Avg win" value={fmtUsd(backtestResult.metrics.avg_win)} />
              <Stat label="Avg loss" value={fmtUsd(-backtestResult.metrics.avg_loss)} />
              <Stat label="Payoff" value={backtestResult.metrics.payoff.toFixed(3)} />
              <Stat label="Exposure" value={fmtPct(backtestResult.metrics.exposure)} />
              <Stat label="Time in market" value={fmtPct(backtestResult.metrics.time_in_market)} />
              <Stat label="Max leverage" value={`${backtestResult.metrics.max_leverage.toFixed(2)}x`} />
            </div>

            <div className="chart-row">
              <EquityChart equity={backtestResult.equity_curve} drawdowns={backtestResult.drawdowns} />
            </div>

            <div className="pnl-grid">
              {Object.entries(backtestResult.metrics.pnl_per_instrument).map(([sym, pnl]) => (
                <span key={sym} className={`chip ${pnl >= 0 ? 'success' : 'warn'}`}>
                  {sym}: {fmtUsd(pnl)}
                </span>
              ))}
            </div>

            <div className="orders trades">
              <div className="orders-header trades">
                <span>Time</span>
                <span>Side</span>
                <span>Px</span>
                <span>Qty</span>
                <span>Symbol</span>
                <span>PNL proxy</span>
              </div>
              <div className="chipRow">
                <label className="inline-label">
                  Filter symbol
                  <input value={backtestInstrumentFilter} onChange={(e) => setBacktestInstrumentFilter(e.target.value)} />
                </label>
                <label className="inline-label">
                  Sort
                  <select value={backtestTradeSort} onChange={(e) => setBacktestTradeSort(e.target.value as 'ts' | 'pnl')}>
                    <option value="ts">Recent</option>
                    <option value="pnl">PnL</option>
                  </select>
                </label>
              </div>
              {filteredBacktestTrades.map((t, idx) => (
                <div key={`${t.ts_ns}-${idx}`} className="orders-row trades">
                  <span className="muted small">{new Date(Number(t.ts_ns) / 1_000_000).toLocaleString()}</span>
                  <span className={t.side === 'Bid' ? 'pos' : 'neg'}>{t.side === 'Bid' ? 'buy' : 'sell'}</span>
                  <span>{fmtPx(t.price)}</span>
                  <span>{fmtSize(t.qty)}</span>
                  <span className="muted small">{t.symbol}</span>
                  <span className={t.pnl >= 0 ? 'pos' : 'neg'}>{fmtUsd(t.pnl)}</span>
                </div>
              ))}
              {!filteredBacktestTrades.length && <div className="muted small empty">No trades</div>}
            </div>
          </>
        )}
      </Section>

      <Section title="Events">
        <div className="event-log">
          {events.map((e, idx) => (
            <div key={idx} className="muted small">
              {e}
            </div>
          ))}
          {!events.length && <div className="muted small">No events yet</div>}
        </div>
      </Section>
    </div>
  );
}

function Stat({ label, value, hint, tone = 'neutral' }: { label: string; value: string; hint?: string; tone?: 'neutral' | 'warn' | 'success' }) {
  return (
    <div className={`stat ${tone}`}>
      <div className="stat-label">{label}</div>
      <div className="stat-value">{value}</div>
      {hint && <div className="stat-note">{hint}</div>}
    </div>
  );
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div className="panel">
      <div className="panel-head">
        <div className="panel-title">{title}</div>
      </div>
      {children}
    </div>
  );
}

function EquityChart({ equity, drawdowns }: { equity: BacktestPoint[]; drawdowns: BacktestDrawdownPoint[] }) {
  if (!equity.length) return <div className="muted small">No equity data</div>;
  const minEq = equity.reduce((m, p) => Math.min(m, p.equity), equity[0].equity);
  const maxEq = equity.reduce((m, p) => Math.max(m, p.equity), equity[0].equity);
  const span = Math.max(maxEq - minEq, 1);
  const equityPoints = equity.map((pt, idx) => {
    const x = (idx / Math.max(equity.length - 1, 1)) * 100;
    const y = 100 - ((pt.equity - minEq) / span) * 100;
    return `${x.toFixed(2)},${y.toFixed(2)}`;
  });
  const ddPoints = drawdowns.map((pt, idx) => {
    const x = (idx / Math.max(drawdowns.length - 1, 1)) * 100;
    const y = 100 - Math.min(pt.drawdown_pct * 100, 100);
    return `${x.toFixed(2)},${y.toFixed(2)}`;
  });
  return (
    <div className="chart-card">
      <div className="chart-head">
        <div className="chip subtle">Equity curve</div>
        <div className="chip subtle">
          Range {fmtUsd(minEq)} → {fmtUsd(maxEq)}
        </div>
      </div>
      <svg className="backtest-chart" viewBox="0 0 100 100" role="img" aria-label="Equity curve">
        <polyline points={equityPoints.join(' ')} fill="none" stroke="#60a5fa" strokeWidth="1.5" />
        {ddPoints.length > 1 && <polyline points={ddPoints.join(' ')} fill="none" stroke="#f97316" strokeWidth="1" strokeDasharray="3 3" />}
      </svg>
    </div>
  );
}

function fmtUsd(val?: number) {
  if (val === undefined || val === null) return '—';
  const abs = Math.abs(val);
  const num = abs >= 1000 ? abs.toLocaleString(undefined, { maximumFractionDigits: 2 }) : abs.toFixed(2);
  return `${val < 0 ? '-' : ''}$${num}`;
}

function fmtPct(val?: number) {
  if (val === undefined || val === null || Number.isNaN(val)) return '—';
  return `${(val * 100).toFixed(2)}%`;
}

function fmtPx(val?: number) {
  if (val === undefined || val === null || Number.isNaN(val)) return '—';
  return Number(val).toFixed(4);
}

function fmtSize(val?: number) {
  if (val === undefined || val === null || Number.isNaN(val)) return '—';
  return Number(val).toFixed(3);
}

function fmtStrike(strike: number) {
  return (strike / 10 ** STRIKE_DECIMALS).toFixed(2);
}

function fmtExpiry(expiry: number) {
  return new Date(expiry * 1000).toLocaleDateString();
}

function fmtCountdown(expiry: number) {
  const ms = expiry * 1000 - Date.now();
  if (ms <= 0) return 'expired';
  const minutes = Math.floor(ms / 60000);
  const hours = Math.floor(minutes / 60);
  const days = Math.floor(hours / 24);
  if (days > 0) return `${days}d ${hours % 24}h`;
  if (hours > 0) return `${hours}h ${minutes % 60}m`;
  return `${minutes}m`;
}

function displayAmount(val?: bigint, decimals = 6) {
  if (val === undefined) return '—';
  const negative = val < 0;
  const abs = negative ? -val : val;
  const body = formatUnits(abs, decimals);
  return negative ? `-${body}` : body;
}

function maybeNum(val: any) {
  const n = Number(val);
  return Number.isFinite(n) ? n : undefined;
}

function num(val: any): number | undefined {
  const n = Number(val);
  return Number.isFinite(n) ? n : undefined;
}

export default App;

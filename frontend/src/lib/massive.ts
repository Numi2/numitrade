const defaultApiBase =
  (import.meta.env.VITE_API_URL as string | undefined) ?? 'http://localhost:8080';
const defaultRestBase =
  (import.meta.env.VITE_MASSIVE_REST_BASE as string | undefined) ?? 'https://api.massive.com';
const defaultRestApiKey = (import.meta.env.VITE_MASSIVE_API_KEY as string | undefined) ?? '';

export type FetchOpts = {
  apiBase?: string;
  apiKey?: string;
  traderId?: string;
  signal?: AbortSignal;
};

export type RestFetchOpts = {
  baseUrl?: string;
  apiKey?: string;
  timeoutMs?: number;
  signal?: AbortSignal;
};

type QueryValue = string | number | boolean | undefined | null;

function buildUrl(path: string, params?: Record<string, QueryValue>): string {
  const base = (params?.apiBase as string | undefined) ?? defaultApiBase;
  const url = new URL(path, base.endsWith('/') ? base : `${base}/`);
  if (params) {
    for (const [key, value] of Object.entries(params)) {
      if (value === undefined || value === null || key === 'apiBase') continue;
      url.searchParams.set(key, String(value));
    }
  }
  return url.toString();
}

function buildRestUrl(path: string, params?: Record<string, QueryValue>, baseUrl?: string): string {
  const base = baseUrl ?? defaultRestBase;
  const url = new URL(path, base.endsWith('/') ? base : `${base}/`);
  if (params) {
    for (const [key, value] of Object.entries(params)) {
      if (value === undefined || value === null) continue;
      url.searchParams.set(key, String(value));
    }
  }
  return url.toString();
}

async function fetchJson<T>(
  path: string,
  params?: Record<string, QueryValue>,
  opts: FetchOpts = {},
): Promise<T> {
  const url = buildUrl(path, { ...(params ?? {}), apiBase: opts.apiBase });
  const headers: Record<string, string> = { Accept: 'application/json' };
  if (opts.apiKey) headers['x-api-key'] = opts.apiKey;
  if (opts.traderId) headers['x-trader-id'] = opts.traderId;

  const res = await fetch(url, { headers, signal: opts.signal });
  if (!res.ok) {
    const body = await res.text().catch(() => '');
    throw new Error(`HTTP ${res.status}: ${body || res.statusText}`);
  }
  return (await res.json()) as T;
}

function withTimeout(signal: AbortSignal | undefined, timeoutMs: number | undefined) {
  const controller = new AbortController();
  const timeout = timeoutMs ? setTimeout(() => controller.abort(), timeoutMs) : null;
  if (signal) {
    if (signal.aborted) controller.abort();
    else signal.addEventListener('abort', () => controller.abort(), { once: true });
  }
  const clear = () => {
    if (timeout !== null) clearTimeout(timeout);
  };
  return { signal: controller.signal, clear };
}

export type MassiveTrade = {
  ticker?: string;
  price?: number;
  size?: number;
  exchange?: number | string;
  conditions?: (string | number)[];
  id?: string;
  ts?: number;
  side?: string;
};

type MassiveTradeResult = {
  T?: string;
  ticker?: string;
  p?: number;
  price?: number;
  s?: number;
  size?: number;
  x?: number;
  exchange?: number;
  c?: (string | number)[];
  conditions?: (string | number)[];
  i?: string;
  id?: string;
  t?: number;
  ts?: number;
  side?: string;
};

export type MassiveTradesResponse = {
  results?: MassiveTradeResult[];
  request_id?: string;
  status?: string;
  next_url?: string;
};

export async function fetchMassiveTrades(
  ticker: string,
  params: Record<string, QueryValue> = {},
  opts: RestFetchOpts = {},
): Promise<{ trades: MassiveTrade[]; meta: Omit<MassiveTradesResponse, 'results'> }> {
  const headers: Record<string, string> = { Accept: 'application/json' };
  const apiKey = (opts.apiKey ?? defaultRestApiKey).trim();
  if (apiKey) headers.Authorization = `Bearer ${apiKey}`;

  const url = buildRestUrl(`/v3/trades/${encodeURIComponent(ticker)}`, params, opts.baseUrl);
  const { signal, clear } = withTimeout(opts.signal, opts.timeoutMs ?? 8000);
  try {
    const res = await fetch(url, { headers, signal });
    if (!res.ok) {
      const body = await res.text().catch(() => '');
      throw new Error(body || `HTTP ${res.status} ${res.statusText}`);
    }
    const data = (await res.json()) as MassiveTradesResponse;
    const trades = (data.results ?? []).map((r) => {
      const price = Number(r.p ?? r.price);
      const size = Number(r.s ?? r.size);
      const ts = Number(r.t ?? r.ts);
      return {
        ticker: r.T ?? r.ticker,
        price: Number.isFinite(price) ? price : undefined,
        size: Number.isFinite(size) ? size : undefined,
        exchange: r.x ?? r.exchange,
        conditions: r.c ?? r.conditions,
        id: r.i ?? r.id,
        ts: Number.isFinite(ts) ? ts : undefined,
        side: r.side,
      };
    });
    return { trades, meta: { request_id: data.request_id, status: data.status, next_url: data.next_url } };
  } finally {
    clear();
  }
}

export interface ReferenceTicker {
  ticker?: string;
  name?: string;
  market?: string;
  locale?: string;
  primary_exchange?: string;
  type?: string;
  active?: boolean;
  base_currency_symbol?: string;
  base_currency_name?: string;
  currency_symbol?: string;
  currency_name?: string;
  composite_figi?: string;
  share_class_figi?: string;
  cik?: string;
  last_updated_utc?: string;
  delisted_utc?: string;
}

export interface ReferenceTickersResponse {
  count?: number;
  next_url?: string;
  request_id?: string;
  results?: ReferenceTicker[];
  status?: string;
}

export interface ReferenceTickerDetails extends ReferenceTicker {
  address?: {
    address1?: string;
    city?: string;
    postal_code?: string;
    state?: string;
  };
  branding?: {
    icon_url?: string;
    logo_url?: string;
  };
  description?: string;
  homepage_url?: string;
  list_date?: string;
  market_cap?: number;
  phone_number?: string;
  round_lot?: number;
  share_class_shares_outstanding?: number;
  sic_code?: string;
  sic_description?: string;
  ticker_root?: string;
  ticker_suffix?: string;
  total_employees?: number;
  weighted_shares_outstanding?: number;
}

export interface ReferenceTickerDetailsResponse {
  count?: number;
  request_id?: string;
  results?: ReferenceTickerDetails;
  status?: string;
}

export interface ReferenceTickerType {
  asset_class?: string;
  code?: string;
  description?: string;
  locale?: string;
}

export interface ReferenceTickerTypesResponse {
  count?: number;
  request_id?: string;
  results?: ReferenceTickerType[];
  status?: string;
}

export interface RelatedTickersResponse {
  request_id?: string;
  results?: { ticker?: string }[];
  status?: string;
  ticker?: string;
}

export interface AggBar {
  symbol: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  start_ts: number;
  end_ts: number;
}

export interface DailyOpenCloseResponse {
  afterHours?: number;
  close?: number;
  from?: string;
  high?: number;
  low?: number;
  open?: number;
  preMarket?: number;
  status?: string;
  symbol?: string;
  volume?: number;
}

export function fetchReferenceTickers(
  query: Record<string, QueryValue> = {},
  opts?: FetchOpts,
) {
  return fetchJson<ReferenceTickersResponse>('/v1/massive/reference/tickers', query, opts);
}

export function fetchReferenceTickerDetails(
  ticker: string,
  query: Record<string, QueryValue> = {},
  opts?: FetchOpts,
) {
  return fetchJson<ReferenceTickerDetailsResponse>(
    `/v1/massive/reference/tickers/${ticker}`,
    query,
    opts,
  );
}

export function fetchReferenceTickerTypes(
  query: Record<string, QueryValue> = {},
  opts?: FetchOpts,
) {
  return fetchJson<ReferenceTickerTypesResponse>(
    '/v1/massive/reference/tickers/types',
    query,
    opts,
  );
}

export function fetchRelatedTickers(ticker: string, opts?: FetchOpts) {
  return fetchJson<RelatedTickersResponse>(`/v1/massive/related/${ticker}`, {}, opts);
}

export function fetchHistoricalAggs(
  ticker: string,
  multiplier: number,
  timespan: string,
  from: string,
  to: string,
  query: Record<string, QueryValue> = {},
  opts?: FetchOpts,
) {
  return fetchJson<AggBar[]>(
    `/v1/massive/aggs/${ticker}/range/${multiplier}/${timespan}/${from}/${to}`,
    query,
    opts,
  );
}

export function fetchGroupedAggs(
  date: string,
  query: Record<string, QueryValue> = {},
  opts?: FetchOpts,
) {
  return fetchJson<AggBar[]>(`/v1/massive/grouped/${date}`, query, opts);
}

export function fetchDailyOpenClose(
  ticker: string,
  date: string,
  query: Record<string, QueryValue> = {},
  opts?: FetchOpts,
) {
  return fetchJson<DailyOpenCloseResponse>(`/v1/massive/open-close/${ticker}/${date}`, query, opts);
}

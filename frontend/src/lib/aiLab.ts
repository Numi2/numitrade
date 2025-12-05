export type StrategyConfig = {
  name: string;
  threshold: number;
  riskPerTrade: number;
  lookback: number;
  takeProfit: number;
  stopLoss: number;
};

export type Signal = { idx: number; price: number; side: 'long' | 'flat' };

export type BacktestResult = {
  pnl: number;
  trades: number;
  winRate: number;
  equity: number[];
  maxDrawdown: number;
  sharpe: number;
  exposure: number;
  expectancy: number;
  hitRatio: number;
  signals: Signal[];
  equityCi: { p5: number; p95: number };
  sortino: number;
  payoff: number;
  timeInMarket: number;
  drawdownStreak: number;
};

export function parseStrategy(text: string): StrategyConfig {
  const lines = text.split('\n').map((l) => l.trim());
  let threshold = 0.5;
  let name = 'strategy';
  let riskPerTrade = 1;
  let lookback = 20;
  let takeProfit = 1.2;
  let stopLoss = 0.6;
  for (const line of lines) {
    if (line.startsWith('name=')) name = line.replace('name=', '').trim();
    if (line.startsWith('threshold=')) threshold = Number(line.replace('threshold=', '').trim());
    if (line.startsWith('risk=')) riskPerTrade = Number(line.replace('risk=', '').trim());
    if (line.startsWith('lookback=')) lookback = Number(line.replace('lookback=', '').trim());
    if (line.startsWith('tp=')) takeProfit = Number(line.replace('tp=', '').trim());
    if (line.startsWith('sl=')) stopLoss = Number(line.replace('sl=', '').trim());
  }
  return { name, threshold, riskPerTrade, lookback, takeProfit, stopLoss };
}

export function runBacktest(prices: number[], config: StrategyConfig): BacktestResult {
  if (prices.length < 2) {
    return {
      pnl: 0,
      trades: 0,
      winRate: 0,
      equity: [],
      maxDrawdown: 0,
      sharpe: 0,
      exposure: 0,
      expectancy: 0,
      hitRatio: 0,
      signals: [],
      equityCi: { p5: 0, p95: 0 },
      sortino: 0,
      payoff: 0,
      timeInMarket: 0,
      drawdownStreak: 0,
    };
  }

  let position = 0;
  let entryPx = prices[0];
  let cash = 0;
  let trades = 0;
  let wins = 0;
  let timeInMarket = 0;
  let winPnl = 0;
  let lossPnl = 0;
  let winCount = 0;
  let lossCount = 0;
  const equity: number[] = [];
  const returns: number[] = [];
  const downside: number[] = [];
  const signals: Signal[] = [];
  let peak = prices[0] ?? 1;
  let maxDrawdown = 0;
  let prevEquity = prices[0] ?? 1;
  let drawdownStreak = 0;
  let maxDrawdownStreak = 0;

  const clipped = (n: number) => (Number.isFinite(n) ? n : 0);

  for (let i = 1; i < prices.length; i++) {
    const px = prices[i];
    const ret = (px - prices[i - 1]) / prices[i - 1];
    const momentum = (px - prices[Math.max(i - config.lookback, 0)]) / Math.max(prices[Math.max(i - config.lookback, 0)], 1);
    const biasUp = ret > config.threshold / 10 || momentum > config.threshold / 5;
    const biasDown = ret < -config.threshold / 10 || momentum < -config.threshold / 5;
    const positionSize = Math.max(config.riskPerTrade, 0);

    if (position === 0) {
      if (biasUp) {
        cash -= px * positionSize;
        position = 1;
        entryPx = px;
        trades++;
        signals.push({ idx: i, price: px, side: 'long' });
      } else if (biasDown) {
        cash += px * positionSize;
        position = -1;
        entryPx = px;
        trades++;
        signals.push({ idx: i, price: px, side: 'long' }); // using long to show active; flat indicates exits
      }
    } else {
      const pnl = position * positionSize * (px - entryPx);
      const tpHit = pnl >= config.takeProfit;
      const slHit = -pnl >= config.stopLoss;
      const reversal = (position > 0 && biasDown) || (position < 0 && biasUp);
      if (tpHit || slHit || reversal) {
        cash += position * positionSize * px;
        if (pnl > 0) {
          wins += 1;
          winPnl += pnl;
          winCount++;
        } else {
          lossPnl += Math.abs(pnl);
          lossCount++;
        }
        position = 0;
        signals.push({ idx: i, price: px, side: 'flat' });
      }
    }

    if (position !== 0) timeInMarket++;
    const eq = cash + position * positionSize * px;
    equity.push(eq);
    const change = (eq - prevEquity) / Math.max(Math.abs(prevEquity), 1);
    returns.push(change);
    if (change < 0) downside.push(change);
    prevEquity = eq;
    peak = Math.max(peak, eq);
    const drawdown = peak ? (eq - peak) / peak : 0;
    maxDrawdown = Math.min(maxDrawdown, drawdown);
    if (drawdown < 0) {
      drawdownStreak++;
      maxDrawdownStreak = Math.max(maxDrawdownStreak, drawdownStreak);
    } else {
      drawdownStreak = 0;
    }
  }

  const lastPx = prices[prices.length - 1];
  const unrealized = position * Math.max(config.riskPerTrade, 0) * (lastPx - entryPx);
  const pnl = cash + unrealized;
  const hitRatio = trades ? wins / trades : 0;
  const exposure = prices.length ? timeInMarket / prices.length : 0;
  const expectancy = trades ? (winPnl - lossPnl) / trades : 0;
  const mean = returns.reduce((acc, v) => acc + v, 0) / Math.max(returns.length, 1);
  const variance = returns.reduce((acc, v) => acc + (v - mean) ** 2, 0) / Math.max(returns.length, 1);
  const std = Math.sqrt(variance);
  const sharpe = std ? (mean / std) * Math.sqrt(252) : 0;
  const downsideDev = downside.length ? Math.sqrt(downside.reduce((acc, v) => acc + v * v, 0) / downside.length) : 0;
  const sortino = downsideDev ? (mean / downsideDev) * Math.sqrt(252) : 0;
  const avgWin = winCount ? winPnl / winCount : 0;
  const avgLoss = lossCount ? lossPnl / lossCount : 0;
  const payoff = avgLoss ? avgWin / avgLoss : 0;
  const eqLast = equity.at(-1) ?? pnl;
  const band = clipped(std * 1.65 * Math.sqrt(Math.max(returns.length, 1)));
  const equityCi = { p5: eqLast - band, p95: eqLast + band };

  return {
    pnl,
    trades,
    winRate: trades ? wins / trades : 0,
    equity,
    maxDrawdown: Math.abs(maxDrawdown),
    sharpe,
    exposure,
    expectancy,
    hitRatio,
    signals,
    equityCi,
    sortino,
    payoff,
    timeInMarket: exposure,
    drawdownStreak: maxDrawdownStreak,
  };
}

export type SweepResult = { config: StrategyConfig; result: BacktestResult };

export function sweepStrategies(prices: number[], configs: StrategyConfig[]): SweepResult[] {
  return configs.map((cfg) => ({ config: cfg, result: runBacktest(prices, cfg) }));
}

export function runScenario(prices: number[], config: StrategyConfig, opts: { drift?: number; volScale?: number }): BacktestResult {
  const volScale = opts.volScale ?? 1;
  const drift = opts.drift ?? 0;
  const scenario = prices.map((p, idx) => {
    const base = p * volScale;
    const adjust = Math.sin(idx / 15) * drift * p * 0.01;
    return Math.max(base + adjust, 0.01);
  });
  return runBacktest(scenario, config);
}

import { expect, test } from '@playwright/test';

test.describe('Backtesting flow', () => {
  test.beforeEach(async ({ page }) => {
    let pollCount = 0;
    await page.route('**/v1/backtests', (route) => {
      if (route.request().method() !== 'POST') return route.continue();
      return route.fulfill({
        status: 202,
        contentType: 'application/json',
        body: JSON.stringify({ backtest_id: 'bt-1' }),
      });
    });

    await page.route('**/v1/backtests/bt-1', (route) => {
      pollCount += 1;
      const status = pollCount < 2 ? 'Queued' : pollCount < 3 ? 'Running' : 'Completed';
      return route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ id: 'bt-1', status }),
      });
    });

    await page.route('**/v1/backtests/bt-1/results', (route) =>
      route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({
          id: 'bt-1',
          status: 'Completed',
          rng_seed: 123,
          engine_version: 'test',
          results: [
            {
              id: 's1',
              version: 'v1',
              trades: [
                { symbol: 'AAPL', side: 'Bid', qty: 1, price: 100, ts_ns: 1_000_000_000 },
                { symbol: 'AAPL', side: 'Ask', qty: 1, price: 110, ts_ns: 2_000_000_000 },
              ],
              equity_curve: [
                { ts_ns: 1_000_000_000, equity: 1000 },
                { ts_ns: 2_000_000_000, equity: 1110 },
              ],
              return_series: [
                { ts_ns: 2_000_000_000, return_pct: 0.11 },
              ],
              drawdowns: [
                { ts_ns: 1_000_000_000, equity: 1000, drawdown_pct: 0 },
                { ts_ns: 2_000_000_000, equity: 1110, drawdown_pct: 0 },
              ],
              leverage: [
                { ts_ns: 1_000_000_000, gross_exposure: 100, leverage: 0.1 },
                { ts_ns: 2_000_000_000, gross_exposure: 50, leverage: 0.05 },
              ],
              metrics: {
                total_return: 0.11,
                annualized_return: 0.12,
                max_drawdown: 0.01,
                max_drawdown_duration: 1_000_000_000,
                volatility: 0.02,
                sharpe_like: 1.1,
                risk_free_rate: 0,
                win_rate: 0.5,
                avg_win: 10,
                avg_loss: 5,
                payoff: 2,
                exposure: 0.4,
                time_in_market: 0.5,
                max_leverage: 1.1,
                pnl_per_instrument: { AAPL: 110 },
              },
              data_snapshot: [],
              pnl_per_instrument: { AAPL: 110 },
              rng_seed: 123,
              engine_version: 'test',
            },
          ],
        }),
      }),
    );
  });

  test('submits, polls, renders metrics and chart', async ({ page }) => {
    await page.goto('/');
    await page.getByLabel('API base').fill('http://mock.local');
    await page.getByLabel('Symbol').fill('AAPL');
    await page.getByLabel('Seed').fill('123');
    await page.getByRole('button', { name: 'Submit backtest' }).click();

    await expect(page.getByText('Status completed')).toBeVisible({ timeout: 5000 });
    await expect(page.locator('.backtest-chart')).toBeVisible();
    await expect(page.getByText('Total return')).toBeVisible();
    await expect(page.getByRole('link', { name: 'Download JSON' })).toHaveAttribute('href', /backtests\/bt-1\/results/);
    await expect(page.getByText('AAPL:')).toBeVisible();
  });
});

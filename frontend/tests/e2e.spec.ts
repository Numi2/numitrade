import { expect, test } from '@playwright/test';

const MARKET = {
  optionId: 'OPT-1',
  symbol: 'BTC-30JUN24-50000-C',
  expiry: Math.floor(Date.now() / 1000) + 86_400,
  strike: 5_000_000_000,
  isCall: true,
  underlying: 'BTC',
  bid: 100_000,
  ask: 110_000,
};

const defaultOrderbook = {
  bids: [
    { price: 100_000, size: 2 },
    { price: 99_000, size: 1 },
  ],
  asks: [
    { price: 110_000, size: 2 },
    { price: 111_000, size: 1 },
  ],
  seq: 1,
  ts: Date.now(),
};

async function mockStaticBackend(page: any) {
  await page.route('**/v1/markets', (route: any) =>
    route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify([MARKET]) }),
  );
  await page.route('**/v1/orderbook*', (route: any) =>
    route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(defaultOrderbook) }),
  );
  await page.route('**/v1/trades*', (route: any) =>
    route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify([]) }),
  );
  await page.route('**/v1/funding*', (route: any) =>
    route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        rateBps: 123,
        nextTs: Date.now() + 60_000,
        history: [[new Date().toISOString(), 50]],
      }),
    }),
  );
  await page.route('**/v1/account**', (route: any) =>
    route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        equity: 1000,
        freeCollateral: 900,
        marginUsed: 100,
        maintenanceMargin: 50,
        positions: [],
        orders: [],
        fills: [],
      }),
    }),
  );
  await page.route('**/v1/orders', (route: any) => {
    if (route.request().method() !== 'POST') {
      return route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify([]) });
    }
    // Default accept path for tests that override separately.
    return route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({ ok: true }),
    });
  });
  await page.route('**/v1/orders/*', (route: any) =>
    route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify({ ok: true }) }),
  );
  await page.route('**/v1/fills', (route: any) =>
    route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify([]) }),
  );
  await page.route('**/v1/account/positions', (route: any) =>
    route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify([]) }),
  );
}

test.beforeEach(async ({ page }) => {
  await mockStaticBackend(page);
  // Force worker failure in specific tests via flag; default allow worker.
});

test('reduce-only and risk errors surface specific messages', async ({ page }) => {
  const errorQueue = [
    { code: 'RISK_REDUCE_ONLY_FLAT', expect: 'Reduce-only orders require an existing position' },
    { code: 'RISK_TICK_SIZE', expect: 'Price does not align with tick size' },
    { code: 'RISK_QTY_STEP', expect: 'Quantity does not align with step size' },
    { code: 'RISK_PRICE_BAND', expect: 'Price outside allowed band' },
    { code: 'RISK_POSITION_LIMIT', expect: 'Order exceeds max position size' },
    { code: 'RISK_NOTIONAL_LIMIT', expect: 'Order exceeds max notional' },
    { code: 'RISK_INSUFFICIENT_MARGIN', expect: 'Insufficient margin' },
  ];
  let callIdx = 0;
  await page.route('**/v1/orders', (route: any) => {
    if (route.request().method() !== 'POST') return route.continue();
    const current = errorQueue[Math.min(callIdx, errorQueue.length - 1)];
    callIdx += 1;
    return route.fulfill({
      status: 400,
      contentType: 'application/json',
      body: JSON.stringify({ error_code: current.code }),
    });
  });

  await page.goto('/');

  // Use a stable market
  await page.getByLabel('API base').fill('http://mock.local');
  await page.getByLabel('Limit price').fill('100');
  await page.getByLabel('Size (contracts)').fill('1');

  // Reduce-only from flat -> specific message
  await page.getByLabel('Reduce only').check();
  await page.getByRole('button', { name: 'Submit order' }).click();
  await expect(page.locator('.alert', { hasText: 'Reduce-only orders require an existing position' }).first()).toBeVisible();

  // Clear reduce-only for remaining risk checks
  await page.getByLabel('Reduce only').uncheck();

  for (const err of errorQueue.slice(1)) {
    await page.getByRole('button', { name: 'Submit order' }).click();
    await expect(page.locator('.alert', { hasText: err.expect }).first()).toBeVisible();
  }
});

test('funding panel shows live rate and history', async ({ page }) => {
  await page.goto('/');
  await page.getByLabel('API base').fill('http://mock.local');

  await expect(page.getByText('Funding 123 bps')).toBeVisible();
  await expect(page.getByText('Next')).toBeVisible();
});

test('orderbook worker fallback still renders book', async ({ page }) => {
  // Force worker constructor failure to trigger direct path fallback.
  await page.addInitScript(() => {
    // @ts-expect-error override Worker for test
    window.Worker = class FailingWorker {
      constructor() {
        throw new Error('worker blocked');
      }
    };
  });

  await page.goto('/');
  await page.getByLabel('API base').fill('http://mock.local');

  // Orderbook fetched via REST and rendered even without worker.
  await expect(page.locator('.book-header', { hasText: 'Bids' })).toBeVisible();
  await expect(page.locator('.book-header', { hasText: 'Asks' })).toBeVisible();
  await expect(page.locator('.book .row.bid span').first()).toContainText('100000');
});

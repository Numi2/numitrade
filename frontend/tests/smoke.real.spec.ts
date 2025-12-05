import { expect, test } from '@playwright/test';

const apiBase = process.env.REAL_API_BASE;
const wsBase = process.env.REAL_WS_BASE;
const marketId = process.env.REAL_MARKET_ID;
const apiKey = process.env.REAL_API_KEY;
const apiSecret = process.env.REAL_API_SECRET;
const orderSize = process.env.REAL_ORDER_SIZE ?? '1';
const orderPrice = process.env.REAL_ORDER_PRICE ?? '1';

const requiredEnv =
  !!apiBase && !!wsBase && !!marketId && !!apiKey && !!apiSecret;

test.skip(!requiredEnv, 'REAL_* env vars not set; skipping real-backend smoke');

test.describe('real backend smoke', () => {
  test('place order and see funding/index panels', async ({ page }) => {
    await page.goto('/');

    // Configure endpoints and auth.
    await page.getByLabel('API base').fill(apiBase!);
    await page.getByLabel('WS base').fill(wsBase!);
    await page.getByLabel('API key').fill(apiKey!);
    await page.getByLabel('API secret').fill(apiSecret!);

    // Force the desired market selection via localStorage then reload markets.
    await page.evaluate((id) => localStorage.setItem('numitrade_last_market', id), marketId);
    await page.getByRole('button', { name: 'Reload' }).click();

    // Wait for market/funding info to render.
    await expect(page.getByText('Markets')).toBeVisible();
    await expect(page.getByText('Funding')).toBeVisible();

    // Place a tiny limit order.
    await page.getByLabel('Size (contracts)').fill(orderSize);
    await page.getByLabel('Order type').selectOption('limit');
    await page.getByLabel('Limit price').fill(orderPrice);
    await page.getByRole('button', { name: 'Submit order' }).click();

    // Confirm it shows in open orders or positions.
    const openOrders = page.locator('section:has-text("Open orders") .orders-row');
    await expect(openOrders.first()).toBeVisible({ timeout: 15_000 });

    // Funding and index panels should render values.
    await expect(page.getByText('Funding', { exact: false })).toBeVisible();
    await expect(page.getByText('Mark', { exact: false })).toBeVisible();
  });
});

const { chromium } = require('playwright');
const assert = require('node:assert/strict');

const baseUrl = process.env.JATO_REGRESSION_BASE_URL || 'http://127.0.0.1:4173';

const columns = [
  '国家',
  '细分市场（按车长）',
  '动总规整',
  'Make',
  'Model',
  'Version name',
  'Length',
  'MSRP',
  '2024',
  '2025',
];

const optionUniverse = {
  '国家': ['德国', '法国'],
  '细分市场（按车长）': ['SUV', 'Sedan'],
  '动总规整': ['BEV', 'PHEV', 'ICE'],
  'Make': ['BMW', 'Audi'],
  'Model': ['iX1', 'X3', 'Q4'],
  'Version name': ['iX1 xDrive30', 'X3 xDrive20', 'Q4 45 e-tron'],
};

const counters = { columns: 0, options: 0, overview: 0, detail: 0, crudList: 0, dataOverview: 0 };

let crudItems = [
  {
    id: 'src-1',
    sourceId: 'src-1',
    sourceCode: 'DE-BMW-OFFICIAL',
    country: 'Germany',
    brand: 'BMW',
    sourceUrl: 'https://www.bmw.de/configure',
    sourceType: 'official_configurator',
    tier: 1,
    extractorName: 'bmw_de_extractor',
    extractorVersion: 'v2',
    priceSemantics: 'msrp_incl_vat',
    requiresLocation: false,
    enabled: true,
    notes: 'Regression seed row',
    createdAtUtc: '2026-04-17T08:00:00Z',
    updatedAtUtc: '2026-04-17T08:00:00Z',
  },
  {
    id: 'src-2',
    sourceId: 'src-2',
    sourceCode: 'DE-AUDI-MEDIA',
    country: 'Germany',
    brand: 'Audi',
    sourceUrl: 'https://example.com/audi-q4',
    sourceType: 'automotive_media',
    tier: 4,
    extractorName: 'manual',
    extractorVersion: 'v1',
    priceSemantics: 'retail_price',
    requiresLocation: false,
    enabled: false,
    notes: 'Secondary mock row',
    createdAtUtc: '2026-04-16T08:00:00Z',
    updatedAtUtc: '2026-04-16T08:00:00Z',
  },
];

function buildDataManagementOverview() {
  return {
    item: {
      generatedAt: '2026-04-17T08:00:00Z',
      database: {
        enabled: true,
        connected: true,
        detail: 'ok',
      },
      domains: [
        {
          key: 'msrp',
          label: 'MSRP',
          status: 'ready',
          storage: 'postgres',
          updatedAt: '2026-04-17T08:00:00Z',
          summary: 'Regression mock for data-management entry.',
          metrics: [
            { label: 'Sources', value: 2 },
            { label: 'Current Prices', value: 12 },
          ],
          recentItems: [
            { label: 'DE-BMW-OFFICIAL', value: 'updated', updatedAt: '2026-04-17T08:00:00Z' },
          ],
        },
      ],
      fileInventory: [],
      databaseTables: [],
      activity: {
        days: [],
        maxCount: 0,
        totalCount: 0,
        rangeStart: '2026-04-01',
        rangeEnd: '2026-04-17',
        sourceCounts: [],
        databaseConnected: true,
      },
    },
  };
}

function optionsFor(column, filters = {}) {
  if (column === 'Make') {
    if ((filters['动总规整'] || []).includes('BEV')) return ['BMW'];
    return optionUniverse[column];
  }
  if (column === 'Model') {
    if ((filters.Make || []).includes('BMW')) return ['iX1', 'X3'];
    return optionUniverse[column];
  }
  if (column === 'Version name') {
    if ((filters.Model || []).includes('iX1')) return ['iX1 xDrive30'];
    if ((filters.Model || []).includes('X3')) return ['X3 xDrive20'];
    return optionUniverse[column];
  }
  return optionUniverse[column] || [];
}

function buildDetailItems() {
  return [
    {
      '国家': '德国',
      '细分市场（按车长）': 'SUV',
      '动总规整': 'BEV',
      'Make': 'BMW',
      'Model': 'iX1',
      'Version name': 'iX1 xDrive30',
      'Length': 4616,
      'MSRP': 48990,
      '2024': 1200,
      '2025': 1450,
    },
    {
      '国家': '德国',
      '细分市场（按车长）': 'SUV',
      '动总规整': 'BEV',
      'Make': 'BMW',
      'Model': 'iX1',
      'Version name': 'iX1 eDrive20',
      'Length': 4616,
      'MSRP': 44990,
      '2024': 980,
      '2025': 1180,
    },
  ];
}

function buildAdvancedChartItems(chart) {
  if (chart === 'powertrain_bubble') {
    return [
      {
        Powertrain: 'BEV',
        Length: 4616,
        MSRP: 48990,
        Sales: 1450,
        Model: 'iX1',
        Version: 'iX1 xDrive30',
      },
    ];
  }
  return [];
}

function buildCrudListResponse(url) {
  const page = Number(url.searchParams.get('page') || 1);
  const pageSize = Number(url.searchParams.get('page_size') || 20);
  const sortBy = url.searchParams.get('sort_by') || 'code';
  const sortOrder = url.searchParams.get('sort_order') || 'asc';
  const query = (url.searchParams.get('query') || '').trim().toLowerCase();

  let filtered = crudItems.filter((item) => {
    if (!query) return true;
    return [item.code, item.name, item.status, item.notes]
      .filter(Boolean)
      .some((value) => String(value).toLowerCase().includes(query));
  });

  filtered = [...filtered].sort((left, right) => {
    const leftValue = String(left[sortBy] ?? '');
    const rightValue = String(right[sortBy] ?? '');
    const compareResult = leftValue.localeCompare(rightValue, undefined, { numeric: true, sensitivity: 'base' });
    return sortOrder === 'desc' ? compareResult * -1 : compareResult;
  });

  const start = Math.max(0, (page - 1) * pageSize);
  const items = filtered.slice(start, start + pageSize);

  return {
    page,
    pageSize,
    total: filtered.length,
    items,
  };
}

function json(route, body) {
  return route.fulfill({
    status: 200,
    contentType: 'application/json',
    headers: {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type,X-Auth-Token,X-User-Role,X-User-Name',
    },
    body: JSON.stringify(body),
  });
}

function snapshot() {
  return { ...counters };
}

function assertSharedBootStable(before, after, label) {
  assert.equal(after.columns, before.columns, `${label}: metadata/columns should not rerun`);
  assert.equal(after.options, before.options, `${label}: filters/options should not rerun`);
  assert.ok(
    after.overview <= Math.max(before.overview, 1),
    `${label}: analysis/overview should only run as the deferred dashboard boot request`,
  );
}

async function waitForCondition(check, label, timeoutMs = 5000) {
  const startedAt = Date.now();
  while (Date.now() - startedAt < timeoutMs) {
    if (check()) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`Timed out waiting for ${label}`);
}

async function launchBrowser() {
  const attempts = [
    { channel: 'chrome', headless: true },
    { channel: 'msedge', headless: true },
    { headless: true },
  ];
  let lastError;
  for (const options of attempts) {
    try {
      return await chromium.launch(options);
    } catch (error) {
      lastError = error;
    }
  }
  throw lastError;
}

async function main() {
  const browser = await launchBrowser();
  const page = await browser.newPage();
  // The CRUD redirect assertions below require an editor, not an anonymous visitor.
  await page.addInitScript(() => {
    localStorage.setItem('jato_auth_token', 'mock-editor');
    localStorage.setItem('jato_user_role', 'editor');
  });

  page.on('console', (message) => {
    const text = message.text();
    if (/spline|prod\.spline\.design|deserialize|KDA\.load|Failed to fetch|Failed to load resource|ERR_FAILED/i.test(text)) {
      return;
    }
    if (message.type() === 'error' || message.type() === 'warning') {
      console.error(`BROWSER_${message.type().toUpperCase()}: ${text}`);
    }
  });

  page.on('pageerror', (error) => {
    if (/spline|prod\.spline\.design|deserialize|KDA\.load|Failed to fetch|Failed to load resource|ERR_FAILED/i.test(error.stack || error.message || '')) {
      return;
    }
    console.error(`PAGEERROR: ${error.stack || error.message}`);
  });

  await page.route('**/prod.spline.design/**', async (route) => {
    await route.abort();
  });

  if (process.env.JATO_REGRESSION_DEBUG === '1') {
    page.on('request', (request) => {
      if (request.url().includes('/v1/')) {
        console.log(`REQUEST: ${request.method()} ${request.url()}`);
      }
    });
  }

  await page.route('**/v1/**', async (route) => {
    const request = route.request();
    const url = new URL(request.url());
    const path = url.pathname;

    if (request.method() === 'OPTIONS') {
      return route.fulfill({
        status: 204,
        headers: {
          'Access-Control-Allow-Origin': '*',
          'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
          'Access-Control-Allow-Headers': 'Content-Type,X-Auth-Token,X-User-Role,X-User-Name',
        },
      });
    }

    if (path.endsWith('/auth/me')) {
      return json(route, { username: 'regression', role: 'editor', profileComplete: true });
    }

    if (path.endsWith('/metadata/columns')) {
      counters.columns += 1;
      return json(route, { items: columns });
    }

    if (path.endsWith('/filters/options/batch')) {
      counters.options += 1;
      const payload = request.postDataJSON() || {};
      const items = Array.isArray(payload.items) ? payload.items : [];
      return json(route, {
        items: items.map((item) => ({
          column: item.column,
          options: optionsFor(item.column, item.filters || {}),
        })),
      });
    }

    if (path.endsWith('/filters/options')) {
      counters.options += 1;
      const payload = request.postDataJSON() || {};
      if (process.env.JATO_REGRESSION_DEBUG === '1') {
        console.log(`OPTIONS_REQUEST: ${JSON.stringify(payload)}`);
      }
      return json(route, {
        column: payload.column,
        options: optionsFor(payload.column, payload.filters || {}),
      });
    }

    if (path.endsWith('/analysis/overview')) {
      counters.overview += 1;
      const grouped = request.postDataJSON()?.filters?.['动总规整']?.length === 3;
      return json(route, {
        route: 'mock-overview',
        kpis: {
          totalRows: 2380,
          countryCount: 1,
          brandCount: 1,
          modelCount: 1,
          versionCount: 2,
          cumulativeSales: 2630,
          avgMsrp: 46990,
        },
        yearSeries: [
          { time: '2024', value: 1200 },
          { time: '2025', value: 1450 },
        ],
        monthSeries: (grouped ? [2024, 2025, 2026] : [2025, 2026]).flatMap(year => Array.from({ length: 10 }, (_, i) => ({
          time: year + '-' + String(i + 1).padStart(2, '0'), value: (grouped ? 3 * (year - 2022) : year - 2024) * (i + 1),
        }))),
      });
    }

    if (path.endsWith('/analysis/time-series-grouped')) {
      const { grain, group_by } = request.postDataJSON();
      const years = grain === 'yoy3' ? [2024, 2025, 2026] : [2025, 2026];
      const items = (group_by === '动总规整' || group_by === 'Model' ? optionUniverse[group_by] : ['Germany']).flatMap((series, j) =>
        years.flatMap(year => [7, 8, 9, 10].map(month => ({
          series, time: year + '-' + String(month).padStart(2, '0'), value: (year - 2023 + j) * month,
        }))));
      return json(route, { grain: 'month', rows: items.length, items });
    }

    if (path.endsWith('/analysis/detail')) {
      counters.detail += 1;
      const payload = request.postDataJSON() || {};
      const items = buildDetailItems().map((item) => {
        const projected = {};
        (payload.columns || columns).forEach((column) => {
          projected[column] = item[column] ?? '';
        });
        return projected;
      });
      return json(route, {
        page: payload.page || 1,
        pageSize: payload.page_size || 100,
        total: payload.page_size === 50 ? 100 : items.length,
        items: payload.page_size === 50 ? Array(50).fill(items[0]) : items,
      });
    }

    if (path.endsWith('/analysis/advanced-chart')) {
      const payload = request.postDataJSON() || {};
      return json(route, {
        group: payload.group || 'market_structure',
        chart: payload.chart || 'powertrain_bubble',
        rows: 1,
        items: buildAdvancedChartItems(payload.chart),
        meta: {},
      });
    }

    if (path.endsWith('/crud/items') && request.method() === 'GET') {
      counters.crudList += 1;
      return json(route, buildCrudListResponse(url));
    }

    if (path.endsWith('/data-management/overview') && request.method() === 'GET') {
      counters.dataOverview += 1;
      return json(route, buildDataManagementOverview());
    }

    if (path.endsWith('/msrp/sources') && request.method() === 'GET') {
      counters.crudList += 1;
      return json(route, { items: crudItems });
    }

    if (path.endsWith('/crud/items') && request.method() === 'POST') {
      const payload = request.postDataJSON() || {};
      const item = {
        id: `crud-${crudItems.length + 1}`,
        code: payload.code || 'NEW-ITEM',
        name: payload.name || 'New Item',
        status: payload.status || 'active',
        notes: payload.notes || '',
      };
      crudItems = [item, ...crudItems];
      return json(route, { item });
    }

    if (/\/crud\/items\/[^/]+$/.test(path) && request.method() === 'DELETE') {
      const id = path.split('/').pop();
      crudItems = crudItems.filter((item) => item.id !== id);
      return json(route, { deleted: true });
    }

    return json(route, {});
  });

  const powertrainCheckbox = () => page
    .locator('.filter-card')
    .filter({ has: page.locator('.filter-card-title', { hasText: 'Powertrain' }) })
    .first()
    .locator('label')
    .filter({ hasText: 'BEV' })
    .locator('input');

  try {
    // A delayed app bundle must not hold the first video request behind React.
    const opening = await browser.newPage({ reducedMotion: 'no-preference' });
    try {
      await opening.route('**/*.js', route => route.abort());
      const [film] = await Promise.all([
        opening.waitForRequest(request => new URL(request.url()).pathname.endsWith('.mp4'), { timeout: 5000 }),
        opening.goto(`${baseUrl}/login`, { waitUntil: 'domcontentloaded' }),
      ]);
      assert.ok(new URL(film.url()).pathname.startsWith('/intro/'));
      assert.equal(await opening.locator('#root > *').count(), 0);
      const scripts = await opening.locator('link[rel="modulepreload"]').evaluateAll(links =>
        links.map(link => new URL(link.href).pathname.split('/').pop()));
      assert.ok(scripts.length <= 2, 'Reserve a connection for the first film alongside CSS, logo and entry');
      assert.ok(scripts.some(name => name.startsWith('App-')), 'Preload the application shell');
      assert.ok(scripts.every(name => /^(App|react-vendor)-/.test(name)),
        'Do not preload a page, chart, grid or export runtime on login');
    } finally {
      await opening.close();
    }

    const dashboardUrl = `${baseUrl}/?powertrain=BEV&make=BMW&model=iX1`;
    // A returning dashboard user should request Plotly even with the entry JS stalled.
    let releaseColumns;
    const columnsGate = new Promise(resolve => { releaseColumns = resolve; });
    await page.route('**/assets/index-*.js', async route => {
      await columnsGate;
      await route.continue();
    }, { times: 1 });
    await page.route('**/v1/metadata/columns*', async route => {
      await columnsGate;
      await route.fallback();
    }, { times: 1 });
    let chartDownloads = 0;
    page.on('request', request => {
      if (new URL(request.url()).pathname.includes('/plotly-vendor-')) chartDownloads++;
    });
    try {
      await Promise.all([
        page.waitForRequest('**/plotly-vendor-*.js', { timeout: 10000 }),
        page.goto(dashboardUrl, { waitUntil: 'commit' }),
      ]);
      assert.equal(counters.overview, 0, 'Do not query sales without resolved filters');
    } finally {
      releaseColumns();
    }
    await page.waitForLoadState('networkidle');
    assert.equal(chartDownloads, 1, 'Dashboard must reuse one chart runtime download');
    if (process.env.JATO_REGRESSION_DEBUG === '1') {
      console.log(`COUNTERS_AFTER_DASHBOARD_GOTO: ${JSON.stringify(snapshot())}`);
    }
    await page.getByRole('heading', { name: 'Dashboard Control View' }).waitFor();
    assert.equal(await powertrainCheckbox().isChecked(), true, 'Dashboard should hydrate query-selected powertrain');

    const specHref = await page.getByRole('link', { name: 'Open Specifications' }).getAttribute('href');
    assert.equal(specHref, '/specification?powertrain=BEV&make=BMW&model=iX1', 'Dashboard share link should keep active query');

    const bootSnapshot = snapshot();
    assert.ok(bootSnapshot.columns >= 1, 'Initial dashboard load should boot columns at least once');
    assert.ok(bootSnapshot.options > 0, 'Initial dashboard load should request filter options');
    assert.ok(bootSnapshot.overview <= 1, 'Initial dashboard load should not repeat deferred overview');

    // A slow destination must show its own placeholder, never the previous page.
    let releaseSpec;
    const specGate = new Promise(resolve => { releaseSpec = resolve; });
    await page.route('**/SpecificationPage-*.js', async route => {
      await specGate;
      await route.continue();
    }, { times: 1 });
    try {
      await page.getByRole('link', { name: 'Open Specifications' }).click();
      await page.waitForURL('**/specification?powertrain=BEV&make=BMW&model=iX1');
      await page.locator('.dashboard-route-skeleton').getByText('Specification detail loading').waitFor();
      assert.equal(await page.getByRole('heading', { name: 'Dashboard Control View' }).count(), 0);
      assert.equal(counters.detail, bootSnapshot.detail);
    } finally {
      releaseSpec();
    }
    await page.getByRole('heading', { name: 'Specification / Detail Explorer' }).waitFor();
    assert.equal(await powertrainCheckbox().isChecked(), true, 'Specification should reuse selected powertrain');
    await waitForCondition(() => counters.detail >= 1, 'specification detail request');
    await page.locator('table.data-table tbody').filter({ hasText: 'Germany' }).waitFor();

    const afterSpecification = snapshot();
    assertSharedBootStable(bootSnapshot, afterSpecification, 'Dashboard -> Specification');
    assert.ok(afterSpecification.detail >= 1, 'Specification should request detail rows');

    await page.reload({ waitUntil: 'networkidle' });
    await page.getByRole('heading', { name: 'Specification / Detail Explorer' }).waitFor();
    assert.equal(await powertrainCheckbox().isChecked(), true, 'Specification refresh should preserve selected powertrain');
    await page.locator('table.data-table tbody').filter({ hasText: 'Germany' }).waitFor();
    assert.equal(new URL(page.url()).search, '?powertrain=BEV&make=BMW&model=iX1', 'Specification refresh should preserve query');

    const afterSpecificationRefresh = snapshot();
    assert.equal(afterSpecificationRefresh.detail, afterSpecification.detail,
      'Restoring an unchanged table should not download the same detail again');

    const pageSize = page.locator('.specification-toolbar select');
    const changedDetail = page.waitForResponse(response =>
      response.url().endsWith('/analysis/detail') && response.request().postDataJSON().page_size === 50);
    await pageSize.selectOption('50');
    assert.equal((await changedDetail).status(), 200);
    await page.locator('.specification-toolbar button:enabled').first().waitFor();
    await page.locator('table.data-table tbody').filter({ hasText: 'Germany' }).waitFor();
    assert.equal(counters.detail, afterSpecificationRefresh.detail + 1,
      'Changing the page size should request the new projection once');
    const next = page.locator('.pagination button').last();
    const previous = page.locator('.pagination button').first();
    await page.route('**/v1/analysis/detail', route => route.fulfill({
      status: 503, json: { detail: 'Page temporarily unavailable' },
    }), { times: 1 });
    const attempted = page.waitForRequest(request => request.url().endsWith('/analysis/detail'));
    await next.evaluate(button => { button.click(); button.click(); });
    assert.equal((await attempted).postDataJSON().page, 2, 'Rapid clicks must not skip page 2');
    await page.getByText(/Page temporarily unavailable/).first().waitFor({ timeout: 5000 });
    assert.equal(await previous.isDisabled(), true, 'Failed page 2 must leave pagination on page 1');
    await next.click();
    await page.locator('.pagination-status').filter({ hasText: 'Page 2' }).waitFor({ timeout: 5000 });
    assert.equal(await next.isDisabled(), true, 'A full final page must not lead to an empty page');
    await previous.click();
    await page.locator('.pagination-status').filter({ hasText: 'Page 1' }).waitFor({ timeout: 5000 });
    assert.equal(counters.detail, afterSpecificationRefresh.detail + 3, 'Retry and previous each fetch exactly once');
    await page.route('**/v1/analysis/detail', route => route.fulfill({
      status: 503, json: { detail: 'Interrupted detail response' },
    }), { times: 1 });
    await pageSize.selectOption('100');
    await page.getByText(/Interrupted detail response/).first().waitFor({ timeout: 5000 });
    await page.reload({ waitUntil: 'networkidle' });
    assert.equal(await pageSize.inputValue(), '50', 'Failed refresh must not replace the last complete result');
    await page.locator('table.data-table tbody').filter({ hasText: 'Germany' }).waitFor();

    await page.goBack({ waitUntil: 'networkidle' });
    await page.waitForURL('**/?powertrain=BEV&make=BMW&model=iX1');
    await page.getByRole('heading', { name: 'Dashboard Control View' }).waitFor();
    const afterBack = snapshot();
    assertSharedBootStable(afterSpecificationRefresh, afterBack, 'Specification refresh -> browser back');

    const beforeCrud = snapshot();
    await page.evaluate(() => {
      const target = `/crud${window.location.search}${window.location.hash}`;
      window.history.pushState(window.history.state, '', target);
      window.dispatchEvent(new PopStateEvent('popstate', { state: window.history.state }));
    });
    await page.waitForFunction(() => ['/crud', '/data-management'].includes(window.location.pathname));
    await page.waitForURL((url) => url.pathname === '/data-management');
    await page.getByRole('heading', { name: 'Data overview' }).waitFor();
    await page.getByRole('button', { name: 'MSRP Sources' }).waitFor();
    await page.locator('table.crud-table tbody').filter({ hasText: 'DE-BMW-OFFICIAL' }).waitFor();

    const afterCrud = snapshot();
    assertSharedBootStable(beforeCrud, afterCrud, 'Dashboard -> Data Management redirect');
    assert.ok(afterCrud.dataOverview >= beforeCrud.dataOverview + 1, 'Data management route should request overview');
    assert.ok(afterCrud.crudList >= beforeCrud.crudList + 1, 'Data management route should request MSRP sources');

    await page.goto(`${baseUrl}/specification?powertrain=BEV&make=BMW&model=iX1`, { waitUntil: 'networkidle' });
    await page.getByRole('heading', { name: 'Specification / Detail Explorer' }).waitFor();
    assert.equal(await powertrainCheckbox().isChecked(), true, 'Direct specification share link should hydrate query');
    await page.locator('table.data-table tbody').filter({ hasText: 'Germany' }).waitFor();

    const directSpecificationSnapshot = snapshot();

    const dashboardBackHref = await page.getByRole('link', { name: 'Back to Dashboard' }).first().getAttribute('href');
    assert.equal(dashboardBackHref, '/?powertrain=BEV&make=BMW&model=iX1', 'Specification back link should preserve query');

    await page.getByRole('link', { name: 'Back to Dashboard' }).first().click();
    await page.waitForURL('**/?powertrain=BEV&make=BMW&model=iX1');
    await page.getByRole('heading', { name: 'Dashboard Control View' }).waitFor();
    const afterDirectSpecBack = snapshot();
    assertSharedBootStable(directSpecificationSnapshot, afterDirectSpecBack, 'Direct specification share link -> Dashboard');

    const series = page.locator('.dashboard-time-series-card');
    const appearance = page.getByRole('group', { name: 'Dashboard appearance' });
    const alpine = page.locator('.eva-backdrop img');
    await alpine.waitFor();
    await page.getByRole('button', { name: 'Next Swiss background' }).click();
    await page.waitForFunction(() => document.querySelector('.eva-backdrop img')?.src.includes('matterhorn-'));
    await appearance.getByRole('button', { name: 'Classic' }).click();
    assert.equal(await alpine.count(), 0);
    await appearance.getByRole('button', { name: 'EVA', exact: true }).click();
    await alpine.waitFor();
    assert.match(await alpine.getAttribute('src'), /matterhorn-/);
    await series.getByRole('button', { name: 'YTD', exact: true }).click();
    await series.getByText(/Sales: 110 vs 55 · YoY \+100.0%/).waitFor();
    await series.getByRole('button', { name: 'YoY', exact: true }).click();
    await series.getByRole('combobox', { name: 'Comparison start month' }).selectOption('2026-07');
    await series.getByText(/Sales: 68 vs 34 · YoY \+100.0%/).waitFor();
    await page.waitForFunction(() => {
      const traces = document.querySelector('.dashboard-time-series-card .js-plotly-plot')?.data;
      return traces?.length === 2 && traces[0].y.length === 4;
    });
    assert.deepEqual(await series.locator('.js-plotly-plot').evaluate(el => el.data.map(t => t.y)),
      [[14, 16, 18, 20], [7, 8, 9, 10]]);
    const expectPeriodBars = async (labels, totals) => {
      await page.waitForFunction(expected => {
        const traces = document.querySelector('.dashboard-time-series-card .js-plotly-plot')?.data;
        return traces?.length === 1 && traces[0].type === 'bar' &&
          JSON.stringify(traces[0].x) === JSON.stringify(expected);
      }, labels, { timeout: 5000 });
      assert.deepEqual(await series.locator('.js-plotly-plot').evaluate(el => el.data[0].y), totals);
    };
    await series.getByRole('radio', { name: 'Period total' }).check();
    await expectPeriodBars(['2025-07 – 2025-10', '2026-07 – 2026-10'], [34, 68]);
    await series.getByRole('button', { name: 'Monthly detail' }).click();
    await expectPeriodBars(['2026-07 – 2026-10'], [68]);
    await page.locator('.dual-slider-start').press('ArrowRight');
    await expectPeriodBars(['2026-08 – 2026-10'], [54]);
    const viewport = page.viewportSize();
    for (const width of [1200, 1024, 1440]) {
      await page.setViewportSize({ width, height: 749 });
      const widths = await page.locator('.dashboard-deck-hero-copy').evaluateAll(nodes => nodes.map(node => node.clientWidth));
      assert.ok(widths.length >= 2 && widths.every(w => w >= 220), 'Dashboard title widths: ' + widths);
    }
    await page.setViewportSize({ width: 1200, height: 749 });
    const tools = page.locator('.dashboard-deck-tools');
    await tools.getByRole('button', { name: /Filters \/ Layout/i }).click();
    assert.equal(await tools.locator('.dual-slider-start').inputValue(), await page.locator('.dashboard-time-axis-card .dual-slider-start').inputValue());
    await tools.locator('.dual-slider-start').press('ArrowLeft');
    await expectPeriodBars(['2026-07 – 2026-10'], [68]);
    assert.equal(await tools.locator('.dual-slider-start').inputValue(), await page.locator('.dashboard-time-axis-card .dual-slider-start').inputValue());
    await tools.getByRole('button', { name: 'Close' }).click();
    // A cold export drawer initially contains only a short Suspense placeholder.
    await page.evaluate(() => window.scrollTo(0, 0));
    let releaseExport;
    const exportGate = new Promise(resolve => { releaseExport = resolve; });
    await page.route('**/assets/ExportPanel-*.js', async route => {
      await exportGate;
      await route.continue();
    }, { times: 1 });
    await tools.getByRole('button', { name: /Chart export/i }).click();
    try {
      await tools.getByText('Loading export settings').waitFor({ timeout: 3000 });
    } finally {
      releaseExport();
    }
    await tools.getByText('X gridlines').waitFor();
    await page.waitForFunction(() => {
      const panel = document.querySelector('.dashboard-deck-tools .deck-export-panel');
      const rect = panel?.getBoundingClientRect();
      return rect && rect.bottom <= innerHeight && rect.top >= document.querySelector('.top-bar').getBoundingClientRect().bottom;
    }, undefined, { timeout: 3000 });
    await tools.getByRole('button', { name: 'Close' }).click();
    await page.setViewportSize(viewport);
    await series.getByRole('button', { name: 'YTD', exact: true }).click();
    await expectPeriodBars(['2025-01 – 2025-10', '2026-01 – 2026-10'], [55, 110]);
    await series.getByRole('combobox', { name: 'Comparison end month' }).selectOption('2025-10');
    await expectPeriodBars(['2024-01 – 2024-10', '2025-01 – 2025-10'], [null, 55]);
    await series.getByText(/monthly data is incomplete/).waitFor();

    await page.goto(`${baseUrl}/dashboard?powertrain=BEV,PHEV,ICE`, { waitUntil: 'networkidle' });
    await series.getByRole('button', { name: 'YoY', exact: true }).click();
    await series.getByLabel('Comparison end month').selectOption('2026-10');
    await series.getByLabel('Comparison start month').selectOption('2026-07');
    await series.getByLabel('Comparison years').selectOption('3');
    await series.getByRole('radio', { name: 'Period total' }).check();
    await series.getByRole('button', { name: 'Grouped', exact: true }).click();
    await series.getByLabel('Group by').selectOption('动总规整');
    const plot = series.locator('.js-plotly-plot');
    await page.waitForFunction(() => document.querySelector('.dashboard-time-series-card .js-plotly-plot')?.data?.[2]?.y.length === 3);
    assert.deepEqual(await plot.evaluate(el => el.data.map(t => t.y)), [[34, 68, 102], [68, 102, 136], [102, 136, 170]]);
    assert.equal(await plot.evaluate(el => el.layout.barmode), 'relative');
    await series.getByRole('radio', { name: 'Stacked bars' }).check();
    await page.waitForFunction(() => document.querySelector('.dashboard-time-series-card .js-plotly-plot')?.data?.length === 9);
    assert.deepEqual(await plot.evaluate(el => el.data.map(t => t.offsetgroup)), ['0','1','2','0','1','2','0','1','2']);

    await series.getByRole('radio', { name: 'Line', exact: true }).check();
    await series.getByLabel('Group by').selectOption('Model');
    await series.getByLabel('Explore model').selectOption('iX1');
    const detail = series.getByRole('region', { name: 'iX1 model details' });
    await detail.getByRole('button', { name: /Version trends/ }).click();
    await detail.locator('.js-plotly-plot').waitFor();
    await appearance.getByRole('button', { name: 'Classic' }).click();
    await detail.locator('.js-plotly-plot').waitFor();
    await appearance.getByRole('button', { name: 'EVA', exact: true }).click();
    await detail.locator('header').click({ position: { x: 1, y: 1 } });
    await detail.waitFor({ state: 'detached' });
    assert.equal(await series.getByLabel('Group by').inputValue(), 'Model');

    const quickSearch = page.getByRole('searchbox', { name: 'Quick search' });
    const beforeSearch = counters.overview;
    const search = page.waitForResponse(r => r.url().endsWith('/analysis/overview') && r.request().method() === 'POST');
    await quickSearch.fill('Germany, BMW');
    await quickSearch.fill('France，X3');
    assert.deepEqual((await search).request().postDataJSON().filters, { '国家': ['法国'], Model: ['X3'] });
    await page.waitForURL(url => url.searchParams.get('model') === 'X3');
    assert.equal(counters.overview, beforeSearch + 1);
    assert.equal(await quickSearch.inputValue(), 'France，X3');
    await quickSearch.clear();
    await page.waitForURL(url => !url.searchParams.has('model'));

    await page.goto(`${baseUrl}/route-that-does-not-exist`, { waitUntil: 'networkidle' });
    await page.getByRole('heading', { name: 'Page Not Found' }).waitFor();
    await page.getByRole('link', { name: 'Back to Dashboard' }).click();
    await page.waitForURL((url) => url.pathname === '/');
    await page.getByRole('heading', { name: 'Dashboard Control View' }).waitFor();

    // Inspect the first request, not just the selected label after the response.
    await page.route('**/v1/market-scan/deck', route =>
      route.fulfill({ status: 503, json: { detail: 'Offline route check' } }));
    const firstScanView = async (open, expected) => {
      const [request] = await Promise.all([
        page.waitForRequest(r => r.url().endsWith('/market-scan/deck') && r.method() === 'POST'),
        open(),
      ]);
      assert.equal(request.postDataJSON().view, expected);
    };
    const openScan = path => page.goto(baseUrl + path, { waitUntil: 'domcontentloaded' });
    await firstScanView(() => openScan('/market/overview?activePage=suvA'), 'suvA');
    await firstScanView(() => openScan('/market/segments'), 'segment');
    await firstScanView(() => page.getByRole('button', { name: /01.*Overview/i }).click(), 'overview');
    await firstScanView(() => page.reload({ waitUntil: 'domcontentloaded' }), 'overview');
    await firstScanView(() => openScan('/market/overview?activePage=origin'), 'origin');
    await firstScanView(() => openScan('/market/overview'), 'overview');

    const trackingRequests = [];
    const countries = [{ value: '西班牙', label: 'Spain' }, { value: '瑞士', label: 'Switzerland' }];
    await page.route('**/v1/market-scan/hero-product-deck', route => {
      const { tracking_country } = route.request().postDataJSON();
      trackingRequests.push(tracking_country);
      const selection = countries.find(country => country.value === tracking_country) ?? countries[0];
      const benchmark = { ranking: [], productRows: [] };
      return route.fulfill({ json: {
        metadata: {
          availableCountries: countries, selectedPriceCountry: countries[0], selectedTrackingCountry: selection,
          availablePeriods: [{ value: '2026-10', label: 'Oct' }], resolvedPeriod: '2026-10',
          selectedSegment: 'SUV A0', selectedFuelType: 'BEV',
          labels: { marketScopeLabel: selection.label, currentMonthShort: 'Oct' },
        },
        pages: { benchmark, benchmarkWithChannel: benchmark },
      } });
    });
    await openScan('/market/advanced-analysis?mode=hero-product');
    const hero = page.locator('.hero-product-hero');
    await hero.getByText('Spain', { exact: true }).waitFor();
    await page.waitForLoadState('networkidle');
    assert.deepEqual(trackingRequests, [undefined], 'Default country must not refetch the deck');
    await page.getByRole('button', { name: /Hero Product controls/ }).click();
    await page.locator('label.market-scan-field').filter({ hasText: 'Track Country' }).locator('select').selectOption('瑞士');
    await hero.getByText('Switzerland', { exact: true }).waitFor();
    await page.waitForLoadState('networkidle');
    assert.deepEqual(trackingRequests, [undefined, '瑞士']);

    console.log(JSON.stringify({
      status: 'ok',
      counters,
      checks: [
        'dashboard_chart_download_overlaps_filter_boot',
        'dashboard_ytd_and_same_months_yoy',
        'dashboard_three_year_powertrain_stacks',
        'dashboard_quick_search_auto_apply_and_clear',
        'dashboard_period_bars_follow_month_slider_yoy_and_ytd',
        'dashboard_responsive_headings_and_floating_window_sync',
        'dashboard_cold_export_drawer_fits_after_lazy_load',
        'slow_route_replaces_previous_page_without_fetching_detail_early',
        'dashboard_to_spec_query_preserved',
        'specification_refresh_hydrates_query',
        'specification_reuses_complete_detail_until_page_size_changes',
        'specification_rapid_paging_retry_and_full_last_page',
        'specification_does_not_save_failed_detail_requests',
        'browser_back_query_preserved',
        'crud_redirect_to_data_management',
        'spec_share_link_back_query_preserved',
        'shared_filter_boot_not_repeated_on_route_switch',
        'not_found_route_renders_shell',
        'market_scan_link_and_tab_determine_first_request',
        'hero_product_default_and_explicit_country_each_load_once',
      ],
    }, null, 2));
  } catch (error) {
    console.error(`CURRENT_URL: ${page.url()}`);
    console.error(`BODY_SNIPPET: ${await page.locator('body').innerText().catch(() => '')}`);
    throw error;
  } finally {
    await browser.close();
  }
}

main().catch(async (error) => {
  console.error(error);
  process.exitCode = 1;
});

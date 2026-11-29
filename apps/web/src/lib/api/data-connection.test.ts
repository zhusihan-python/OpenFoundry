import { afterEach, describe, expect, it, vi } from 'vitest';

import { dataConnection, filterSources, type Source } from './data-connection';

/**
 * Bodies answered by connector-management-service for
 * `GET /api/v1/data-connection/sources` (`models.ListResponse[models.Connection]`), as the browser
 * received them from the real service on an isolated stack (2026-11-30). The trailing newline is
 * the service's. `orders` is a PostgreSQL connection that passed test-connection.
 */
const CAPTURED_EMPTY_TENANT = '{"items":[]}\n';

const CAPTURED_ONE_SOURCE =
  '{"items":[{"id":"bcc05c41-2f70-4540-a9c6-6809443f9670","name":"orders","connector_type":"postgresql","config":{"sync":{"postgres_table":{"name":"orders","schema":"sales"}}},"status":"connected","owner_id":"fbf96cdc-03c6-4d89-8c14-eccd85037f1d","org_id":"dcc2a3eb-a471-494b-96b6-8c44ff6483f7","last_sync_at":null,"created_at":"2026-11-29T16:47:57.376882Z","updated_at":"2026-11-29T16:47:57.396808Z"}]}\n';

const CAPTURED_ORDER_SOURCE: Source = JSON.parse(CAPTURED_ONE_SOURCE).items[0];

describe('listSources', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('reads the service envelope { items }', async () => {
    mockFetch(CAPTURED_ONE_SOURCE);

    const sources = await dataConnection.listSources({ page: 1, per_page: 100 });

    expect(sources).toEqual([CAPTURED_ORDER_SOURCE]);
  });

  it('reads an empty tenant as an empty list', async () => {
    mockFetch(CAPTURED_EMPTY_TENANT);

    await expect(dataConnection.listSources({ page: 1, per_page: 100 })).resolves.toEqual([]);
  });

  it('still reads the older { data, total, page, per_page } envelope', async () => {
    mockFetch({ data: [CAPTURED_ORDER_SOURCE], total: 1, page: 1, per_page: 100 });

    await expect(dataConnection.listSources({ page: 1, per_page: 100 })).resolves.toEqual([
      CAPTURED_ORDER_SOURCE,
    ]);
  });

  it('rejects a body that is neither envelope instead of answering an empty list', async () => {
    const unrecognized = [
      {},
      { sources: [] },
      { items: null },
      { items: {} },
      { total: 0, page: 1, per_page: 100 },
      [],
      null,
    ];

    for (const body of unrecognized) {
      mockFetch(body);

      await expect(dataConnection.listSources({ page: 1, per_page: 100 })).rejects.toThrow(
        'Unexpected response from the sources list',
      );
    }
  });

  it('requests the page both list pages ask for', async () => {
    mockFetch(CAPTURED_EMPTY_TENANT);

    await dataConnection.listSources({ page: 1, per_page: 100 });

    expect(vi.mocked(fetch).mock.calls[0]?.[0]).toBe(
      '/api/v1/data-connection/sources?page=1&per_page=100',
    );
  });
});

describe('filterSources', () => {
  it('answers no match for a search on a source that has no worker', () => {
    expect(filterSources([CAPTURED_ORDER_SOURCE], 'zzz', 'all')).toEqual([]);
  });

  it('finds a source without worker by name, id, connector type and status whatever the case', () => {
    const source = CAPTURED_ORDER_SOURCE;
    const queries = ['orders', '  Orders ', source.id.slice(0, 8).toUpperCase(), 'Postgre', 'CONNECTED'];

    for (const query of queries) {
      expect(filterSources([source], query, 'all')).toEqual([source]);
    }
  });

  it('still searches the worker of a source that has one', () => {
    const agent = { ...CAPTURED_ORDER_SOURCE, worker: 'agent' as const };

    expect(filterSources([agent, CAPTURED_ORDER_SOURCE], 'Agent', 'all')).toEqual([agent]);
  });

  it('keeps the status filter ahead of the search', () => {
    expect(filterSources([CAPTURED_ORDER_SOURCE], '', 'draft')).toEqual([]);
    expect(filterSources([CAPTURED_ORDER_SOURCE], 'orders', 'draft')).toEqual([]);
  });
});

function mockFetch(body: unknown) {
  vi.stubGlobal(
    'fetch',
    vi.fn(async () => {
      const text = typeof body === 'string' ? body : JSON.stringify(body);
      return new Response(text, { status: 200, headers: { 'content-type': 'application/json' } });
    }),
  );
}

import { MutationObserver, QueryClient } from '@tanstack/react-query';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { ApiError } from '@/lib/api/client';
import {
  dataConnection,
  type ConnectionRegistration,
  type ConnectorCapability,
  type DiscoveredSource,
  type RegistrationQueryResponse,
  type Source,
} from '@/lib/api/data-connection';

import {
  POSTGRES_DISCOVERY_PROVENANCE,
  REGISTRATION_PREVIEW_LIMIT,
  bulkRegisterCatalogNote,
  canPreviewRegistration,
  capabilityChipsOf,
  discoveredEntryLabels,
  postgresCapabilityDescription,
  postgresSourceKind,
  previewCell,
  registrationPreviewMutation,
  registrationPreviewView,
  type RegistrationPreviewRequest,
  type RegistrationPreviewResult,
} from './registrationPreview';

type Configured = Pick<Source, 'name' | 'connector_type' | 'config'>;
type Config = Source['config'];
type Entry = Pick<DiscoveredSource, 'selector' | 'supports_sync' | 'supports_zero_copy'>;

/** A PostgreSQL source that only lists `sales.orders` as a name to register: no `sync.postgres_table`, no rows. */
const ORDERS_CATALOG: Configured = {
  name: 'orders-catalog',
  connector_type: 'postgresql',
  config: { tables: [{ selector: 'sales.orders' }] },
};
/** A discovered entry as the service answers it for either PostgreSQL source: both flags on. */
const entry = (selector: string, flags: Partial<Entry> = {}): Entry => ({ selector, supports_sync: true, supports_zero_copy: true, ...flags });
const OTHER_CONNECTORS = ['mysql', 's3', 'snowflake', 'databricks', 'rest_api', ''];

/** The `orders` source of a list answer captured from the service (data-connection.test.ts): a PostgreSQL connection named `orders`, configured with `sales.orders`. */
const ORDERS: Configured = {
  name: 'orders',
  connector_type: 'postgresql',
  config: { sync: { postgres_table: { name: 'orders', schema: 'sales' } } },
};
/** The same source, configured with the inherited table and named after neither table. */
const HISTORY: Configured = {
  name: 'order sync',
  connector_type: 'postgresql',
  config: { sync: { postgres_table: { schema: 'sales', name: 'order_history' } } },
};
const SOURCE_ID = 'bcc05c41-2f70-4540-a9c6-6809443f9670';

function registration(selector: string, overrides: Partial<ConnectionRegistration> = {}): ConnectionRegistration {
  return {
    id: `reg-${selector}`,
    connection_id: SOURCE_ID,
    selector,
    display_name: selector,
    source_kind: 'postgresql',
    registration_mode: 'sync',
    auto_sync: false,
    update_detection: true,
    target_dataset_id: null,
    last_source_signature: null,
    last_dataset_version: null,
    metadata: null,
    created_at: '2026-11-30T00:00:00Z',
    updated_at: '2026-11-30T00:00:00Z',
    ...overrides,
  };
}
/** The table's qualified name. */
const SALES_ORDERS = registration('sales.orders');

describe('canPreviewRegistration', () => {
  it('applies to a selector that names the configured table: its qualified name, or the selector the source exposes for it', () => {
    expect(canPreviewRegistration(ORDERS, SALES_ORDERS)).toBe(true);
    expect(canPreviewRegistration(ORDERS, registration('orders'))).toBe(true);
  });

  it.each(['sync', 'zero_copy', null])('applies whatever the registration mode (%s)', (registration_mode) => {
    expect(canPreviewRegistration(ORDERS, registration('sales.orders', { registration_mode }))).toBe(true);
  });

  it.each(['postgresql', 'postgres', 'PostgreSQL', ' Postgres '])('knows the PostgreSQL connector type %s', (connector_type) => {
    expect(canPreviewRegistration({ ...ORDERS, connector_type }, SALES_ORDERS)).toBe(true);
  });

  it.each(['post_gres', 'post-gres', 'pg', 'postgresqlx'])('does not take the connector type %s for PostgreSQL', (connector_type) => {
    expect(canPreviewRegistration({ ...ORDERS, connector_type }, SALES_ORDERS)).toBe(false);
  });

  it('takes the table from the config, never from the source name', () => {
    // A selector the source exposes is its own name, and it stands for the configured table.
    expect(canPreviewRegistration(HISTORY, registration('order sync'))).toBe(true);
    expect(canPreviewRegistration(HISTORY, registration('sales.order_history'))).toBe(true);
    // The source is called `order sync`: its name names no table it reads.
    expect(canPreviewRegistration(HISTORY, SALES_ORDERS)).toBe(false);
    expect(canPreviewRegistration(ORDERS, registration('sales.order_history'))).toBe(false);
  });

  it('does not apply to a selector that names another table or schema', () => {
    const selectors = ['sales.order_history', 'public.orders', 'orders_history', 'orders.', 'SALES.ORDERS', ''];

    for (const selector of selectors) {
      expect(canPreviewRegistration(ORDERS, registration(selector))).toBe(false);
    }
  });

  it('does not apply to a source called like a table but not configured with one', () => {
    const named: Configured = { ...ORDERS, name: 'sales.orders' };
    const configs: Config[] = [undefined, null, {}, { sync: {} }, { sync: null }, { sync: { admission: { min_interval_ms: 0 } } }];

    for (const config of configs) {
      expect(canPreviewRegistration({ ...named, config }, SALES_ORDERS)).toBe(false);
    }
  });

  it('does not apply to other connectors carrying the same config', () => {
    for (const connector_type of ['mysql', 's3', 'snowflake', 'databricks', 'rest_api', '']) {
      expect(canPreviewRegistration({ ...ORDERS, connector_type }, SALES_ORDERS)).toBe(false);
    }
  });

  it('does not apply to a PostgreSQL source whose config is not the table alone', () => {
    const table = { schema: 'sales', name: 'orders' };
    const configs: Config[] = [
      { sync: { postgres_table: null } },
      { sync: { postgres_table: 'sales.orders' } },
      { sync: { postgres_table: { ...table, database: 'orders' } } },
      { sync: { postgres_table: table, query: 'select 1' } },
      { sync: { mysql_table: table } },
      { host: 'orders-db', sync: { postgres_table: table } },
      { sync: { postgres_table: table }, tables: [{ selector: 'orders' }] },
      { sync: 'sales.orders' },
      { tables: [{ selector: 'sales.orders', sample_rows: [{ order_id: '0023' }] }] },
    ];

    for (const config of configs) {
      expect(canPreviewRegistration({ ...ORDERS, config }, SALES_ORDERS)).toBe(false);
      expect(canPreviewRegistration({ ...ORDERS, config }, registration('orders'))).toBe(false);
    }
  });

  it('does not apply where the table has no schema or no name', () => {
    const configs: Config[] = [
      { sync: { postgres_table: {} } },
      { sync: { postgres_table: { schema: 'sales' } } },
      { sync: { postgres_table: { name: 'orders' } } },
      { sync: { postgres_table: { schema: ' ', name: 'orders' } } },
      { sync: { postgres_table: { schema: 'sales', name: 7 } } },
    ];

    for (const config of configs) {
      expect(canPreviewRegistration({ ...ORDERS, config }, SALES_ORDERS)).toBe(false);
    }
  });

  it('accepts the admission block beside the table', () => {
    const config: Config = {
      sync: { postgres_table: { schema: 'sales', name: 'orders' }, admission: { max_inflight_runs: 2 } },
    };

    expect(canPreviewRegistration({ ...ORDERS, config }, SALES_ORDERS)).toBe(true);
    expect(canPreviewRegistration({ ...ORDERS, config }, registration('orders'))).toBe(true);
  });
});

describe('postgresSourceKind', () => {
  it('is table for a source with a configured table, whatever the source is called', () => {
    expect(postgresSourceKind(ORDERS)).toBe('table');
    expect(postgresSourceKind(HISTORY)).toBe('table');
  });

  it('is catalog for a PostgreSQL source without a configured table', () => {
    const table = { schema: 'sales', name: 'orders' };
    const sources: Configured[] = [
      ORDERS_CATALOG,
      { ...ORDERS, config: { sync: { postgres_table: 'sales.orders' } } },
      { ...ORDERS, config: { sync: { postgres_table: table }, tables: [{ selector: 'orders' }] } },
      { ...ORDERS, config: { tables: [{ selector: 'sales.orders', sample_rows: [{ order_id: '0023' }] }] } },
      { ...ORDERS, config: {} },
      { ...ORDERS, config: undefined },
      { ...ORDERS, connector_type: 'PostgreSQL', config: { tables: [{ selector: 'sales.orders' }] } },
      { ...ORDERS, connector_type: ' Postgres ', config: { tables: [{ selector: 'sales.orders' }] } },
    ];

    for (const source of sources) {
      expect(postgresSourceKind(source)).toBe('catalog');
    }
  });

  it.each(OTHER_CONNECTORS)('is null for the connector type %j, table or not: the page keeps its texts', (connector_type) => {
    for (const config of [ORDERS.config, ORDERS_CATALOG.config]) {
      expect(postgresSourceKind({ ...ORDERS, connector_type, config })).toBeNull();
      expect(postgresCapabilityDescription({ ...ORDERS, connector_type, config })).toBeNull();
    }
  });
});

describe('postgresCapabilityDescription', () => {
  it('tells a source with a configured table to register that table to preview rows, and that the read can fail', () => {
    expect(postgresCapabilityDescription(ORDERS)).toBe(
      'Register sales.orders to preview rows from PostgreSQL. Reading requires valid credentials and network access.',
    );
    expect(postgresCapabilityDescription(HISTORY)).toBe(
      'Register sales.order_history to preview rows from PostgreSQL. Reading requires valid credentials and network access.',
    );
  });

  it('tells a source without a table to register its catalog entries, and where a preview comes from', () => {
    expect(postgresCapabilityDescription(ORDERS_CATALOG)).toBe(
      'Register catalog entries in the Registrations tab. To preview PostgreSQL rows, configure a source table.',
    );
  });

  it.each([ORDERS, HISTORY, ORDERS_CATALOG])('promises no connection, read or sync of the source $name', (source) => {
    expect(postgresCapabilityDescription(source)).not.toMatch(/connected|zero-copy|virtual table|succeed|sync/i);
  });
});

describe('capabilityChipsOf', () => {
  it('leaves virtual tables out for a PostgreSQL source, table or catalog, and keeps the rest in order', () => {
    const capabilities: ConnectorCapability[] = ['batch_sync', 'exploration', 'virtual_table'];

    expect(capabilityChipsOf(ORDERS, capabilities)).toEqual(['batch_sync', 'exploration']);
    expect(capabilityChipsOf(ORDERS_CATALOG, capabilities)).toEqual(['batch_sync', 'exploration']);
    expect(capabilityChipsOf(ORDERS_CATALOG, ['virtual_table'])).toEqual([]);
  });

  it.each(OTHER_CONNECTORS)('keeps the chips of the connector type %j as they are', (connector_type) => {
    const capabilities: ConnectorCapability[] = ['exploration', 'virtual_table'];

    expect(capabilityChipsOf({ ...ORDERS_CATALOG, connector_type }, capabilities)).toBe(capabilities);
  });
});

describe('discoveredEntryLabels', () => {
  const note = (table: string) => `Configured table ${table}: register it to get "Preview data" on its registration.`;
  const CATALOG = { modes: [], note: 'Catalog entry: registrable only. No table is read for it, so there is no preview.' };

  it('marks the entry whose registration will carry Preview data as the configured table, in sync mode and never zero-copy', () => {
    const expected = { modes: ['sync'], note: note('sales.orders') };

    // Whatever flags the service answers with.
    for (const flags of [{}, { supports_zero_copy: false }, { supports_sync: false, supports_zero_copy: false }]) {
      expect(discoveredEntryLabels(ORDERS, entry('orders', flags))).toEqual(expected);
      expect(discoveredEntryLabels(ORDERS, entry('sales.orders', flags))).toEqual(expected);
    }
    expect(discoveredEntryLabels(HISTORY, entry('order sync'))).toEqual({ modes: ['sync'], note: note('sales.order_history') });
  });

  it('marks every entry of a PostgreSQL source without a table as registrable only, with no mode', () => {
    expect(discoveredEntryLabels(ORDERS_CATALOG, entry('sales.orders'))).toEqual(CATALOG);
    expect(discoveredEntryLabels(ORDERS_CATALOG, entry('orders-catalog'))).toEqual(CATALOG);
    // Another table of a table source is not the table the source reads.
    expect(discoveredEntryLabels(ORDERS, entry('sales.order_history'))).toEqual(CATALOG);
  });

  it('agrees with canPreviewRegistration entry by entry: the entry with a mode is the one with the preview', () => {
    const sources = [ORDERS, HISTORY, ORDERS_CATALOG];
    const selectors = ['orders', 'sales.orders', 'order sync', 'sales.order_history', 'orders-catalog'];

    for (const source of sources) {
      for (const selector of selectors) {
        const labels = discoveredEntryLabels(source, entry(selector));
        expect(labels.modes.length > 0).toBe(canPreviewRegistration(source, { selector }));
        expect(labels.note.startsWith('Configured table ')).toBe(canPreviewRegistration(source, { selector }));
      }
    }
  });

  it.each(OTHER_CONNECTORS)('shows the connector type %j what the service reports of the entry, and no line', (connector_type) => {
    const source = { ...ORDERS_CATALOG, connector_type };

    expect(discoveredEntryLabels(source, entry('sales.orders'))).toEqual({ modes: ['zero-copy', 'sync'], note: '' });
    expect(discoveredEntryLabels(source, entry('sales.orders', { supports_zero_copy: false }))).toEqual({ modes: ['sync'], note: '' });
    expect(discoveredEntryLabels(source, entry('sales.orders', { supports_sync: false }))).toEqual({ modes: ['zero-copy'], note: '' });
    expect(discoveredEntryLabels(source, entry('sales.orders', { supports_sync: false, supports_zero_copy: false }))).toEqual({ modes: [], note: '' });
  });

  it('says of the result line of Discover where the list comes from', () => {
    expect(POSTGRES_DISCOVERY_PROVENANCE).toBe("The list comes from this source's configuration; the database was not contacted.");
  });
});

describe('bulkRegisterCatalogNote', () => {
  const ONE = 'This catalog entry can be registered. To preview PostgreSQL rows, configure a source table.';
  const MANY = 'These catalog entries can be registered. To preview PostgreSQL rows, configure a source table.';

  it('says of one catalog entry of a PostgreSQL source that it can be registered, and how to get a preview', () => {
    expect(bulkRegisterCatalogNote(ORDERS_CATALOG, [entry('sales.orders')])).toBe(ONE);
    // Another table of a table source is not the table the source reads.
    expect(bulkRegisterCatalogNote(ORDERS, [entry('sales.order_history')])).toBe(ONE);
    expect(bulkRegisterCatalogNote({ ...ORDERS_CATALOG, connector_type: 'postgres' }, [entry('sales.orders')])).toBe(ONE);
  });

  it('speaks of the entries in the plural when more than one is selected', () => {
    expect(bulkRegisterCatalogNote(ORDERS_CATALOG, [entry('sales.orders'), entry('sales.order_history')])).toBe(MANY);
  });

  it('says nothing of a selection with the configured table in it', () => {
    expect(bulkRegisterCatalogNote(ORDERS, [entry('orders')])).toBeNull();
    expect(bulkRegisterCatalogNote(ORDERS, [entry('sales.orders')])).toBeNull();
    expect(bulkRegisterCatalogNote(HISTORY, [entry('order sync')])).toBeNull();
    // The configured table among other names.
    expect(bulkRegisterCatalogNote(ORDERS, [entry('orders'), entry('sales.order_history')])).toBeNull();
  });

  it('says nothing of no selection', () => {
    expect(bulkRegisterCatalogNote(ORDERS_CATALOG, [])).toBeNull();
  });

  it.each(OTHER_CONNECTORS)('says nothing of the connector type %j', (connector_type) => {
    const source = { ...ORDERS_CATALOG, connector_type };

    expect(bulkRegisterCatalogNote(source, [entry('sales.orders')])).toBeNull();
    expect(bulkRegisterCatalogNote(source, [entry('sales.orders'), entry('sales.order_history')])).toBeNull();
  });

  it('agrees selection by selection with canPreviewRegistration: the line comes exactly when no selected entry has the preview', () => {
    const sources = [ORDERS, HISTORY, ORDERS_CATALOG];
    const selectors = ['orders', 'sales.orders', 'order sync', 'sales.order_history', 'orders-catalog'];

    for (const source of sources) {
      for (const first of selectors) {
        for (const second of [...selectors, null]) {
          const selection = second === null ? [entry(first)] : [entry(first), entry(second)];
          const previewable = selection.some((item) => canPreviewRegistration(source, item));
          expect(bulkRegisterCatalogNote(source, selection) !== null).toBe(!previewable);
        }
      }
    }
  });
});

const REQUEST: RegistrationPreviewRequest = { sourceId: SOURCE_ID, registrationId: 'reg-sales-orders' };
const OTHER_ROW: RegistrationPreviewRequest = { sourceId: SOURCE_ID, registrationId: 'reg-orders' };
const OTHER_SOURCE: RegistrationPreviewRequest = { ...REQUEST, sourceId: '5a4b0a1e-2c3d-4e5f-8a9b-0c1d2e3f4a5b' };

/**
 * Reads as the service answered them in a real browser on an isolated stack (2026-11-30): the
 * `orders` registration of `sales.orders` before, and after, an update of order 0023 in the source
 * table; and the `notes` registration of an empty table. The trailing newlines are the service's.
 */
const BEFORE_TEXT =
  '{"selector":"orders","mode":"sync","columns":["amount_cents","batch","order_id"],"row_count":2,"rows":[{"order_id":"0007","amount_cents":1742,"batch":"second"},{"order_id":"0023","amount_cents":9321,"batch":"second"}],"source_signature":"sha256:93131f844d0796984a7493ca906f7a6487ce9c62102e7c1e20c5a8404f1ef7f5","metadata":{"connection_type":"postgresql","adapter":"go_postgres"}}\n';
const AFTER_TEXT =
  '{"selector":"orders","mode":"sync","columns":["amount_cents","batch","order_id"],"row_count":2,"rows":[{"order_id":"0007","amount_cents":1742,"batch":"second"},{"order_id":"0023","amount_cents":9999,"batch":"second"}],"source_signature":"sha256:183dd44dfbb57ec0c0d72ff9e3d04a26c693e5396376b14bf96482fd873c88ef","metadata":{"connection_type":"postgresql","adapter":"go_postgres"}}\n';
const EMPTY_TEXT =
  '{"selector":"notes","mode":"sync","columns":["selector","row_number"],"row_count":0,"rows":[],"source_signature":"sha256:4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945","metadata":{"connection_type":"postgresql","adapter":"go_postgres"}}\n';
const BEFORE: RegistrationQueryResponse = JSON.parse(BEFORE_TEXT);
const AFTER: RegistrationQueryResponse = JSON.parse(AFTER_TEXT);
const EMPTY: RegistrationQueryResponse = JSON.parse(EMPTY_TEXT);

function state(partial: Partial<RegistrationPreviewResult>): RegistrationPreviewResult {
  return { variables: undefined, isPending: false, data: undefined, error: null, ...partial };
}

describe('registrationPreviewView', () => {
  it('shows nothing before the row was asked for', () => {
    expect(registrationPreviewView(state({}), REQUEST)).toEqual({ status: 'idle' });
  });

  it('shows loading while the row’s own request is in flight', () => {
    expect(registrationPreviewView(state({ variables: REQUEST, isPending: true }), REQUEST)).toEqual({ status: 'loading' });
  });

  it('shows the error of a failed request', () => {
    expect(registrationPreviewView(state({ variables: REQUEST, error: new Error('failed to read the table') }), REQUEST)).toEqual({
      status: 'error',
      message: 'failed to read the table',
    });
    expect(registrationPreviewView(state({ variables: REQUEST, error: new Error('') }), REQUEST)).toEqual({
      status: 'error',
      message: 'Preview failed',
    });
  });

  it('shows an answered request as it was answered, an empty answer included', () => {
    expect(registrationPreviewView(state({ variables: REQUEST, data: BEFORE }), REQUEST)).toEqual({ status: 'ready', response: BEFORE });
    expect(registrationPreviewView(state({ variables: REQUEST, data: EMPTY }), REQUEST)).toEqual({ status: 'ready', response: EMPTY });
  });

  it('shows an answer only under the registration it was asked for', () => {
    expect(registrationPreviewView(state({ variables: REQUEST, data: BEFORE }), OTHER_ROW)).toEqual({ status: 'idle' });
    expect(registrationPreviewView(state({ variables: REQUEST, data: BEFORE }), OTHER_SOURCE)).toEqual({ status: 'idle' });
  });

  it('keeps a request in flight and a failure to their own row as well', () => {
    expect(registrationPreviewView(state({ variables: OTHER_ROW, isPending: true }), REQUEST)).toEqual({ status: 'idle' });
    expect(registrationPreviewView(state({ variables: OTHER_ROW, error: new Error('forbidden') }), REQUEST)).toEqual({ status: 'idle' });
  });
});

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => { resolve = done; });
  return { promise, resolve };
}

const clients: QueryClient[] = [];

/**
 * The buttons of the registrations table as the page wires them: one observer of the preview
 * mutation, asked in turn for what each click asks for. `shown` is what the row of a request
 * renders for the observer's latest state.
 */
function previewButtons() {
  const client = new QueryClient();
  clients.push(client);
  const observer = new MutationObserver(client, registrationPreviewMutation);
  const results: RegistrationPreviewResult[] = [];
  observer.subscribe((result) => { results.push(result); });
  const shown = (request: RegistrationPreviewRequest) =>
    registrationPreviewView(results[results.length - 1] ?? state({}), request);
  const readsFinished = (...statuses: string[]) =>
    vi.waitFor(() => {
      expect(client.getMutationCache().getAll().map((mutation) => mutation.state.status)).toEqual(statuses);
    });
  return { observer, shown, readsFinished };
}

describe('the preview mutation of the registrations table', () => {
  afterEach(() => {
    for (const client of clients.splice(0)) client.clear();
    vi.restoreAllMocks();
  });

  it('reads for the source, the registration of the row and the preview limit', async () => {
    const read = vi.spyOn(dataConnection, 'queryRegistration').mockResolvedValue(BEFORE);
    const table = previewButtons();

    await table.observer.mutate(REQUEST);

    expect(read).toHaveBeenCalledTimes(1);
    expect(read).toHaveBeenCalledWith(SOURCE_ID, 'reg-sales-orders', 25);
    expect(REGISTRATION_PREVIEW_LIMIT).toBe(25);
  });

  it('reads again on a repeated click and keeps the rows of the earlier read off the row meanwhile', async () => {
    const first = deferred<RegistrationQueryResponse>();
    const second = deferred<RegistrationQueryResponse>();
    const read = vi.spyOn(dataConnection, 'queryRegistration')
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(second.promise);
    const table = previewButtons();

    void table.observer.mutate(REQUEST);
    expect(table.shown(REQUEST)).toEqual({ status: 'loading' });
    first.resolve(BEFORE);
    await vi.waitFor(() => expect(table.shown(REQUEST)).toEqual({ status: 'ready', response: BEFORE }));

    void table.observer.mutate(REQUEST);
    expect(table.shown(REQUEST)).toEqual({ status: 'loading' });
    second.resolve(AFTER);
    await vi.waitFor(() => expect(table.shown(REQUEST)).toEqual({ status: 'ready', response: AFTER }));

    expect(read.mock.calls).toEqual([
      [SOURCE_ID, 'reg-sales-orders', 25],
      [SOURCE_ID, 'reg-sales-orders', 25],
    ]);
  });

  it('asks for another row while the first is still loading: the late answer of the first shows under no row', async () => {
    const first = deferred<RegistrationQueryResponse>();
    const second = deferred<RegistrationQueryResponse>();
    vi.spyOn(dataConnection, 'queryRegistration')
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(second.promise);
    const table = previewButtons();

    void table.observer.mutate(REQUEST);
    expect(table.shown(REQUEST)).toEqual({ status: 'loading' });
    expect(table.shown(OTHER_ROW)).toEqual({ status: 'idle' });

    void table.observer.mutate(OTHER_ROW);
    expect(table.shown(OTHER_ROW)).toEqual({ status: 'loading' });
    expect(table.shown(REQUEST)).toEqual({ status: 'idle' });

    // The read asked for first does finish. It stays the answer to a request made earlier.
    first.resolve(BEFORE);
    await table.readsFinished('success', 'pending');
    expect(table.shown(REQUEST)).toEqual({ status: 'idle' });
    expect(table.shown(OTHER_ROW)).toEqual({ status: 'loading' });

    second.resolve(AFTER);
    await vi.waitFor(() => expect(table.shown(OTHER_ROW)).toEqual({ status: 'ready', response: AFTER }));
    expect(table.shown(REQUEST)).toEqual({ status: 'idle' });
  });

  it('shows a failed read, and on a retry the loading state instead of the failure or of the rows before it', async () => {
    const retry = deferred<RegistrationQueryResponse>();
    const read = vi.spyOn(dataConnection, 'queryRegistration')
      .mockResolvedValueOnce(BEFORE)
      .mockRejectedValueOnce(new ApiError(502, 'failed to read the table'))
      .mockReturnValueOnce(retry.promise);
    const table = previewButtons();

    void table.observer.mutate(REQUEST);
    await vi.waitFor(() => expect(table.shown(REQUEST)).toEqual({ status: 'ready', response: BEFORE }));

    void table.observer.mutate(REQUEST).catch(() => undefined);
    await vi.waitFor(() => expect(table.shown(REQUEST)).toEqual({ status: 'error', message: 'failed to read the table' }));

    void table.observer.mutate(REQUEST);
    expect(table.shown(REQUEST)).toEqual({ status: 'loading' });
    retry.resolve(AFTER);
    await vi.waitFor(() => expect(table.shown(REQUEST)).toEqual({ status: 'ready', response: AFTER }));

    expect(read).toHaveBeenCalledTimes(3);
  });
});

describe('previewCell', () => {
  it('shows 0, false and an empty string as the values they are', () => {
    expect(previewCell(0)).toEqual({ text: '0', isNull: false, isRounded: false });
    expect(previewCell(9321)).toEqual({ text: '9321', isNull: false, isRounded: false });
    expect(previewCell(-0.5)).toEqual({ text: '-0.5', isNull: false, isRounded: false });
    expect(previewCell(false)).toEqual({ text: 'false', isNull: false, isRounded: false });
    expect(previewCell(true)).toEqual({ text: 'true', isNull: false, isRounded: false });
    expect(previewCell('')).toEqual({ text: '', isNull: false, isRounded: false });
    expect(previewCell('0023')).toEqual({ text: '0023', isNull: false, isRounded: false });
  });

  it('marks null as null, and the string "null" as a string', () => {
    expect(previewCell(null)).toEqual({ text: 'null', isNull: true, isRounded: false });
    expect(previewCell(undefined)).toEqual({ text: 'null', isNull: true, isRounded: false });
    expect(previewCell('null')).toEqual({ text: 'null', isNull: false, isRounded: false });
  });

  it('shows a composite value as JSON', () => {
    expect(previewCell({ street: '2 Main St', zip: null })).toEqual({ text: '{"street":"2 Main St","zip":null}', isNull: false, isRounded: false });
    expect(previewCell([1, 0, null])).toEqual({ text: '[1,0,null]', isNull: false, isRounded: false });
  });

  it('marks an integer the browser could not keep exact, and nothing else', () => {
    const lost: unknown = JSON.parse('{"id":9223372036854775807}').id;

    expect(lost).toBe(9223372036854776000);
    expect(previewCell(lost)).toEqual({ text: '9223372036854776000', isNull: false, isRounded: true });
    // `exact_total` of a column read in the same round, as the service wrote it.
    expect(previewCell(JSON.parse('{"exact_total":12345678901234567890.01230}').exact_total)).toEqual({
      text: '12345678901234567000',
      isNull: false,
      isRounded: true,
    });
    expect(previewCell(Number.MAX_SAFE_INTEGER)).toMatchObject({ text: '9007199254740991', isRounded: false });
    expect(previewCell(123456789012345.67)).toMatchObject({ text: '123456789012345.67', isRounded: false });
  });
});

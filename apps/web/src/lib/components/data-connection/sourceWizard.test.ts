import { describe, expect, it, vi } from 'vitest';

import { ApiError } from '@/lib/api/client';
import type { CreateSourceRequest, Credential, SetCredentialRequest, Source } from '@/lib/api/data-connection';

import {
  MYSQL_SOURCE_TEMPLATE,
  POSTGRES_SOURCE_TEMPLATE,
  awsKeys,
  bindSourceCredential,
  buildSourceConfig,
  createSourceWithCredential,
  emptySourceConfig,
  loginProblem,
  requiredConfigMissing,
  tableLogin,
  type ConnectorWizardTemplate,
  type SourceCreateApi,
  type SourceCredentialState,
} from './sourceWizard';

const SOURCE_ID = 'f35b959a-d5be-4a75-b61b-02fc6fe8fec5';
const PASSWORD = 'a one-time password';
const LOGIN: SetCredentialRequest = { kind: 'password', value: JSON.stringify({ username: 'orders_reader', password: PASSWORD }) };
const TABLE_SOURCE: CreateSourceRequest = {
  name: 'orders',
  connector_type: 'postgresql',
  worker: 'foundry',
  config: { sync: { postgres_table: { schema: 'sales', name: 'orders' } } },
};

function source(overrides: Partial<Source> = {}): Source {
  return {
    id: SOURCE_ID,
    name: 'orders',
    connector_type: 'postgresql',
    status: 'draft',
    last_sync_at: null,
    created_at: '2026-11-30T00:00:00Z',
    updated_at: '2026-11-30T00:00:00Z',
    ...overrides,
  };
}

function credential(): Credential {
  return {
    id: '96b12941-6c11-4c3f-83c6-dbd1ca85d829',
    source_id: SOURCE_ID,
    kind: 'password',
    fingerprint: 'c4cba7a5',
    created_at: '2026-11-30T00:00:00Z',
  };
}

/** A service that answers the two calls as told, and remembers what it was asked. */
function fakeApi(outcome: { create?: () => Promise<Source>; bind?: () => Promise<Credential> } = {}) {
  const createSource = vi.fn(outcome.create ?? (async () => source()));
  const setCredential = vi.fn(outcome.bind ?? (async () => credential()));
  const api: SourceCreateApi = { createSource, setCredential };
  return { api, createSource, setCredential };
}

const LOGGED_IN = { user: 'orders_reader', password: PASSWORD };

describe('the PostgreSQL template', () => {
  it('asks for the table and not for a host, port or database, which no read of a PostgreSQL source uses', () => {
    expect(POSTGRES_SOURCE_TEMPLATE.configFields.map((field) => field.key)).toEqual(['schema', 'table', 'tables']);
    expect(POSTGRES_SOURCE_TEMPLATE.table).toEqual({ key: 'postgres_table', schemaField: 'schema', nameField: 'table', defaultSchema: 'public' });
    expect(POSTGRES_SOURCE_TEMPLATE.credentials).toBe('bound');
  });

  it('does not require the table: a source without one is still a valid form', () => {
    expect(requiredConfigMissing(POSTGRES_SOURCE_TEMPLATE, {})).toBe(false);
  });

  it('has nothing to create until the table or an inline catalog is typed', () => {
    expect(emptySourceConfig(POSTGRES_SOURCE_TEMPLATE, {}, '{}')).toBe(true);
    // A schema alone names no table.
    expect(emptySourceConfig(POSTGRES_SOURCE_TEMPLATE, { schema: 'sales' }, '{}')).toBe(true);
    expect(emptySourceConfig(POSTGRES_SOURCE_TEMPLATE, { table: 'orders' }, '{}')).toBe(false);
    expect(emptySourceConfig(POSTGRES_SOURCE_TEMPLATE, { tables: '[{"selector":"a.b"}]' }, '{}')).toBe(false);
    expect(emptySourceConfig(POSTGRES_SOURCE_TEMPLATE, {}, '{"sync":{"admission":{}}}')).toBe(false);
    // A form that cannot be sent is not empty: creating from it shows the error.
    expect(emptySourceConfig(POSTGRES_SOURCE_TEMPLATE, { tables: 'not json' }, '{}')).toBe(false);
  });
});

describe('buildSourceConfig on the PostgreSQL template', () => {
  it('writes the typed table as sync.postgres_table and nothing else', () => {
    expect(buildSourceConfig(POSTGRES_SOURCE_TEMPLATE, { schema: 'sales', table: 'orders' }, {}, '{}')).toEqual({
      sync: { postgres_table: { schema: 'sales', name: 'orders' } },
    });
  });

  it('defaults the schema to public', () => {
    expect(buildSourceConfig(POSTGRES_SOURCE_TEMPLATE, { table: 'orders' }, {}, '{}')).toEqual({
      sync: { postgres_table: { schema: 'public', name: 'orders' } },
    });
  });

  it('never writes the typed user and password into the config', () => {
    const config = buildSourceConfig(POSTGRES_SOURCE_TEMPLATE, { schema: 'sales', table: 'orders' }, LOGGED_IN, '{}');
    expect(JSON.stringify(config)).not.toContain(PASSWORD);
    expect(config).not.toHaveProperty('user');
    expect(config).not.toHaveProperty('password');
  });

  it('refuses a table together with an inline catalog before anything is sent', () => {
    const catalog = '[{"selector":"sales.orders","display_name":"Orders"}]';
    expect(() => buildSourceConfig(POSTGRES_SOURCE_TEMPLATE, { schema: 'sales', table: 'orders', tables: catalog }, {}, '{}')).toThrow(
      /holds only the table/,
    );
  });

  it('refuses a table together with a root key of the advanced JSON', () => {
    const advanced = JSON.stringify({ host: 'orders-db', sync: { postgres_table: { schema: 'other', name: 'other' } } });
    expect(() => buildSourceConfig(POSTGRES_SOURCE_TEMPLATE, { schema: 'sales', table: 'orders' }, {}, advanced)).toThrow(/Clear the other settings \(host\)/);
  });

  it('keeps what the advanced JSON puts under sync, and lets the typed table decide the table', () => {
    const advanced = JSON.stringify({ sync: { admission: { max_inflight_runs: 1 }, postgres_table: { schema: 'other', name: 'other' } } });
    expect(buildSourceConfig(POSTGRES_SOURCE_TEMPLATE, { schema: 'sales', table: 'orders' }, {}, advanced)).toEqual({
      sync: { admission: { max_inflight_runs: 1 }, postgres_table: { schema: 'sales', name: 'orders' } },
    });
  });

  it('without a table leaves the config to the other settings', () => {
    const catalog = '[{"selector":"sales.orders","display_name":"Orders"}]';
    expect(buildSourceConfig(POSTGRES_SOURCE_TEMPLATE, { schema: 'sales', tables: catalog }, LOGGED_IN, '{}')).toEqual({
      tables: [{ selector: 'sales.orders', display_name: 'Orders' }],
    });
    expect(buildSourceConfig(POSTGRES_SOURCE_TEMPLATE, {}, {}, '{}')).toEqual({});
  });

  it('still refuses an advanced JSON that is not an object', () => {
    expect(() => buildSourceConfig(POSTGRES_SOURCE_TEMPLATE, { table: 'orders' }, {}, '[]')).toThrow('Advanced config must be a JSON object.');
  });
});

describe('buildSourceConfig on a template that keeps its credentials in the config', () => {
  const sql: ConnectorWizardTemplate = {
    configFields: [
      { key: 'host', label: 'Host', required: true },
      { key: 'port', label: 'Port', kind: 'number' },
      { key: 'tls', label: 'Use TLS', kind: 'boolean', defaultValue: 'false' },
      { key: 'tables', label: 'Inline catalog', kind: 'json' },
    ],
    credentialFields: [
      { key: 'user', label: 'User', kind: 'username' },
      { key: 'password', label: 'Password', kind: 'password' },
    ],
    notes: [],
  };

  it('writes the credentials and the other fields as before', () => {
    expect(buildSourceConfig(sql, { host: ' db ', port: '3306', tables: '[{"selector":"a.b"}]' }, LOGGED_IN, '{}')).toEqual({
      host: 'db',
      port: 3306,
      tls: false,
      tables: [{ selector: 'a.b' }],
      user: 'orders_reader',
      password: PASSWORD,
    });
  });

  it('lets the advanced JSON override the fields', () => {
    expect(buildSourceConfig(sql, { host: 'db', tls: 'false' }, {}, '{"tls":true,"region":"eu"}')).toEqual({
      host: 'db',
      tls: true,
      region: 'eu',
    });
  });

  it('still reports a missing required field and a field that is not a number', () => {
    expect(requiredConfigMissing(sql, { port: '3306' })).toBe(true);
    expect(requiredConfigMissing(sql, { host: 'db' })).toBe(false);
    expect(() => buildSourceConfig(sql, { host: 'db', port: 'five' }, {}, '{}')).toThrow('Port must be a number.');
  });

  it('is not held back as an empty source: that rule is for a template with a table only', () => {
    expect(emptySourceConfig(sql, {}, '{}')).toBe(false);
  });
});

describe('the login of a source whose credential is bound', () => {
  it('is a password credential whose value is the JSON the service reads a table with', () => {
    expect(tableLogin(LOGGED_IN)).toEqual(LOGIN);
    expect(JSON.parse(LOGIN.value)).toEqual({ username: 'orders_reader', password: PASSWORD });
  });

  it('is absent when nothing was typed', () => {
    expect(tableLogin({})).toBeNull();
    expect(tableLogin({ user: '  ', password: '' })).toBeNull();
    expect(loginProblem({})).toBeNull();
  });

  it('is refused while it has only one of the two, before any request could carry it', () => {
    expect(loginProblem({ user: 'orders_reader' })).toBe('Enter the password of the login, or clear its user.');
    expect(loginProblem({ password: PASSWORD })).toBe('Enter the user of the login, or clear its password.');
    expect(() => tableLogin({ user: 'orders_reader' })).toThrow('Enter the password of the login, or clear its user.');
    expect(() => tableLogin({ password: PASSWORD })).toThrow('Enter the user of the login, or clear its password.');
  });
});

describe('createSourceWithCredential', () => {
  it('creates the table source, then binds the login to the source that was created', async () => {
    const { api, createSource, setCredential } = fakeApi();
    const order: string[] = [];
    createSource.mockImplementation(async () => (order.push('create'), source()));
    setCredential.mockImplementation(async () => (order.push('bind'), credential()));

    const onCreated = vi.fn((created: Source) => {
      order.push(`created:${created.id}`);
    });
    const state = await createSourceWithCredential(api, TABLE_SOURCE, LOGIN, onCreated);

    // The caller holds the new source before the login is sent for it.
    expect(order).toEqual(['create', `created:${SOURCE_ID}`, 'bind']);
    expect(createSource).toHaveBeenCalledTimes(1);
    expect(createSource).toHaveBeenCalledWith(TABLE_SOURCE);
    expect(setCredential).toHaveBeenCalledTimes(1);
    expect(setCredential).toHaveBeenCalledWith(SOURCE_ID, LOGIN);
    expect(onCreated).toHaveBeenCalledTimes(1);
    expect(onCreated.mock.calls[0][0].id).toBe(SOURCE_ID);
    expect(state).toEqual({ status: 'bound', credential: credential() });
  });

  it('creates nothing else and binds nothing when no login was typed', async () => {
    const { api, createSource, setCredential } = fakeApi();
    expect(await createSourceWithCredential(api, TABLE_SOURCE, null)).toEqual({ status: 'not_saved' });
    expect(createSource).toHaveBeenCalledTimes(1);
    expect(setCredential).not.toHaveBeenCalled();
  });

  it('binds nothing when the create fails, and throws', async () => {
    const { api, setCredential } = fakeApi({ create: async () => Promise.reject(new ApiError(400, 'PostgreSQL snapshot accepts only sync.postgres_table and sync.admission; bind credentials separately')) });
    const onCreated = vi.fn();
    await expect(createSourceWithCredential(api, TABLE_SOURCE, LOGIN, onCreated)).rejects.toThrow('bind credentials separately');
    expect(setCredential).not.toHaveBeenCalled();
    expect(onCreated).not.toHaveBeenCalled();
  });
});

describe('a login that is not saved on the source that was created', () => {
  function rejecting() {
    const failure = async (): Promise<Credential> => Promise.reject(new ApiError(500, 'failed to store credential'));
    return { ...fakeApi({ bind: failure }), failure };
  }

  it('is reported as the state, with the created source handed over before the login was sent for it: the create is not repeated and nothing is thrown', async () => {
    const { api, createSource, setCredential } = rejecting();
    const order: string[] = [];
    createSource.mockImplementation(async () => (order.push('create'), source()));
    setCredential.mockImplementation(async () => {
      order.push('bind');
      throw new ApiError(500, 'failed to store credential');
    });
    const onCreated = vi.fn((created: Source) => {
      order.push(`created:${created.id}`);
    });
    const state: SourceCredentialState = await createSourceWithCredential(api, TABLE_SOURCE, LOGIN, onCreated);

    // Held before the login was sent, so the wizard leaves no window in which the create could be sent again.
    expect(order).toEqual(['create', `created:${SOURCE_ID}`, 'bind']);
    expect(onCreated).toHaveBeenCalledTimes(1);
    expect(onCreated.mock.calls[0][0].id).toBe(SOURCE_ID);
    expect(state).toEqual({ status: 'failed', message: 'failed to store credential' });
    expect(state.status).not.toBe('bound');
    expect(createSource).toHaveBeenCalledTimes(1);
  });

  it('is retried on that same source, with the same login, and creates no source', async () => {
    const { api, createSource, setCredential } = rejecting();
    const failed = await createSourceWithCredential(api, TABLE_SOURCE, LOGIN);
    expect(failed.status).toBe('failed');

    setCredential.mockImplementationOnce(async () => credential());
    const retried = await bindSourceCredential(api, SOURCE_ID, LOGIN);

    expect(retried).toEqual({ status: 'bound', credential: credential() });
    expect(createSource).toHaveBeenCalledTimes(1);
    expect(setCredential).toHaveBeenCalledTimes(2);
    for (const call of setCredential.mock.calls) expect(call).toEqual([SOURCE_ID, LOGIN]);
  });

  it('stays a failure when the retry fails too, and says why', async () => {
    const { api, createSource, setCredential } = rejecting();
    await createSourceWithCredential(api, TABLE_SOURCE, LOGIN);
    const again = await bindSourceCredential(api, SOURCE_ID, LOGIN);

    expect(again).toEqual({ status: 'failed', message: 'failed to store credential' });
    expect(createSource).toHaveBeenCalledTimes(1);
    expect(setCredential).toHaveBeenCalledTimes(2);
  });

  it('is reported even when the failure carries no message', async () => {
    const { api } = fakeApi({ bind: async () => Promise.reject(new Error('')) });
    expect(await bindSourceCredential(api, SOURCE_ID, LOGIN)).toEqual({
      status: 'failed',
      message: 'The service did not accept the credential.',
    });
    const terse = fakeApi();
    terse.setCredential.mockImplementation(async () => {
      throw 'offline';
    });
    expect(await bindSourceCredential(terse.api, SOURCE_ID, LOGIN)).toEqual({
      status: 'failed',
      message: 'The service did not accept the credential.',
    });
  });
});

describe('MySQL snapshot source', () => {
  it('submits only the qualified MySQL table and binds the login separately', () => {
    expect(buildSourceConfig(MYSQL_SOURCE_TEMPLATE, { schema: 'sales', table: 'orders' }, LOGGED_IN, '{}')).toEqual({
      sync: { mysql_table: { schema: 'sales', name: 'orders' } },
    });
    expect(() => buildSourceConfig(MYSQL_SOURCE_TEMPLATE, { table: 'orders' }, {}, '{}')).toThrow(/database/);
  });
});

it('binds a complete S3 key pair using the snapshot reader format', () => {
  expect(awsKeys({})).toBeNull();
  expect(() => awsKeys({ access_key: 'access' })).toThrow();
  expect(() => awsKeys({ secret_key: 'secret' })).toThrow();
  expect(awsKeys({ access_key: 'access', secret_key: 'secret' })).toEqual({
    kind: 'aws_keys', value: JSON.stringify({ access_key_id: 'access', secret_access_key: 'secret' }),
  });
});

it('keeps S3 prefix-only catalogs and resolves snapshot keys relative to the directory', () => {
  const template: ConnectorWizardTemplate = {
    s3Snapshot: true, configFields: ['bucket', 'prefix', 'object_key'].map(key => ({ key, label: key })),
    credentialFields: [], notes: [],
  };
  const config = (prefix: string, object_key: string) => buildSourceConfig(template, { bucket: 'orders', prefix, object_key }, {}, '{}');
  expect(config('daily/', '')).toEqual({ bucket: 'orders', prefix: 'daily/' });
  expect(config('', 'daily/a')).toEqual({ bucket: 'orders', sync: { object_key: 'daily/a' } });
  for (const prefix of ['daily', 'daily/']) {
    expect(config(prefix, '门店 01+a')).toEqual({ bucket: 'orders', sync: { object_key: 'daily/门店 01+a' } });
  }
  expect(() => config('daily', '/a')).toThrow();
});

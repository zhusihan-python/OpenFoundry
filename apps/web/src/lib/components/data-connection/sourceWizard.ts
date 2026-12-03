import type {
  CreateSourceRequest,
  Credential,
  SetCredentialRequest,
  Source,
} from '@/lib/api/data-connection';

import type { CredentialPanelField } from './CredentialsPanel';

export type ConfigPanelFieldKind = 'text' | 'number' | 'boolean' | 'json';

export interface ConfigPanelField {
  key: string;
  label: string;
  kind?: ConfigPanelFieldKind;
  required?: boolean;
  placeholder?: string;
  description?: string;
  defaultValue?: string;
}

export interface ConnectorWizardTemplate {
  configFields: ConfigPanelField[];
  credentialFields: CredentialPanelField[];
  notes: string[];
  /**
   * The two config fields that name the one table the source reads live. With
   * a table name they are written as `sync.<key> = { schema, name }` and the
   * config holds nothing else; without one they are left out.
   */
  table?: { key: string; schemaField: string; nameField: string; defaultSchema?: string };
  /**
   * `config`, the default, writes the credential fields into the source
   * config. `bound` keeps them out of it: the wizard saves them as the new
   * source's own credential once the source exists.
   */
  s3Snapshot?: boolean;
  credentials?: 'config' | 'bound' | 'aws_keys';
}

/** Both database sources use the service endpoint and a separately bound login. */
function tableSourceTemplate(
  tableKey: string,
  schemaField: ConfigPanelField,
  catalogExample: string,
  defaultSchema?: string,
): ConnectorWizardTemplate {
  return {
    configFields: [
      schemaField,
      {
        key: 'table',
        label: 'Table',
        placeholder: 'orders',
        description: 'The one table this source reads. Leave it empty to register only an inline catalog.',
      },
      {
        key: 'tables',
        label: 'Inline catalog tables',
        kind: 'json',
        placeholder: catalogExample,
        description: 'Optional JSON array used by discovery when a remote catalog endpoint is not configured.',
      },
    ],
    credentialFields: [
      { key: 'user', label: 'User', kind: 'username' },
      { key: 'password', label: 'Password', kind: 'password' },
    ],
    table: { key: tableKey, schemaField: schemaField.key, nameField: 'table', defaultSchema },
    credentials: 'bound',
    notes: [
      'The connector service supplies the connection endpoint for the table.',
      'The user and password are saved as the new source\'s password credential once the source exists; every read of the table uses that credential.',
      'Without a table, discovery lists the inline catalog.',
    ],
  };
}

export const POSTGRES_SOURCE_TEMPLATE = tableSourceTemplate(
  'postgres_table',
  { key: 'schema', label: 'Schema', placeholder: 'public', description: 'Schema of the table. Not used without one.' },
  '[{"selector":"public.orders","display_name":"Orders"}]',
  'public',
);

export const MYSQL_SOURCE_TEMPLATE = tableSourceTemplate(
  'mysql_table',
  {
    key: 'schema',
    label: 'Database (schema)',
    placeholder: 'sales',
    description: 'Enter the database configured for the MySQL connection when you specify a table.',
  },
  '[{"selector":"sales.orders","display_name":"Orders"}]',
);

export function initialConfigValues(template: ConnectorWizardTemplate) {
  const values: Record<string, string> = {};
  for (const field of template.configFields) {
    if (field.defaultValue !== undefined) values[field.key] = field.defaultValue;
  }
  return values;
}

function parseJsonField(field: ConfigPanelField, raw: string) {
  if (!raw.trim()) return undefined;
  try {
    return JSON.parse(raw);
  } catch {
    throw new Error(`${field.label} must be valid JSON.`);
  }
}

function coerceFieldValue(field: ConfigPanelField, raw: string) {
  if (field.kind === 'boolean') return raw === 'true';
  if (!raw.trim()) return undefined;
  if (field.kind === 'number') {
    const parsed = Number(raw);
    if (!Number.isFinite(parsed)) throw new Error(`${field.label} must be a number.`);
    return parsed;
  }
  if (field.kind === 'json') return parseJsonField(field, raw);
  return raw.trim();
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** Writes the template's table under `sync`, or leaves the config alone without a table name. */
function writeTable(
  config: Record<string, unknown>,
  table: NonNullable<ConnectorWizardTemplate['table']>,
  configValues: Record<string, string>,
) {
  const name = (configValues[table.nameField] ?? '').trim();
  if (!name) return;
  const others = Object.keys(config).filter((key) => key !== 'sync');
  if (others.length > 0) {
    throw new Error(
      `The config of a source with a table holds only the table. Clear the other settings (${others.join(', ')}), or clear the table to use them.`,
    );
  }
  const schema = (configValues[table.schemaField] ?? '').trim() || table.defaultSchema;
  if (!schema) throw new Error('Enter the database (schema) for this table.');
  const sync = isRecord(config.sync) ? config.sync : {};
  config.sync = { ...sync, [table.key]: { schema, name } };
}

export function buildSourceConfig(
  template: ConnectorWizardTemplate,
  configValues: Record<string, string>,
  credentialValues: Record<string, string>,
  advancedJson: string,
) {
  const config: Record<string, unknown> = {};
  for (const field of template.configFields) {
    if (field.key === template.table?.schemaField || field.key === template.table?.nameField) continue;
    if (template.s3Snapshot && field.key === 'object_key') continue;
    const raw = configValues[field.key] ?? '';
    const value = coerceFieldValue(field, raw);
    if (value !== undefined) config[field.key] = value;
  }
  if (!template.credentials || template.credentials === 'config') {
    for (const field of template.credentialFields) {
      const raw = credentialValues[field.key] ?? '';
      if (raw.trim()) config[field.key] = raw;
    }
  }
  const trimmedAdvanced = advancedJson.trim();
  if (trimmedAdvanced && trimmedAdvanced !== '{}') {
    let parsed: unknown;
    try {
      parsed = JSON.parse(trimmedAdvanced);
    } catch {
      throw new Error('Advanced config must be valid JSON.');
    }
    if (!isRecord(parsed)) {
      throw new Error('Advanced config must be a JSON object.');
    }
    Object.assign(config, parsed);
  }
  const objectKey = configValues.object_key;
  if (template.s3Snapshot && objectKey) {
    if (objectKey.startsWith('/')) throw new Error('Enter an object key relative to the prefix or bucket.');
    const { prefix, ...settings } = config;
    const extra = Object.keys(settings).filter((key) => !['bucket', 'sync', 'url'].includes(key));
    if (extra.length) throw new Error(`Clear these settings for a single-object snapshot: ${extra.join(', ')}.`);
    if (prefix !== undefined && typeof prefix !== 'string') throw new Error('Prefix must be a directory path.');
    if (prefix && settings.url) throw new Error('Use either Prefix or an advanced S3 URL for the directory.');
    if (settings.sync !== undefined && !isRecord(settings.sync)) throw new Error('Advanced sync must be an object.');
    const directory = prefix ? prefix.replace(/\/?$/, '/') : '';
    settings.sync = { ...settings.sync, object_key: directory + objectKey };
    return settings;
  }
  if (template.table) writeTable(config, template.table, configValues);
  return config;
}

export function requiredConfigMissing(template: ConnectorWizardTemplate, values: Record<string, string>) {
  return template.configFields.some((field) => field.required && !(values[field.key] ?? '').trim());
}

/**
 * Whether a template with a table would send an empty config: a PostgreSQL
 * source is its table or what its other settings say (an inline catalog), so
 * nothing is created until one of them is typed. A form that cannot be built
 * is not empty: the click on "Create source" shows why.
 */
export function emptySourceConfig(
  template: ConnectorWizardTemplate,
  configValues: Record<string, string>,
  advancedJson: string,
) {
  if (!template.table) return false;
  try {
    return Object.keys(buildSourceConfig(template, configValues, {}, advancedJson)).length === 0;
  } catch {
    return false;
  }
}

/** Why the typed login cannot be saved as a credential, or null when it can or when nothing was typed. */
export function loginProblem(credentialValues: Record<string, string>): string | null {
  const user = (credentialValues.user ?? '').trim();
  const hasPassword = (credentialValues.password ?? '').length > 0;
  if (user === '' && !hasPassword) return null;
  if (user === '') return 'Enter the user of the login, or clear its password.';
  if (!hasPassword) return 'Enter the password of the login, or clear its user.';
  return null;
}

/**
 * The login of a table source as the service reads it: a `password` credential
 * whose value is the JSON `{"username":…,"password":…}`. It is the only place
 * the user and the password go. Null when nothing was typed; a login missing
 * one of the two is refused before any request is made.
 */
export function tableLogin(credentialValues: Record<string, string>): SetCredentialRequest | null {
  const problem = loginProblem(credentialValues);
  if (problem) throw new Error(problem);
  const user = (credentialValues.user ?? '').trim();
  const password = credentialValues.password ?? '';
  if (user === '' && password === '') return null;
  return { kind: 'password', value: JSON.stringify({ username: user, password }) };
}

export function awsKeysProblem(values: Record<string, string>): string | null {
  const access = Boolean(values.access_key?.trim());
  const secret = Boolean(values.secret_key);
  return access === secret ? null : 'Enter both the access key and secret key, or clear both.';
}

export function awsKeys(values: Record<string, string>): SetCredentialRequest | null {
  const problem = awsKeysProblem(values);
  if (problem) throw new Error(problem);
  const access = values.access_key?.trim();
  if (!access) return null;
  return { kind: 'aws_keys', value: JSON.stringify({ access_key_id: access, secret_access_key: values.secret_key }) };
}

/** The calls the wizard makes between creating a source and using it. */
export interface SourceCreateApi {
  createSource(body: CreateSourceRequest): Promise<Source>;
  setCredential(sourceId: string, body: SetCredentialRequest): Promise<Credential>;
}

export type SourceCredentialState =
  | { status: 'saving' }
  | { status: 'bound'; credential: Credential }
  | { status: 'not_saved' }
  | { status: 'failed'; message: string };

/**
 * Creates the source, then saves `login` as the credential of the source that
 * was created — of no other. A create that fails throws and nothing is bound.
 * A create that succeeds is reported through `onCreated` before the login is
 * saved, so the caller holds the new source's id whatever happens next: a
 * login that is not saved is the returned state, never a throw, and a retry
 * is `bindSourceCredential` on that same id — it does not create a source.
 */
export async function createSourceWithCredential(
  api: SourceCreateApi,
  request: CreateSourceRequest,
  login: SetCredentialRequest | null,
  onCreated: (source: Source) => void = () => {},
): Promise<SourceCredentialState> {
  const source = await api.createSource(request);
  onCreated(source);
  if (!login) return { status: 'not_saved' };
  return bindSourceCredential(api, source.id, login);
}

/** Saves the login on the given source. A failure is the returned state: the source exists either way. */
export async function bindSourceCredential(
  api: Pick<SourceCreateApi, 'setCredential'>,
  sourceId: string,
  login: SetCredentialRequest,
): Promise<SourceCredentialState> {
  try {
    return { status: 'bound', credential: await api.setCredential(sourceId, login) };
  } catch (cause) {
    const message = cause instanceof Error ? cause.message : '';
    return { status: 'failed', message: message || 'The service did not accept the credential.' };
  }
}

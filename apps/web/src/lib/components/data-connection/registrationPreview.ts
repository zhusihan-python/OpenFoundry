import {
  dataConnection,
  type ConnectionRegistration,
  type ConnectorCapability,
  type DiscoveredSource,
  type RegistrationQueryResponse,
  type Source,
} from '@/lib/api/data-connection';

/**
 * Rows one preview asks for. The service clamps a limit to 1..500; a preview
 * is a sample of the table, so it stays small however wide the table is.
 */
export const REGISTRATION_PREVIEW_LIMIT = 25;

export interface RegistrationPreviewRequest {
  sourceId: string;
  registrationId: string;
}

type ConfiguredSource = Pick<Source, 'name' | 'connector_type' | 'config'>;
type RegisteredRow = Pick<ConnectionRegistration, 'selector'>;

function isPostgresSource(source: ConfiguredSource): boolean {
  return ['postgresql', 'postgres'].includes(source.connector_type.trim().toLowerCase());
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function hasOnlyKeys(record: Record<string, unknown>, ...allowed: string[]): boolean {
  return Object.keys(record).every((key) => allowed.includes(key));
}

function isName(value: unknown): value is string {
  return typeof value === 'string' && value.trim() !== '';
}

/**
 * The one table a PostgreSQL source reads live: the `sync.postgres_table` of
 * its config. Null for every other source.
 *
 * Mirrors what the service's `ParsePostgresSnapshotSource` accepts, because
 * that is what decides whether the registration query reads a table at all:
 * a `postgresql` / `postgres` source whose config holds `sync` and nothing
 * else, a `sync` that holds the table and nothing else but the optional
 * `admission`, and a table that is a schema and a name.
 */
export function postgresTableOf(source: ConfiguredSource): { schema: string; name: string } | null {
  if (!isPostgresSource(source) || !isRecord(source.config) || !hasOnlyKeys(source.config, 'sync')) {
    return null;
  }
  const sync = source.config.sync;
  if (!isRecord(sync) || !hasOnlyKeys(sync, 'postgres_table', 'admission')) return null;
  const table = sync.postgres_table;
  if (!isRecord(table) || !hasOnlyKeys(table, 'schema', 'name')) return null;
  const { schema, name } = table;
  if (!isName(schema) || !isName(name)) return null;
  return { schema, name };
}

/**
 * Whether "Preview data" applies to a registered row. It does when the row's
 * source is a configured PostgreSQL table and the row's selector designates
 * that table, as the service's own check accepts one: the table's qualified
 * name, or a selector the source exposes for it — which for a table source
 * (a config without collections) is the source's name.
 *
 * The table read is always the configured one. A selector is never taken for
 * a table name, a source's name is not assumed to be its table, and neither
 * `registration_mode` nor discovery's `supports_zero_copy` decides anything.
 */
export function canPreviewRegistration(source: ConfiguredSource, registration: RegisteredRow): boolean {
  const table = postgresTableOf(source);
  if (!table) return false;
  return registration.selector === `${table.schema}.${table.name}` || registration.selector === source.name;
}

// What the source detail page says of a PostgreSQL source: its Capabilities tab
// and the entries of its discovery table. Both are read off the configuration
// alone, as the preview eligibility above is. The service's answers are not
// specific to the source here: the connector contract describes every
// PostgreSQL source alike, and discovery answers the connector type's flags.

/** `table` for a source that reads one configured table, `catalog` for one that only offers names to register. Null for every other connector. */
export function postgresSourceKind(source: ConfiguredSource): 'table' | 'catalog' | null {
  if (!isPostgresSource(source)) return null;
  return postgresTableOf(source) ? 'table' : 'catalog';
}

/** The description of the Capabilities tab, in place of the connector's generic one. Null for every other connector. */
export function postgresCapabilityDescription(source: ConfiguredSource): string | null {
  if (!isPostgresSource(source)) return null;
  const table = postgresTableOf(source);
  if (!table) {
    return 'Register catalog entries in the Registrations tab. To preview PostgreSQL rows, configure a source table.';
  }
  return `Register ${table.schema}.${table.name} to preview rows from PostgreSQL. Reading requires valid credentials and network access.`;
}

/**
 * The line the Bulk register dialog adds when every selected entry of a
 * PostgreSQL source is a catalog entry: a name that can be registered but,
 * as long as the source has no table of its own, never previewed. Null for
 * a selection with the configured table in it, for no selection, and for
 * every other connector.
 */
export function bulkRegisterCatalogNote(
  source: ConfiguredSource,
  selection: Pick<DiscoveredSource, 'selector'>[],
): string | null {
  if (!isPostgresSource(source) || selection.length === 0) return null;
  if (selection.some((entry) => canPreviewRegistration(source, entry))) return null;
  const subject = selection.length === 1 ? 'This catalog entry can' : 'These catalog entries can';
  return `${subject} be registered. To preview PostgreSQL rows, configure a source table.`;
}

/** The chips of the Capabilities tab: no virtual tables for a PostgreSQL source, which has none on this page. */
export function capabilityChipsOf(
  source: ConfiguredSource,
  capabilities: ConnectorCapability[],
): ConnectorCapability[] {
  return isPostgresSource(source) ? capabilities.filter((item) => item !== 'virtual_table') : capabilities;
}

export interface DiscoveredEntryLabels {
  /** The chips of the entry's Mode cell. */
  modes: string[];
  /** The line under the entry's name; empty where there is none. */
  note: string;
}

/**
 * How the discovery table shows an entry. Of every connector but PostgreSQL
 * that is what the service reports of it, `supports_zero_copy` and
 * `supports_sync`, and no line under the name. Discovery answers for a
 * PostgreSQL source with the connector type's flags. Only the entry whose
 * registration carries "Preview data" (`canPreviewRegistration`) reads a table,
 * in `sync` mode; every other entry is a name that can only be registered.
 */
export function discoveredEntryLabels(
  source: ConfiguredSource,
  entry: Pick<DiscoveredSource, 'selector' | 'supports_sync' | 'supports_zero_copy'>,
): DiscoveredEntryLabels {
  if (isPostgresSource(source)) {
    const table = canPreviewRegistration(source, entry) ? postgresTableOf(source) : null;
    return table
      ? { modes: ['sync'], note: `Configured table ${table.schema}.${table.name}: register it to get "Preview data" on its registration.` }
      : { modes: [], note: 'Catalog entry: registrable only. No table is read for it, so there is no preview.' };
  }
  const modes: string[] = [];
  if (entry.supports_zero_copy) modes.push('zero-copy');
  if (entry.supports_sync !== false) modes.push('sync');
  return { modes, note: '' };
}

/** Added to the result line of Discover on a PostgreSQL source. */
export const POSTGRES_DISCOVERY_PROVENANCE = "The list comes from this source's configuration; the database was not contacted.";

/** The mutation behind the "Preview data" buttons: one read per click. */
export const registrationPreviewMutation = {
  mutationFn: (request: RegistrationPreviewRequest) =>
    dataConnection.queryRegistration(request.sourceId, request.registrationId, REGISTRATION_PREVIEW_LIMIT),
};

/** What `useMutation` reports: the state of the latest request made, none if none was. */
export interface RegistrationPreviewResult {
  /** The request that `isPending`, `data` and `error` belong to. */
  variables: RegistrationPreviewRequest | undefined;
  isPending: boolean;
  data: RegistrationQueryResponse | undefined;
  error: Error | null;
}

export type RegistrationPreviewView =
  | { status: 'idle' }
  | { status: 'loading' }
  | { status: 'error'; message: string }
  | { status: 'ready'; response: RegistrationQueryResponse };

/**
 * What the row of `request` shows for a preview state.
 *
 * The buttons of the registrations table share one state, and it always
 * belongs to the latest request made from any of them. A row therefore shows
 * the state only when that request is its own, made for this source and this
 * registration: rows read for another registration, another source or an
 * earlier click never appear under it. A request in flight holds no rows, so
 * a repeated click, a retry included, replaces the previous rows with the
 * loading state until it answers.
 */
export function registrationPreviewView(
  result: RegistrationPreviewResult,
  request: RegistrationPreviewRequest,
): RegistrationPreviewView {
  const { variables } = result;
  if (!variables || variables.sourceId !== request.sourceId || variables.registrationId !== request.registrationId) {
    return { status: 'idle' };
  }
  if (result.isPending) return { status: 'loading' };
  if (result.error) return { status: 'error', message: result.error.message || 'Preview failed' };
  if (result.data) return { status: 'ready', response: result.data };
  return { status: 'idle' };
}

export interface PreviewCell {
  text: string;
  /** The value is JSON `null`, or the row has no such column. */
  isNull: boolean;
  /** The digits are not the stored ones: an integer beyond what JSON keeps exact in the browser. */
  isRounded: boolean;
}

/**
 * The text of one data cell. `0`, `false` and an empty string are values and
 * are shown as themselves; only `null` is marked as null.
 */
export function previewCell(value: unknown): PreviewCell {
  if (value === null || value === undefined) return { text: 'null', isNull: true, isRounded: false };
  if (typeof value === 'number') {
    return { text: String(value), isNull: false, isRounded: Number.isInteger(value) && !Number.isSafeInteger(value) };
  }
  return { text: typeof value === 'string' ? value : JSON.stringify(value), isNull: false, isRounded: false };
}

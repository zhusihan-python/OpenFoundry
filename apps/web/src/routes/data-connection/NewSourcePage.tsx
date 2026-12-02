import { useConnectorCatalog } from './useConnectorCatalog';
import { useMemo, useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import { CredentialsPanel } from '@/lib/components/data-connection/CredentialsPanel';
import { SourceCredentialPanel } from '@/lib/components/data-connection/SourceCredentialPanel';
import { TestConnectionPanel } from '@/lib/components/data-connection/TestConnectionPanel';
import {
  buildSourceConfig,
  bindSourceCredential,
  createSourceWithCredential,
  emptySourceConfig,
  initialConfigValues,
  loginProblem,
  POSTGRES_SOURCE_TEMPLATE,
  requiredConfigMissing,
  tableLogin,
  type ConfigPanelField,
  type ConnectorWizardTemplate,
  type SourceCredentialState,
} from '@/lib/components/data-connection/sourceWizard';
import {
  CONNECTOR_FAMILY_ORDER,
  capabilityLabel,
  dataConnection,
  filterCatalog,
  type ConnectorCatalogEntry,
  type ConnectorFamily,
  type DiscoveredSource,
  type SetCredentialRequest,
  type SourceWorker,
  type TestConnectionResult,
} from '@/lib/api/data-connection';

type Step = 'connector' | 'configure' | 'validate';

const STEP_LABELS: { key: Step; label: string }[] = [
  { key: 'connector', label: 'Connector' },
  { key: 'configure', label: 'Configure' },
  { key: 'validate', label: 'Test' },
];

const FAMILY_BY_TYPE: Record<string, ConnectorFamily> = {
  adls: 'Storage',
  azure_blob: 'Storage',
  csv: 'Storage',
  excel: 'Storage',
  gcs: 'Storage',
  generic: 'Storage',
  google_cloud_storage: 'Storage',
  json: 'Storage',
  onelake: 'Storage',
  open_table_catalog: 'Storage',
  parquet: 'Storage',
  s3: 'Storage',
  sftp: 'Storage',
  bigquery: 'SaaS',
  databricks: 'SaaS',
  graphql: 'API',
  iot: 'Streaming',
  kafka: 'Streaming',
  kinesis: 'Streaming',
  ldap: 'SaaS',
  power_bi: 'SaaS',
  rest_api: 'API',
  salesforce: 'SaaS',
  sap: 'SaaS',
  snowflake: 'SaaS',
  tableau: 'SaaS',
  jdbc: 'RDBMS',
  mssql: 'RDBMS',
  mysql: 'RDBMS',
  odbc: 'RDBMS',
  oracle: 'RDBMS',
  postgres: 'RDBMS',
  postgresql: 'RDBMS',
};

const SQL_FIELDS: ConfigPanelField[] = [
  { key: 'host', label: 'Host', required: true, placeholder: 'warehouse.internal' },
  { key: 'port', label: 'Port', kind: 'number', placeholder: '5432' },
  { key: 'database', label: 'Database', placeholder: 'analytics' },
  { key: 'schema', label: 'Schema', placeholder: 'public' },
  {
    key: 'tables',
    label: 'Inline catalog tables',
    kind: 'json',
    placeholder: '[{"selector":"public.orders","display_name":"Orders"}]',
    description: 'Optional JSON array used by discovery when a remote catalog endpoint is not configured.',
  },
];

const SQL_CREDENTIALS: ConnectorWizardTemplate['credentialFields'] = [
  { key: 'user', label: 'User', kind: 'username', requiredForTest: true },
  { key: 'password', label: 'Password', kind: 'password', requiredForTest: true },
];

/** The sentence of the credentials panel for a template whose values become the source's credential. */
const BOUND_CREDENTIALS_NOTE =
  "Saved as the new source's own credential once the source is created, and never written to its config. Masked in the form.";

const DEFAULT_TEMPLATE: ConnectorWizardTemplate = {
  configFields: [
    { key: 'base_url', label: 'Base URL', placeholder: 'https://connector.example.com' },
    {
      key: 'tables',
      label: 'Inline catalog',
      kind: 'json',
      placeholder: '[{"selector":"default.orders","display_name":"Orders"}]',
      description: 'Optional JSON array for discovery and bulk registration.',
    },
  ],
  credentialFields: [
    { key: 'api_key', label: 'API key', kind: 'api_key', requiredForTest: false },
  ],
  notes: ['Use the advanced JSON editor for connector-specific keys that are not listed here.'],
};

const TEMPLATES: Record<string, ConnectorWizardTemplate> = {
  s3: {
    configFields: [
      { key: 'bucket', label: 'Bucket', required: true, placeholder: 'company-raw-data' },
      { key: 'prefix', label: 'Prefix', placeholder: 'landing/orders/' },
      { key: 'region', label: 'Region', placeholder: 'us-east-1' },
      { key: 'endpoint_url', label: 'Endpoint URL', placeholder: 'https://s3.us-east-1.amazonaws.com' },
      {
        key: 'tables',
        label: 'Inline catalog tables',
        kind: 'json',
        placeholder: '[{"selector":"raw.orders","path":"s3://company-raw-data/orders/"}]',
      },
    ],
    credentialFields: [
      { key: 'access_key', label: 'Access key', kind: 'aws_access_key', requiredForTest: false },
      { key: 'secret_key', label: 'Secret key', kind: 'aws_secret_key', requiredForTest: false },
    ],
    notes: ['S3 can discover inline table definitions immediately, or use bucket and prefix for file sync setup.'],
  },
  gcs: {
    configFields: [
      { key: 'bucket', label: 'Bucket', required: true, placeholder: 'company-raw-data' },
      { key: 'prefix', label: 'Prefix', placeholder: 'landing/orders/' },
      {
        key: 'application_default',
        label: 'Use application default credentials',
        kind: 'boolean',
        defaultValue: 'false',
      },
    ],
    credentialFields: [
      { key: 'access_token', label: 'Access token', kind: 'oauth_token', requiredForTest: false },
      {
        key: 'service_account_json',
        label: 'Service account JSON',
        kind: 'service_account_json',
        multiline: true,
        requiredForTest: false,
      },
    ],
    notes: ['GCS requires a bucket plus an access token, service account JSON, or application default credentials.'],
  },
  google_cloud_storage: {
    configFields: [
      { key: 'bucket', label: 'Bucket', required: true, placeholder: 'company-raw-data' },
      { key: 'prefix', label: 'Prefix', placeholder: 'landing/orders/' },
      {
        key: 'application_default',
        label: 'Use application default credentials',
        kind: 'boolean',
        defaultValue: 'false',
      },
    ],
    credentialFields: [
      { key: 'access_token', label: 'Access token', kind: 'oauth_token', requiredForTest: false },
      {
        key: 'service_account_json',
        label: 'Service account JSON',
        kind: 'service_account_json',
        multiline: true,
        requiredForTest: false,
      },
    ],
    notes: ['GCS requires a bucket plus an access token, service account JSON, or application default credentials.'],
  },
  onelake: {
    configFields: [
      { key: 'workspace', label: 'Workspace', required: true, placeholder: 'Finance' },
      { key: 'lakehouse', label: 'Lakehouse', required: true, placeholder: 'OperationsLakehouse' },
      { key: 'path', label: 'Path', placeholder: 'Tables/orders' },
    ],
    credentialFields: [
      { key: 'oauth_token', label: 'OAuth token', kind: 'oauth_token', requiredForTest: false },
    ],
    notes: ['OneLake sources usually route through ABFS-compatible paths and OAuth credentials.'],
  },
  azure_blob: {
    configFields: [
      { key: 'account_name', label: 'Account name', required: true, placeholder: 'storageacct' },
      { key: 'container', label: 'Container', placeholder: 'landing' },
      { key: 'prefix', label: 'Prefix', placeholder: 'orders/' },
    ],
    credentialFields: [
      { key: 'account_key', label: 'Account key', kind: 'aws_secret_key', requiredForTest: false },
      { key: 'sas_token', label: 'SAS token', kind: 'api_key', requiredForTest: false },
    ],
    notes: ['Use either an account key, a SAS token, or OAuth in advanced JSON.'],
  },
  adls: {
    configFields: [
      { key: 'account_name', label: 'Account name', required: true, placeholder: 'datalakeacct' },
      { key: 'filesystem', label: 'Filesystem', placeholder: 'raw' },
      { key: 'path', label: 'Path', placeholder: 'orders/' },
    ],
    credentialFields: [
      { key: 'account_key', label: 'Account key', kind: 'aws_secret_key', requiredForTest: false },
      { key: 'oauth_token', label: 'OAuth token', kind: 'oauth_token', requiredForTest: false },
    ],
    notes: ['ADLS supports filesystem paths and private network routing through an agent.'],
  },
  postgresql: POSTGRES_SOURCE_TEMPLATE,
  postgres: POSTGRES_SOURCE_TEMPLATE,
  mysql: {
    configFields: SQL_FIELDS,
    credentialFields: SQL_CREDENTIALS,
    notes: ['MySQL uses the shared SQL connector contract with host-based discovery.'],
  },
  mssql: {
    configFields: [
      { key: 'host', label: 'Host', required: true, placeholder: 'sqlserver.internal' },
      { key: 'port', label: 'Port', kind: 'number', placeholder: '1433' },
      { key: 'database', label: 'Database', placeholder: 'analytics' },
      { key: 'schema', label: 'Schema', placeholder: 'dbo' },
    ],
    credentialFields: SQL_CREDENTIALS,
    notes: ['SQL Server sources can use direct egress or connector-agent routing.'],
  },
  snowflake: {
    configFields: [
      { key: 'account', label: 'Account', required: true, placeholder: 'xy12345.us-east-1' },
      { key: 'warehouse', label: 'Warehouse', placeholder: 'COMPUTE_WH' },
      { key: 'database', label: 'Database', placeholder: 'ANALYTICS' },
      { key: 'schema', label: 'Schema', placeholder: 'PUBLIC' },
      { key: 'role', label: 'Role', placeholder: 'TRANSFORMER' },
    ],
    credentialFields: [
      { key: 'user', label: 'User', kind: 'username', requiredForTest: true },
      { key: 'private_key', label: 'Private key', kind: 'private_key', multiline: true, requiredForTest: false },
      { key: 'oauth_token', label: 'OAuth token', kind: 'oauth_token', requiredForTest: false },
    ],
    notes: ['Use either key-pair JWT or OAuth credentials for live tests.'],
  },
  bigquery: {
    configFields: [
      { key: 'project_id', label: 'Project ID', required: true, placeholder: 'company-analytics' },
      { key: 'dataset', label: 'Dataset', placeholder: 'warehouse' },
      { key: 'location', label: 'Location', placeholder: 'US' },
    ],
    credentialFields: [
      {
        key: 'service_account_json',
        label: 'Service account JSON',
        kind: 'service_account_json',
        multiline: true,
        requiredForTest: false,
      },
      { key: 'access_token', label: 'Access token', kind: 'oauth_token', requiredForTest: false },
    ],
    notes: ['BigQuery needs a project id plus service account JSON or a bearer token for query execution.'],
  },
  salesforce: {
    configFields: [
      { key: 'instance_url', label: 'Instance URL', required: true, placeholder: 'https://example.my.salesforce.com' },
      { key: 'api_version', label: 'API version', placeholder: 'v61.0' },
    ],
    credentialFields: [
      { key: 'access_token', label: 'Access token', kind: 'oauth_token', requiredForTest: true },
    ],
    notes: ['Salesforce discovery uses the instance URL and OAuth access token.'],
  },
  rest_api: {
    configFields: [
      { key: 'base_url', label: 'URL', required: true, placeholder: 'https://api.example.com/orders' },
      { key: 'method', label: 'Method', defaultValue: 'GET', placeholder: 'GET' },
      {
        key: 'headers',
        label: 'Headers JSON',
        kind: 'json',
        placeholder: '{"Accept":"application/json"}',
      },
      { key: 'records_path', label: 'Records path', placeholder: 'data.items' },
    ],
    credentialFields: [
      { key: 'auth_header', label: 'Authorization header', kind: 'auth_header', placeholder: 'Bearer ...' },
      { key: 'api_key', label: 'API key', kind: 'api_key' },
    ],
    notes: ['REST API sources can be tested with URL, method, headers, and an optional auth header.'],
  },
  graphql: {
    configFields: [
      { key: 'base_url', label: 'GraphQL endpoint', required: true, placeholder: 'https://api.example.com/graphql' },
      {
        key: 'query',
        label: 'Query',
        placeholder: 'query Orders { orders { id updatedAt } }',
        description: 'Paste the query text, or use advanced JSON for variables.',
      },
    ],
    credentialFields: [
      { key: 'auth_header', label: 'Authorization header', kind: 'auth_header', placeholder: 'Bearer ...' },
    ],
    notes: ['GraphQL connectors use a query endpoint plus optional authorization headers.'],
  },
  kafka: {
    configFields: [
      { key: 'bootstrap_servers', label: 'Bootstrap servers', required: true, placeholder: 'broker-1:9092,broker-2:9092' },
      { key: 'topic', label: 'Topic', required: true, placeholder: 'orders.raw' },
      { key: 'consumer_group', label: 'Consumer group', placeholder: 'openfoundry-orders' },
      { key: 'auto_offset_reset', label: 'Offset reset', defaultValue: 'latest', placeholder: 'latest' },
    ],
    credentialFields: [
      { key: 'username', label: 'Username', kind: 'username', requiredForTest: false },
      { key: 'password', label: 'Password', kind: 'password', requiredForTest: false },
    ],
    notes: ['For streaming-first Kafka setup, use the dedicated streaming source wizard from Data Connection.'],
  },
  kinesis: {
    configFields: [
      { key: 'stream_name', label: 'Stream name', required: true, placeholder: 'orders-raw' },
      { key: 'region', label: 'Region', required: true, placeholder: 'us-east-1' },
      { key: 'shard_iterator_type', label: 'Shard iterator', defaultValue: 'LATEST', placeholder: 'LATEST' },
    ],
    credentialFields: [
      { key: 'access_key', label: 'Access key', kind: 'aws_access_key', requiredForTest: false },
      { key: 'secret_key', label: 'Secret key', kind: 'aws_secret_key', requiredForTest: false },
    ],
    notes: ['For streaming-first Kinesis setup, use the dedicated streaming source wizard from Data Connection.'],
  },
  iot: {
    configFields: [
      { key: 'broker_host', label: 'Broker host', required: true, placeholder: 'mqtt.example.com' },
      { key: 'topic', label: 'Topic', required: true, placeholder: 'sensors/#' },
      { key: 'tls', label: 'Use TLS', kind: 'boolean', defaultValue: 'true' },
    ],
    credentialFields: [
      { key: 'username', label: 'Username', kind: 'username', requiredForTest: false },
      { key: 'password', label: 'Password', kind: 'password', requiredForTest: false },
    ],
    notes: ['IoT sources support topic discovery and private broker connectivity through an agent.'],
  },
};

function catalogFamily(entry: ConnectorCatalogEntry): ConnectorFamily | 'Other' {
  if (entry.family) return entry.family;
  return FAMILY_BY_TYPE[entry.type] ?? 'Other';
}

function templateFor(entry: ConnectorCatalogEntry): ConnectorWizardTemplate {
  return TEMPLATES[entry.type] ?? DEFAULT_TEMPLATE;
}

export function NewSourcePage() {
  const catalog = useConnectorCatalog();
  const [query, setQuery] = useState('');
  const [familyFilter, setFamilyFilter] = useState<ConnectorFamily | 'All'>('All');
  const [step, setStep] = useState<Step>('connector');
  const [selected, setSelected] = useState<ConnectorCatalogEntry | null>(null);
  const [name, setName] = useState('');
  const [worker, setWorker] = useState<SourceWorker>('foundry');
  const [configValues, setConfigValues] = useState<Record<string, string>>({});
  const [credentialValues, setCredentialValues] = useState<Record<string, string>>({});
  const [advancedJson, setAdvancedJson] = useState('{}');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [createdSourceId, setCreatedSourceId] = useState<string | null>(null);
  // The login typed for the created source, and what became of saving it on that source.
  const [login, setLogin] = useState<SetCredentialRequest | null>(null);
  const [credentialState, setCredentialState] = useState<SourceCredentialState | null>(null);
  const [testResult, setTestResult] = useState<TestConnectionResult | null>(null);
  const [discovered, setDiscovered] = useState<DiscoveredSource[]>([]);
  const [selectedSelectors, setSelectedSelectors] = useState<Record<string, boolean>>({});
  const navigate = useNavigate();

  const filtered = useMemo(
    () => {
      const hasPostgreSQL = catalog.some((entry) => entry.type === 'postgresql');
      return filterCatalog(catalog, query).filter((entry) =>
        !(hasPostgreSQL && entry.type === 'postgres') && (familyFilter === 'All' || catalogFamily(entry) === familyFilter),
      );
    },
    [catalog, query, familyFilter],
  );

  const grouped = useMemo(() => {
    const map = new Map<ConnectorFamily | 'Other', ConnectorCatalogEntry[]>();
    for (const entry of filtered) {
      const key = catalogFamily(entry);
      const list = map.get(key) ?? [];
      list.push(entry);
      map.set(key, list);
    }
    const ordered: { family: ConnectorFamily | 'Other'; entries: ConnectorCatalogEntry[] }[] = [];
    for (const family of CONNECTOR_FAMILY_ORDER) {
      const entries = map.get(family);
      if (entries) ordered.push({ family, entries });
    }
    const other = map.get('Other');
    if (other) ordered.push({ family: 'Other', entries: other });
    return ordered;
  }, [filtered]);

  const selectedTemplate = selected ? templateFor(selected) : DEFAULT_TEMPLATE;
  const canConfigure = Boolean(selected);
  const bindsCredential = selectedTemplate.credentials === 'bound';
  // Why the typed login cannot be saved, while it cannot.
  const credentialIssue = bindsCredential ? loginProblem(credentialValues) : null;
  // A PostgreSQL source is its table or its inline catalog: nothing is created until one of them is typed.
  const sourceEmpty = Boolean(selectedTemplate.table) && emptySourceConfig(selectedTemplate, configValues, advancedJson);
  const canCreate =
    Boolean(selected && name.trim()) &&
    !requiredConfigMissing(selectedTemplate, configValues) &&
    !credentialIssue &&
    !sourceEmpty &&
    !createdSourceId;
  // A login that was not saved is not passed over: nothing runs against the source until a retry saves it.
  const credentialUnsaved = credentialState?.status === 'failed';

  function pick(entry: ConnectorCatalogEntry) {
    if (!entry.available) return;
    const template = templateFor(entry);
    setSelected(entry);
    setName(`${entry.name} source`);
    setWorker(entry.workers.includes('foundry') ? 'foundry' : entry.workers[0] ?? 'foundry');
    setConfigValues(initialConfigValues(template));
    setCredentialValues({});
    setAdvancedJson('{}');
    setError('');
    setCreatedSourceId(null);
    setLogin(null);
    setCredentialState(null);
    setTestResult(null);
    setDiscovered([]);
    setSelectedSelectors({});
    setStep('configure');
  }

  function patchConfigValue(key: string, value: string) {
    setConfigValues((prev) => ({ ...prev, [key]: value }));
  }

  function patchCredentialValue(key: string, value: string) {
    setCredentialValues((prev) => ({ ...prev, [key]: value }));
  }

  async function createSource() {
    if (!selected) return;
    setBusy(true);
    setError('');
    try {
      // Both are settled before anything is sent: a form that cannot be sent leaves no source behind.
      const config = buildSourceConfig(selectedTemplate, configValues, credentialValues, advancedJson);
      if (selected.type === 'kafka' && !('topics' in config) && typeof config.topic === 'string') {
        config.topics = [config.topic];
      }
      const typedLogin = bindsCredential ? tableLogin(credentialValues) : null;
      const state = await createSourceWithCredential(
        dataConnection,
        { name: name.trim(), connector_type: selected.type, worker, config },
        typedLogin,
        (created) => {
          // Held from the moment the source exists, so a login that is not saved can be retried on it.
          setLogin(typedLogin);
          setCreatedSourceId(created.id);
          setCredentialState(typedLogin ? { status: 'saving' } : { status: 'not_saved' });
          setStep('validate');
        },
      );
      setCredentialState(state);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : 'Create failed');
    } finally {
      setBusy(false);
    }
  }

  async function retryCredential() {
    if (!createdSourceId || !login) return;
    setBusy(true);
    setCredentialState({ status: 'saving' });
    setCredentialState(await bindSourceCredential(dataConnection, createdSourceId, login));
    setBusy(false);
  }

  async function testConnection() {
    if (!createdSourceId) return;
    setBusy(true);
    setError('');
    try {
      setTestResult(await dataConnection.testConnection(createdSourceId));
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : 'Test failed');
    } finally {
      setBusy(false);
    }
  }

  async function discover() {
    if (!createdSourceId) return;
    setBusy(true);
    setError('');
    try {
      const res = await dataConnection.discoverSources(createdSourceId);
      setDiscovered(res.sources);
      const next: Record<string, boolean> = {};
      for (const source of res.sources) next[source.selector] = false;
      setSelectedSelectors(next);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : 'Discover failed');
    } finally {
      setBusy(false);
    }
  }

  async function bulkRegister() {
    if (!createdSourceId) return;
    const items = discovered
      .filter((source) => selectedSelectors[source.selector])
      .map((source) => ({ selector: source.selector, source_kind: source.source_kind ?? undefined }));
    if (items.length === 0) {
      setError('Select at least one selector to register.');
      return;
    }
    setBusy(true);
    setError('');
    try {
      await dataConnection.bulkRegister(createdSourceId, items);
      navigate(`/data-connection/sources/${createdSourceId}`);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : 'Register failed');
    } finally {
      setBusy(false);
    }
  }

  function renderStepButton(item: { key: Step; label: string }, index: number) {
    const isActive = item.key === step;
    const isEnabled =
      item.key === 'connector' ||
      (item.key === 'configure' && canConfigure) ||
      (item.key === 'validate' && Boolean(createdSourceId));

    return (
      <button
        key={item.key}
        type="button"
        onClick={() => {
          if (isEnabled) setStep(item.key);
        }}
        disabled={!isEnabled}
        className={isActive ? 'of-button of-button--primary' : 'of-button'}
        style={{ justifyContent: 'flex-start' }}
      >
        {index + 1}. {item.label}
      </button>
    );
  }

  return (
    <section className="of-page" style={{ padding: 24, display: 'grid', gap: 16 }}>
      <Link to="/data-connection" style={{ color: 'var(--text-muted)', fontSize: 13 }}>
        Back to sources
      </Link>

      <header style={{ display: 'flex', justifyContent: 'space-between', gap: 16, alignItems: 'flex-start' }}>
        <div>
          <h1 className="of-heading-xl">New source</h1>
          <p className="of-text-muted" style={{ marginTop: 4 }}>
            Pick a connector, configure access, create the source, then test and register discovered assets.
          </p>
        </div>
        {createdSourceId ? (
          <Link to={`/data-connection/sources/${createdSourceId}`} className="of-button">
            Source detail
          </Link>
        ) : null}
      </header>

      <nav className="of-toolbar" aria-label="New source steps" style={{ justifyContent: 'flex-start', flexWrap: 'wrap' }}>
        {STEP_LABELS.map(renderStepButton)}
      </nav>

      {error ? (
        <div className="of-status-danger" style={{ padding: '10px 14px', borderRadius: 'var(--radius-md)', fontSize: 13 }}>
          {error}
        </div>
      ) : null}

      {step === 'connector' ? (
        <>
          <section className="of-panel" style={{ padding: 16, display: 'grid', gap: 12 }}>
            <div style={{ display: 'flex', justifyContent: 'space-between', gap: 12, alignItems: 'flex-end', flexWrap: 'wrap' }}>
              <div>
                <p className="of-eyebrow">Connector gallery</p>
                <p className="of-text-muted" style={{ margin: '4px 0 0', fontSize: 12 }}>
                  Search by connector, type, or capability.
                </p>
              </div>
              <div style={{ display: 'flex', gap: 6, flex: '1 1 420px', maxWidth: 620 }}>
                <input
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                  placeholder="Search connectors"
                  className="of-input"
                  style={{ flex: 1, minWidth: 180 }}
                />
                <select
                  value={familyFilter}
                  onChange={(event) => setFamilyFilter(event.target.value as ConnectorFamily | 'All')}
                  className="of-input"
                  style={{ maxWidth: 180 }}
                >
                  <option value="All">All families</option>
                  {CONNECTOR_FAMILY_ORDER.map((family) => (
                    <option key={family} value={family}>
                      {family}
                    </option>
                  ))}
                </select>
              </div>
            </div>
          </section>

          {grouped.map(({ family, entries }) => (
            <section key={family} className="of-panel" style={{ padding: 16, display: 'grid', gap: 10 }}>
              <p className="of-eyebrow">{family}</p>
              <ul
                style={{
                  margin: 0,
                  paddingLeft: 0,
                  listStyle: 'none',
                  display: 'grid',
                  gap: 8,
                  gridTemplateColumns: 'repeat(auto-fill, minmax(280px, 1fr))',
                }}
              >
                {entries.map((entry) => (
                  <li key={entry.type}>
                    <button
                      type="button"
                      onClick={() => pick(entry)}
                      disabled={!entry.available}
                      style={{
                        width: '100%',
                        minHeight: 136,
                        textAlign: 'left',
                        padding: 12,
                        borderRadius: 'var(--radius-md)',
                        border: '1px solid var(--border-default)',
                        background: entry.available ? 'var(--bg-panel)' : 'var(--bg-panel-muted)',
                        cursor: entry.available ? 'pointer' : 'not-allowed',
                        display: 'grid',
                        gap: 8,
                        alignContent: 'start',
                      }}
                    >
                      <span style={{ display: 'flex', justifyContent: 'space-between', gap: 8, alignItems: 'flex-start' }}>
                        <strong style={{ color: 'var(--text-strong)' }}>{entry.name}</strong>
                        {!entry.available ? <span className="of-chip">Soon</span> : null}
                      </span>
                      <span className="of-text-muted" style={{ fontSize: 11 }}>
                        {entry.description}
                      </span>
                      <span style={{ display: 'flex', gap: 4, flexWrap: 'wrap' }}>
                        {entry.capabilities.slice(0, 4).map((capability) => (
                          <span key={capability} className="of-chip" style={{ fontSize: 10, minHeight: 20 }}>
                            {capabilityLabel(capability)}
                          </span>
                        ))}
                      </span>
                    </button>
                  </li>
                ))}
              </ul>
            </section>
          ))}

          {grouped.length === 0 ? (
            <section className="of-panel" style={{ padding: 24 }}>
              <p className="of-text-muted" style={{ margin: 0 }}>
                No connectors match the current filters.
              </p>
            </section>
          ) : null}
        </>
      ) : null}

      {step === 'configure' && selected ? (
        <div
          style={{
            display: 'grid',
            gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 360px), 1fr))',
            gap: 16,
            alignItems: 'start',
          }}
        >
          <section className="of-panel" style={{ padding: 16, display: 'grid', gap: 16 }}>
            <div>
              <p className="of-eyebrow">Configure {selected.name}</p>
              <p className="of-text-muted" style={{ margin: '4px 0 0', fontSize: 12 }}>
                {selected.description}
              </p>
            </div>

            <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 220px), 1fr))', gap: 10 }}>
              <label style={{ display: 'grid', gap: 4, fontSize: 13 }}>
                <span style={{ color: 'var(--text-strong)', fontWeight: 600 }}>Source name</span>
                <input value={name} onChange={(event) => setName(event.target.value)} className="of-input" />
              </label>
              <label style={{ display: 'grid', gap: 4, fontSize: 13 }}>
                <span style={{ color: 'var(--text-strong)', fontWeight: 600 }}>Worker</span>
                <select
                  value={worker}
                  onChange={(event) => setWorker(event.target.value as SourceWorker)}
                  className="of-input"
                >
                  {selected.workers.map((item) => (
                    <option key={item} value={item}>
                      {item === 'foundry' ? 'Foundry compute' : 'Connector agent'}
                    </option>
                  ))}
                </select>
              </label>
            </div>

            <section style={{ display: 'grid', gap: 10 }}>
              <div>
                <p className="of-eyebrow">Connection config</p>
                <p className="of-text-muted" style={{ margin: '4px 0 0', fontSize: 12 }}>
                  Required fields are validated before the source is created.
                </p>
              </div>
              <div style={{ display: 'grid', gap: 10, gridTemplateColumns: 'repeat(auto-fit, minmax(240px, 1fr))' }}>
                {selectedTemplate.configFields.map((field) => {
                  const value = configValues[field.key] ?? '';
                  if (field.kind === 'boolean') {
                    return (
                      <label
                        key={field.key}
                        style={{
                          display: 'flex',
                          gap: 8,
                          alignItems: 'center',
                          minHeight: 30,
                          color: 'var(--text-strong)',
                          fontWeight: 600,
                        }}
                      >
                        <input
                          type="checkbox"
                          checked={value === 'true'}
                          onChange={(event) => patchConfigValue(field.key, event.target.checked ? 'true' : 'false')}
                        />
                        {field.label}
                      </label>
                    );
                  }
                  return (
                    <label key={field.key} style={{ display: 'grid', gap: 4, fontSize: 13 }}>
                      <span style={{ color: 'var(--text-strong)', fontWeight: 600 }}>
                        {field.label}
                        {field.required ? <span className="of-text-muted"> *</span> : null}
                      </span>
                      {field.kind === 'json' ? (
                        <textarea
                          value={value}
                          onChange={(event) => patchConfigValue(field.key, event.target.value)}
                          placeholder={field.placeholder}
                          className="of-textarea"
                          style={{ minHeight: 92, fontFamily: 'var(--font-mono)', fontSize: 11 }}
                        />
                      ) : (
                        <input
                          type={field.kind === 'number' ? 'number' : 'text'}
                          value={value}
                          onChange={(event) => patchConfigValue(field.key, event.target.value)}
                          placeholder={field.placeholder}
                          className="of-input"
                        />
                      )}
                      {field.description ? (
                        <span className="of-text-muted" style={{ fontSize: 11 }}>
                          {field.description}
                        </span>
                      ) : null}
                    </label>
                  );
                })}
              </div>
            </section>

            <CredentialsPanel
              fields={selectedTemplate.credentialFields}
              values={credentialValues}
              onChange={patchCredentialValue}
              note={bindsCredential ? BOUND_CREDENTIALS_NOTE : undefined}
            />
            {credentialIssue ? (
              <p className="of-status-danger" style={{ margin: 0, padding: '8px 12px', borderRadius: 'var(--radius-md)', fontSize: 12 }}>
                {credentialIssue}
              </p>
            ) : null}

            <details>
              <summary style={{ cursor: 'pointer', color: 'var(--text-strong)', fontWeight: 600 }}>
                Advanced JSON
              </summary>
              <textarea
                value={advancedJson}
                onChange={(event) => setAdvancedJson(event.target.value)}
                className="of-textarea"
                style={{ marginTop: 8, minHeight: 160, fontFamily: 'var(--font-mono)', fontSize: 11 }}
              />
            </details>

            <div style={{ display: 'flex', justifyContent: 'space-between', gap: 8, flexWrap: 'wrap', alignItems: 'center' }}>
              <button type="button" onClick={() => setStep('connector')} className="of-button">
                Back
              </button>
              {sourceEmpty ? (
                <span className="of-text-muted" style={{ fontSize: 12 }}>
                  Enter the table this source reads, or an inline catalog.
                </span>
              ) : null}
              <button type="button" onClick={() => void createSource()} disabled={busy || !canCreate} className="of-button of-button--primary">
                {busy ? 'Creating...' : 'Create source'}
              </button>
            </div>
          </section>

          <aside className="of-panel" style={{ padding: 16, display: 'grid', gap: 12 }}>
            <div>
              <p className="of-eyebrow">Review</p>
              <h2 className="of-heading-sm" style={{ margin: '4px 0 0' }}>
                {selected.name}
              </h2>
            </div>
            <div style={{ display: 'grid', gap: 8, fontSize: 12 }}>
              <div>
                <span className="of-text-muted">Connector type</span>
                <p style={{ margin: '2px 0 0', fontFamily: 'var(--font-mono)' }}>{selected.type}</p>
              </div>
              <div>
                <span className="of-text-muted">Worker</span>
                <p style={{ margin: '2px 0 0' }}>{worker === 'foundry' ? 'Foundry compute' : 'Connector agent'}</p>
              </div>
              <div>
                <span className="of-text-muted">Capabilities</span>
                <div style={{ display: 'flex', gap: 4, flexWrap: 'wrap', marginTop: 4 }}>
                  {selected.capabilities.map((capability) => (
                    <span key={capability} className="of-chip" style={{ fontSize: 10, minHeight: 20 }}>
                      {capabilityLabel(capability)}
                    </span>
                  ))}
                </div>
              </div>
            </div>
            {selectedTemplate.notes.length > 0 ? (
              <ul style={{ margin: 0, paddingLeft: 18, display: 'grid', gap: 6, fontSize: 12, color: 'var(--text-muted)' }}>
                {selectedTemplate.notes.map((note) => (
                  <li key={note}>{note}</li>
                ))}
              </ul>
            ) : null}
          </aside>
        </div>
      ) : null}

      {step === 'validate' && createdSourceId ? (
        <div style={{ display: 'grid', gap: 16 }}>
          {bindsCredential ? (
            <SourceCredentialPanel
              state={credentialState ?? { status: 'saving' }}
              busy={busy}
              onRetry={() => void retryCredential()}
            />
          ) : null}
          <TestConnectionPanel
            sourceId={createdSourceId}
            result={testResult}
            busy={busy}
            blocked={credentialUnsaved}
            onTest={() => void testConnection()}
          >
            <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
              <button type="button" onClick={() => void discover()} disabled={busy || credentialUnsaved} className="of-button">
                Discover sources
              </button>
              <Link to={`/data-connection/sources/${createdSourceId}`} className="of-button">
                Skip to source detail
              </Link>
            </div>
          </TestConnectionPanel>

          <section className="of-panel" style={{ padding: 16, display: 'grid', gap: 12 }}>
            <div style={{ display: 'flex', justifyContent: 'space-between', gap: 12, alignItems: 'flex-start' }}>
              <div>
                <p className="of-eyebrow">Discovered assets</p>
                <p className="of-text-muted" style={{ margin: '4px 0 0', fontSize: 12 }}>
                  Select tables, files, topics, or entities to register in bulk.
                </p>
              </div>
              {discovered.length > 0 ? (
                <button type="button" onClick={() => void bulkRegister()} disabled={busy} className="of-button of-button--primary">
                  Register selected
                </button>
              ) : null}
            </div>

            {discovered.length > 0 ? (
              <ul style={{ paddingLeft: 0, margin: 0, listStyle: 'none', maxHeight: 360, overflow: 'auto' }}>
                {discovered.map((source) => (
                  <li
                    key={source.selector}
                    style={{
                      padding: '8px 0',
                      borderTop: '1px solid var(--border-subtle)',
                      display: 'flex',
                      alignItems: 'center',
                      gap: 8,
                    }}
                  >
                    <input
                      type="checkbox"
                      checked={Boolean(selectedSelectors[source.selector])}
                      onChange={(event) =>
                        setSelectedSelectors((prev) => ({ ...prev, [source.selector]: event.target.checked }))
                      }
                    />
                    <code style={{ fontSize: 12 }}>{source.selector}</code>
                    {source.source_kind ? <span className="of-chip">{source.source_kind}</span> : null}
                  </li>
                ))}
              </ul>
            ) : (
              <p className="of-text-muted" style={{ margin: 0 }}>
                Run discovery after the connection test, or continue to the source detail page.
              </p>
            )}
          </section>
        </div>
      ) : null}
    </section>
  );
}

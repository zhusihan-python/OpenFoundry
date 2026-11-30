import type { SourceCredentialState } from './sourceWizard';

interface SourceCredentialPanelProps {
  state: SourceCredentialState;
  busy: boolean;
  /** Saves the login again, on the source that was created. */
  onRetry: () => void;
}

/**
 * What became of the user and the password typed for a source whose login is
 * saved as its credential. The failure stays here until a retry saves the
 * login: it is this panel's state, not a message another action clears.
 */
export function SourceCredentialPanel({ state, busy, onRetry }: SourceCredentialPanelProps) {
  return (
    <section className="of-panel" style={{ padding: 16, display: 'grid', gap: 12 }}>
      <div>
        <p className="of-eyebrow">Credential</p>
        <p className="of-text-muted" style={{ margin: '4px 0 0', fontSize: 12 }}>
          The user and password typed for this source are saved as its own password credential, never in its config.
        </p>
      </div>

      {state.status === 'saving' ? <p className="of-text-muted" style={{ margin: 0, fontSize: 12 }}>Saving the credential…</p> : null}

      {state.status === 'bound' ? (
        <div className="of-status-success" style={{ padding: '10px 12px', borderRadius: 'var(--radius-md)', fontSize: 12 }}>
          <strong>Saved</strong>
          <span> - {state.credential.kind} · fingerprint </span>
          <code>{state.credential.fingerprint}</code>
        </div>
      ) : null}

      {state.status === 'failed' ? (
        <div
          className="of-status-danger"
          style={{ padding: '10px 12px', borderRadius: 'var(--radius-md)', fontSize: 12, display: 'grid', gap: 8, justifyItems: 'start' }}
        >
          <span>
            <strong>Not saved</strong> - the source was created, but its credential was not: {state.message}
          </span>
          <button type="button" onClick={onRetry} disabled={busy} className="of-button">
            Retry saving credential
          </button>
        </div>
      ) : null}

      {state.status === 'not_saved' ? (
        <p className="of-text-muted" style={{ margin: 0, fontSize: 12 }}>
          No user and password were typed, so no credential was saved. Reading the table needs one: add it under Credentials on
          the source detail page.
        </p>
      ) : null}
    </section>
  );
}

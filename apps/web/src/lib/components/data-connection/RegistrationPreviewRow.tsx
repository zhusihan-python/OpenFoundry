import type { CSSProperties } from 'react';

import type { RegistrationQueryResponse } from '@/lib/api/data-connection';

import {
  REGISTRATION_PREVIEW_LIMIT,
  previewCell,
  registrationPreviewView,
  type RegistrationPreviewRequest,
  type RegistrationPreviewResult,
} from './registrationPreview';

const mutedStyle: CSSProperties = { margin: 0, fontSize: 13 };

interface Props {
  /** The source on screen and this row's registration: what the row's button asks for. */
  request: RegistrationPreviewRequest;
  /** The one preview state of the registrations table. */
  result: RegistrationPreviewResult;
}

/**
 * The data preview of one registered row, as a full-width row right under it.
 * Nothing is rendered until that row's own preview is asked for.
 */
export function RegistrationPreviewRow({ request, result }: Props) {
  const view = registrationPreviewView(result, request);
  if (view.status === 'idle') return null;

  return (
    <tr>
      {/* The six columns of the registrations table above. */}
      <td colSpan={6} style={{ padding: '8px 10px', background: 'var(--bg-subtle)' }}>
        {view.status === 'loading' && <p className="of-text-muted" style={mutedStyle}>Loading preview…</p>}
        {view.status === 'error' && (
          <p className="of-status-danger" style={{ margin: 0, padding: '8px 10px', borderRadius: 6, fontSize: 12 }}>
            Preview failed: {view.message}
          </p>
        )}
        {view.status === 'ready' && <PreviewTable response={view.response} />}
      </td>
    </tr>
  );
}

function PreviewTable({ response }: { response: RegistrationQueryResponse }) {
  const { columns, rows } = response;
  if (rows.length === 0) return <p className="of-text-muted" style={mutedStyle}>No rows returned.</p>;

  return (
    <div style={{ display: 'grid', gap: 8 }}>
      <p className="of-text-muted" style={{ margin: 0, fontSize: 12 }}>
        Preview · {rows.length} row{rows.length === 1 ? '' : 's'}
        {rows.length >= REGISTRATION_PREVIEW_LIMIT ? ` (first ${REGISTRATION_PREVIEW_LIMIT})` : ''}
      </p>
      <div style={{ overflow: 'auto', border: '1px solid var(--border-subtle)', borderRadius: 8, background: '#ffffff' }}>
        <table className="of-table">
          <thead>
            <tr>
              {columns.map((column) => <th key={column}>{column}</th>)}
            </tr>
          </thead>
          <tbody>
            {rows.map((row, index) => (
              <tr key={index}>
                {columns.map((column) => {
                  const cell = previewCell(row[column]);
                  return (
                    <td key={column} style={{ fontFamily: 'var(--font-mono)', color: cell.isNull ? 'var(--text-muted)' : undefined }}>
                      {cell.text}
                      {cell.isRounded && <span style={{ color: 'var(--text-muted)' }}> (rounded)</span>}
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

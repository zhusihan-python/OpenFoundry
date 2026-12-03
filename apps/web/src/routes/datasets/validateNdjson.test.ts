import { expect, it } from 'vitest';
import { validateNdjson } from './validateNdjson';

it('accepts UTF-8, CRLF, empty lines and an unterminated final record', async () => {
  await expect(validateNdjson(new Blob(['\uFEFF{"name":"门店"}\r\n\r\n{"amount":0}']))).resolves.toBeUndefined();
});

it('reports the physical line beyond the preview limit', async () => {
  const prefix = JSON.stringify({ value: 'a'.repeat(256 * 1024) });
  await expect(validateNdjson(new Blob([prefix, '\n\n{"bad":']))).rejects.toThrow('Invalid JSON on line 3.');
});

it('rejects malformed UTF-8 on its original line', async () => {
  await expect(validateNdjson(new Blob(['{}\n"', new Uint8Array([255]), '"']))).rejects.toThrow('Invalid JSON on line 2.');
});

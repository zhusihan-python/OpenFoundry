import { describe, expect, it } from 'vitest';
import { validateCsv } from './validateCsv';

describe('transactional CSV validation', () => {
  it('reports the physical line where an unterminated field opened', async () => {
    const file = new Blob(['order_id,amount_cents,batch\r\n0007,1255,first\r\n0011,0,"first\r\n']);
    await expect(validateCsv(file)).rejects.toThrow('line 3: missing closing quote');
  });

  it('accepts a BOM, blank lines, escaped quotes, quoted commas and multiline fields', async () => {
    const file = new Blob(['\uFEFFid,note\r\n\r\n0007,"a, ""b""\r\nc"\r\n0011,']);
    await expect(validateCsv(file)).resolves.toBeUndefined();
  });

  it.each([
    ['a,b\n1,b"c', 'line 2: unexpected quote'],
    ['a,b\n1,"x"y', 'line 2: unexpected character'],
    ['a,b\n1,"x\ny"\n2', 'line 4: expected 2 fields'],
    [`a,b\n1,${'x'.repeat(262144)}\n2,"y`, 'line 3: missing closing quote'],
  ])('rejects invalid records (%#)', async (csv, error) => {
    await expect(validateCsv(new Blob([csv]))).rejects.toThrow(error);
  });
});

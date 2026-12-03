// Count physical lines, including empty lines, independently of the preview sample.
export async function validateNdjson(file: Blob): Promise<void> {
  const bytes = new Uint8Array(await file.arrayBuffer());
  const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
  let start = 0;
  let lineNumber = 1;
  while (start < bytes.length) {
    const newline = bytes.indexOf(10, start);
    const end = newline === -1 ? bytes.length : newline;
    try {
      let line = decoder.decode(bytes.subarray(start, end));
      if (lineNumber === 1) line = line.replace(/^\uFEFF/, '');
      if (!/^[ \t\r]*$/.test(line)) JSON.parse(line);
    } catch {
      throw new Error(`Invalid JSON on line ${lineNumber}.`);
    }
    start = end + 1;
    lineNumber++;
  }
}

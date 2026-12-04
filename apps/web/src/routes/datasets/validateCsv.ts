// Validate the original comma-delimited records, including rows beyond the inference sample.
export async function validateCsv(file: Blob): Promise<void> {
  const text = await file.text();
  let line = 1;
  let startLine = 1;
  let quotedLine = 0;
  let expectedFields: number | undefined;
  let fields = 1;
  let state: 'start' | 'plain' | 'quoted' | 'closed' = 'start';

  function finishRecord() {
    if (expectedFields !== undefined && fields !== expectedFields) {
      throw new Error(`Invalid CSV on line ${startLine}: expected ${expectedFields} fields, found ${fields}.`);
    }
    expectedFields = fields;
    fields = 1;
  }

  for (let i = 0; i < text.length; i++) {
    const char = text[i];
    // Go's CSV reader strips CR before LF and a trailing CR at EOF.
    if (char === '\r' && (text[i + 1] === '\n' || i + 1 === text.length)) continue;
    if (char === '\n') {
      line++;
      if (state === 'quoted') continue;
      if (state !== 'start' || fields > 1) finishRecord(); // Skip empty physical lines.
      startLine = line;
      state = 'start';
    } else if (state === 'quoted') {
      if (char === '"') {
        if (text[i + 1] === '"') i++;
        else state = 'closed';
      }
    } else if (char === ',') {
      fields++;
      state = 'start';
    } else if (state === 'closed') {
      throw new Error(`Invalid CSV on line ${line}: unexpected character after closing quote.`);
    } else if (char === '"') {
      if (state !== 'start') throw new Error(`Invalid CSV on line ${line}: unexpected quote in unquoted field.`);
      quotedLine = line;
      state = 'quoted';
    } else {
      state = 'plain';
    }
  }
  if (state === 'quoted') throw new Error(`Invalid CSV on line ${quotedLine}: missing closing quote.`);
  if (state !== 'start' || fields > 1) finishRecord();
}

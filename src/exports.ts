import { randomUUID } from "node:crypto";
import { open, rename, rm } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import type { paths } from "./schema.js";
import { ProoflineError } from "./transport.js";

export type ExportParameters =
  paths["/api/v1/organizations/{org_id}/exports/{dataset}"]["get"]["parameters"];
export interface ExportPage {
  format: "csv" | "ndjson";
  text: string;
  rows: Record<string, unknown>[];
  version: 1 | 2;
  settledUntil: string;
  nextCursor: string | null;
}

// Version 2 of the finding datasets adds code-lane rows. Version 1 stays accepted from servers
// that have not moved to version 2.
const versions: Record<string, readonly string[]> = {
  findings: ["1", "2"],
  finding_validations: ["1", "2"],
};

function invalid(detail = "the export body or metadata is invalid"): never {
  throw new ProoflineError(200, "urn:proofline:sdk:invalid-response", detail);
}

// RFC4180 fields retain embedded newlines, commas and doubled quotes.
function* csvRecords(
  text: string,
): Generator<{ fields: string[]; end: number }, void> {
  let record: string[] = [];
  let field = "";
  let quoted = false;
  let closed = false;
  for (let i = 0; i < text.length; i += 1) {
    const c = text[i];
    if (quoted) {
      if (c !== '"') field += c;
      else if (text[i + 1] === '"') {
        field += '"';
        i += 1;
      } else {
        quoted = false;
        closed = true;
      }
    } else if (c === "," || c === "\n" || c === "\r") {
      record.push(field);
      field = "";
      closed = false;
      if (c !== ",") {
        if (c === "\r" && text[i + 1] === "\n") i += 1;
        yield { fields: record, end: i + 1 };
        record = [];
      }
    } else if (c === '"' && field === "" && !closed) quoted = true;
    else {
      if (closed || c === '"') invalid();
      field += c;
    }
  }
  if (quoted) invalid();
  if (field !== "" || record.length || closed)
    yield { fields: [...record, field], end: text.length };
}

function csv(text: string): Record<string, unknown>[] {
  const records = csvRecords(text);
  const header = records.next();
  if (header.done) invalid();
  const columns = header.value.fields;
  if (new Set(columns).size !== columns.length) invalid();
  const rows: Record<string, unknown>[] = [];
  for (const { fields } of records) {
    if (fields.length !== columns.length) invalid();
    rows.push(Object.fromEntries(columns.map((name, i) => [name, fields[i]])));
  }
  return rows;
}

export function decodeExport(
  text: string,
  headers: Headers,
  format: "csv" | "ndjson",
  dataset: string,
): ExportPage {
  const media = format === "csv" ? "text/csv" : "application/x-ndjson";
  const settledUntil = headers.get("x-proofline-export-settled-until");
  const version = headers.get("x-proofline-export-version") ?? "";
  if (
    headers.get("content-type")?.split(";")[0]?.trim() !== media ||
    !(versions[dataset] ?? ["1"]).includes(version) ||
    !settledUntil ||
    !Number.isFinite(Date.parse(settledUntil))
  )
    invalid();
  let rows: Record<string, unknown>[];
  try {
    rows =
      format === "csv"
        ? csv(text)
        : text
            .split(/\r?\n/)
            .filter((line) => line.trim())
            .map((line) => {
              const row: unknown = JSON.parse(line);
              if (!row || typeof row !== "object" || Array.isArray(row))
                invalid();
              return row as Record<string, unknown>;
            });
    if (rows.some((row) => String(row.dataset_version) !== version)) invalid();
  } catch {
    invalid();
  }
  return {
    format,
    text,
    rows,
    version: version === "2" ? 2 : 1,
    settledUntil,
    nextCursor: headers.get("x-proofline-export-next-cursor"),
  };
}

export async function writeCsvExport(
  destination: string,
  pages: AsyncIterable<ExportPage>,
): Promise<void> {
  const target = resolve(destination);
  const temporary = join(
    dirname(target),
    `.proofline-export-${randomUUID()}.tmp`,
  );
  const file = await open(temporary, "wx", 0o600);
  try {
    try {
      let columns: string[] | undefined;
      let needsLineBreak = false;
      for await (const page of pages) {
        const header = csvRecords(page.text).next();
        if (header.done) invalid();
        const { fields, end } = header.value;
        if (
          columns !== undefined &&
          (columns.length !== fields.length ||
            columns.some((name, index) => name !== fields[index]))
        )
          invalid("the export CSV columns changed between pages");
        const chunk = columns === undefined ? page.text : page.text.slice(end);
        columns ??= fields;
        if (chunk.length === 0) continue;
        await file.writeFile(needsLineBreak ? `\r\n${chunk}` : chunk);
        needsLineBreak = !chunk.endsWith("\r") && !chunk.endsWith("\n");
      }
    } finally {
      await file.close();
    }
    await rename(temporary, target);
  } catch (error) {
    await rm(temporary, { force: true }).catch(() => {});
    throw error;
  }
}

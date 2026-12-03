// Minimal argv/CSV helpers shared by the benchmark scripts.

export interface ParsedArgs {
  values: Record<string, string>;
  flags: Set<string>;
}

export function parseArgs(argv: string[] = process.argv.slice(2)): ParsedArgs {
  const values: Record<string, string> = {};
  const flags = new Set<string>();

  for (let i = 0; i < argv.length; i++) {
    const token = argv[i];
    if (!token.startsWith('--')) continue;

    const eq = token.indexOf('=');
    if (eq !== -1) {
      values[token.slice(2, eq)] = token.slice(eq + 1);
      continue;
    }

    const key = token.slice(2);
    const next = argv[i + 1];
    if (next !== undefined && !next.startsWith('--')) {
      values[key] = next;
      i++;
    } else {
      flags.add(key);
    }
  }

  return { values, flags };
}

export function getString(
  args: ParsedArgs,
  name: string,
  fallback: string
): string {
  const value = args.values[name];
  return value === undefined || value === '' ? fallback : value;
}

export function getNumber(
  args: ParsedArgs,
  name: string,
  fallback: number
): number {
  const value = args.values[name];
  if (value === undefined || value === '') return fallback;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

export function getList(
  args: ParsedArgs,
  name: string,
  fallback: string[]
): string[] {
  const value = args.values[name];
  if (value === undefined || value === '') return fallback;
  return value
    .split(',')
    .map((item) => item.trim())
    .filter((item) => item.length > 0);
}

export function getNumberList(
  args: ParsedArgs,
  name: string,
  fallback: number[]
): number[] {
  const value = args.values[name];
  if (value === undefined || value === '') return fallback;
  return value
    .split(',')
    .map((item) => Number(item.trim()))
    .filter((item) => Number.isFinite(item));
}

export function csvEscape(value: unknown): string {
  if (value === null || value === undefined) return '';
  const text = String(value);
  if (/[",\r\n]/.test(text)) {
    return `"${text.replace(/"/g, '""')}"`;
  }
  return text;
}

export function toCsvRow(values: Record<string, unknown>): string {
  return Object.values(values).map(csvEscape).join(',') + '\n';
}

export function formatDuration(ms: number): string {
  if (ms < 1000) return `${Math.round(ms)}ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)}s`;
  const minutes = Math.floor(ms / 60_000);
  const seconds = Math.round((ms % 60_000) / 1000);
  return `${minutes}m${String(seconds).padStart(2, '0')}s`;
}

export function median(sortedValues: number[]): number {
  if (sortedValues.length === 0) return 0;
  const mid = Math.floor(sortedValues.length / 2);
  return sortedValues.length % 2 === 0
    ? (sortedValues[mid - 1] + sortedValues[mid]) / 2
    : sortedValues[mid];
}

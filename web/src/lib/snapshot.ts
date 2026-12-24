import { facetId, facetKeys, type Facets, type Job, type Snapshot } from "./search";

const schemaVersion = 1;
const freshForMs = 24 * 60 * 60 * 1000;

type SnapshotResult =
  | { kind: "unpublished" | "unavailable" | "expired" }
  | { kind: "ready"; snapshot: Snapshot };

function requireValid(condition: unknown): asserts condition {
  if (!condition) throw new Error("Invalid public snapshot");
}

function object(value: unknown): Record<string, unknown> {
  requireValid(value && typeof value === "object" && !Array.isArray(value));
  return value as Record<string, unknown>;
}

function list(value: unknown): unknown[] {
  requireValid(Array.isArray(value));
  return value;
}

function text(value: unknown, max = 240) {
  requireValid(typeof value === "string" && value.trim() === value && value.length > 0 && value.length <= max);
  return value;
}

function id(value: unknown) {
  const result = text(value, 64);
  requireValid(facetId.test(result));
  return result;
}

function timestamp(value: unknown) {
  const result = text(value);
  requireValid(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{3})?Z$/.test(result));
  const date = new Date(result);
  requireValid(Number.isFinite(date.getTime()) && date.toISOString().replace(".000Z", "Z") === result.replace(".000Z", "Z"));
  return date.toISOString();
}

function integer(value: unknown) {
  requireValid(typeof value === "number" && Number.isSafeInteger(value) && value >= 0);
  return value;
}

function httpsUrl(value: unknown) {
  const original = text(value, 2048);
  requireValid(/^https:\/\//i.test(original));
  const url = new URL(original);
  requireValid(url.protocol === "https:" && !url.username && !url.password);
  const privateParameter = /(?:api[_-]?key|token|secret|password|signature|credential|authorization|^app[_-]?id$)/i;
  requireValid([...url.searchParams.keys()].every((key) => !privateParameter.test(key)));
  requireValid([...new URLSearchParams(url.hash.slice(1)).keys()].every((key) => !privateParameter.test(key)));
  return { url, original };
}

function readSources(value: unknown) {
  const sources = new Map<string, { label: string; site_url: string; linkOrigins: Set<string> }>();
  for (const [key, rawSource] of Object.entries(object(value))) {
    const source = object(rawSource);
    // These sources require a separate review and source-specific attribution support.
    requireValid(!["adzuna", "remotive"].includes(key.toLowerCase()) && source.public_index === true);
    const origins = list(source.link_origins).map((value) => {
      const { url } = httpsUrl(value);
      requireValid(url.href === `${url.origin}/`);
      return url.origin;
    });
    requireValid(origins.length > 0);
    sources.set(id(key), { label: text(source.label), site_url: httpsUrl(source.site_url).original, linkOrigins: new Set(origins) });
  }
  return sources;
}

function readJobs(value: unknown, sources: ReturnType<typeof readSources>, publishedAt: string) {
  const keys = new Set<string>();
  const rows = new Set<number>();
  return list(value).map((rawJob): Job => {
    const job = object(rawJob);
    const row_id = integer(job.row_id);
    const posting_key = text(job.posting_key, 512);
    const source = id(job.source);
    const country = id(job.country);
    const sourcePolicy = sources.get(source);
    const link = httpsUrl(job.source_url);
    const date = timestamp(job.published_at);
    const skillIds = list(job.skill_ids).map(id);
    const prefix = `${source}:${country}:`;
    requireValid(posting_key.startsWith(prefix) && posting_key.length > prefix.length);
    requireValid(sourcePolicy?.linkOrigins.has(link.url.origin) && date <= publishedAt && /^[A-Z]{2}$/.test(country));
    requireValid(!keys.has(posting_key) && !rows.has(row_id) && new Set(skillIds).size === skillIds.length);
    keys.add(posting_key);
    rows.add(row_id);
    return {
      row_id, posting_key, source, country, title: text(job.title), company: text(job.company),
      location: job.location == null ? undefined : text(job.location),
      role_id: id(job.role_id), mode: job.mode == null ? undefined : id(job.mode),
      published_at: date, skill_ids: skillIds, source_url: link.original,
    };
  });
}

function readFacets(value: unknown, jobs: Job[]): Facets {
  const groups = object(value);
  const facets: Facets = { role: [], country: [], mode: [], skill: [] };
  for (const key of facetKeys) {
    const expected = new Map<string, number[]>();
    for (const job of jobs) {
      const values = { role: [job.role_id], country: [job.country], mode: job.mode ? [job.mode] : [], skill: job.skill_ids };
      for (const value of values[key]) {
        const rows = expected.get(value) ?? [];
        rows.push(job.row_id);
        expected.set(value, rows);
      }
    }
    const seen = new Set<string>();
    facets[key] = list(groups[key]).map((rawOption) => {
      const option = object(rawOption);
      const code = id(option.id);
      const rows = list(option.rows).map(integer);
      const matches = expected.get(code)?.sort((a, b) => a - b) ?? [];
      requireValid(!seen.has(code) && rows.length === matches.length && rows.every((row, index) => row === matches[index]));
      seen.add(code);
      expected.delete(code);
      return { id: code, label: text(option.label), rows };
    });
    requireValid(expected.size === 0);
  }
  return facets;
}

function readPointer(value: unknown) {
  const pointer = object(value);
  const snapshotId = id(pointer.snapshot_id);
  const publishedAt = timestamp(pointer.published_at);
  const expiresAt = timestamp(pointer.expires_at);
  const manifestPath = `/data/v/${snapshotId}/manifest.json`;
  requireValid(pointer.schema_version === schemaVersion && pointer.manifest_url === manifestPath && expiresAt > publishedAt);
  return { snapshotId, publishedAt, expiresAt, manifestPath };
}

function verifyVersion(value: Record<string, unknown>, snapshotId: string) {
  requireValid(value.schema_version === schemaVersion && value.snapshot_id === snapshotId);
}

export function freshness(snapshot: Pick<Snapshot, "publishedAt" | "expiresAt">, now: number) {
  if (now >= Date.parse(snapshot.expiresAt)) return "expired";
  return now - Date.parse(snapshot.publishedAt) >= freshForMs ? "stale" : "fresh";
}

export function createSnapshotReader(fetchFile: typeof fetch = fetch, now = Date.now) {
  const versions = new Map<string, Promise<Snapshot>>();
  let current: Promise<SnapshotResult> | undefined;

  function request(path: string, cache: RequestCache = "default") {
    return fetchFile(path, { cache, credentials: "same-origin", redirect: "error", signal: AbortSignal.timeout(10000) });
  }

  async function readVersion(pointer: ReturnType<typeof readPointer>): Promise<Snapshot> {
    const { snapshotId, publishedAt, expiresAt, manifestPath } = pointer;
    const manifestResponse = await request(manifestPath);
    requireValid(manifestResponse.ok);
    const manifest = object(await manifestResponse.json());
    verifyVersion(manifest, snapshotId);
    requireValid(timestamp(manifest.published_at) === publishedAt);
    const sourcePolicies = readSources(manifest.sources);
    const files = object(manifest.files);

    async function readDataFile(name: "jobs" | "facets") {
      const descriptor = object(files[name]);
      const path = `/data/v/${snapshotId}/${name}.json`;
      const bytes = integer(descriptor.bytes);
      requireValid(descriptor.url === path && typeof descriptor.sha256 === "string" && /^[a-f0-9]{64}$/.test(descriptor.sha256));
      const response = await request(path);
      requireValid(response.ok);
      const buffer = await response.arrayBuffer();
      requireValid(buffer.byteLength === bytes);
      const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", buffer));
      requireValid(Array.from(digest, (byte) => byte.toString(16).padStart(2, "0")).join("") === descriptor.sha256);
      const value = object(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(buffer)));
      verifyVersion(value, snapshotId);
      return value;
    }

    const [jobsData, facetsData] = await Promise.all([readDataFile("jobs"), readDataFile("facets")]);
    const jobs = readJobs(jobsData.jobs, sourcePolicies, publishedAt);
    const facets = readFacets(facetsData.facets, jobs);
    const sources = Object.fromEntries([...sourcePolicies].map(([key, { label, site_url }]) => [key, { label, site_url }]));
    return { id: snapshotId, publishedAt, expiresAt, jobs, facets, sources };
  }

  async function load(): Promise<SnapshotResult> {
    try {
      const response = await request("/data/current.json", "no-store");
      if (response.status === 404) return { kind: "unpublished" };
      requireValid(response.ok);
      const pointer = readPointer(await response.json());
      if (freshness(pointer, now()) === "expired") return { kind: "expired" };
      const key = pointer.snapshotId;
      if (!versions.has(key)) {
        versions.set(key, readVersion(pointer).catch((error: unknown) => {
          versions.delete(key);
          throw error;
        }));
      }
      const snapshot = await versions.get(key);
      requireValid(snapshot?.publishedAt === pointer.publishedAt && snapshot.expiresAt === pointer.expiresAt);
      return { kind: "ready", snapshot };
    } catch {
      return { kind: "unavailable" };
    }
  }

  return {
    read: () => current ??= load(),
    reload: () => current = load(),
  };
}

export const snapshotReader = createSnapshotReader();

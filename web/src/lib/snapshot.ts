import { facetId, facetKeys, type Facets, type Job, type Snapshot } from "./search";

const schemaVersion = 1;
const freshForMs = 24 * 60 * 60 * 1000;
// How often an open page checks current.json, and the longest a snapshot may stay visible
// after a failed check, counted from the last check that confirmed it.
const checkEveryMs = 5 * 60 * 1000;
// Every request times out after 10 seconds. An older check belongs to a suspended tab.
const abandonCheckAfterMs = 60 * 1000;
// One budget for current.json, manifest.json, jobs.json and facets.json together.
// Same value and scope as MAX_SNAPSHOT_BYTES in data_platform/publishing/exporter.py.
const maxSnapshotBytes = 2_000_000;
const maxManifestBytes = 256 * 1024;
const controlCharPattern = /[\u0000-\u001F\u007F]/;

type Confirmed = { kind: "unpublished" | "expired" } | { kind: "ready"; snapshot: Snapshot };
type SnapshotResult =
  | Confirmed
  | { kind: "unavailable" }
  | { kind: "stale"; snapshot: Snapshot; reason: "unavailable"; until: number };
type Check = { startedAt: number; done: boolean; result: Promise<SnapshotResult> };

function requireValid(condition: unknown, message = "Invalid public snapshot"): asserts condition {
  if (!condition) throw new Error(message);
}

function object(value: unknown, allowedKeys?: readonly string[]): Record<string, unknown> {
  requireValid(value && typeof value === "object" && !Array.isArray(value), "Expected an object");
  const record = value as Record<string, unknown>;
  if (allowedKeys) {
    for (const key of Object.keys(record)) {
      requireValid(allowedKeys.includes(key), `Unexpected property "${key}"`);
    }
  }
  return record;
}

function list(value: unknown): unknown[] {
  requireValid(Array.isArray(value), "Expected an array");
  return value;
}

function text(value: unknown, max = 240) {
  requireValid(
    typeof value === "string" &&
      value.trim() === value &&
      value.length > 0 &&
      value.length <= max &&
      !controlCharPattern.test(value),
    "Invalid text",
  );
  return value;
}

function id(value: unknown) {
  const result = text(value, 64);
  requireValid(facetId.test(result), "Invalid id");
  return result;
}

function timestamp(value: unknown) {
  const result = text(value);
  // Matches contracts/public-snapshot-v1.schema.json: UTC ISO-8601 seconds or .sssZ only.
  requireValid(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{3})?Z$/.test(result), "Invalid UTC timestamp");
  const date = new Date(result);
  requireValid(
    Number.isFinite(date.getTime()) && date.toISOString().replace(".000Z", "Z") === result.replace(".000Z", "Z"),
    "Timestamp not in canonical UTC form",
  );
  return date.toISOString();
}

function integer(value: unknown, minimum = 0) {
  requireValid(typeof value === "number" && Number.isSafeInteger(value) && value >= minimum, "Invalid integer");
  return value;
}

function bareHttpsOrigin(value: unknown) {
  const original = text(value, 2048);
  requireValid(/^https:\/\//i.test(original), "Invalid HTTPS origin");
  const url = new URL(original);
  requireValid(url.protocol === "https:", "Not HTTPS");
  requireValid(!url.username && !url.password, "No credentials");
  requireValid(url.href === `${url.origin}/` && !url.search && !url.hash, "Origin must be bare HTTPS origin");
  return { url, original };
}

function httpsUrl(value: unknown) {
  const original = text(value, 2048);
  requireValid(/^https:\/\//i.test(original), "Invalid HTTPS URL");
  const url = new URL(original);
  requireValid(url.protocol === "https:", "Not HTTPS");
  requireValid(!url.username && !url.password, "No credentials");
  const privateParameter = /(?:api[_-]?key|token|secret|password|signature|credential|authorization|^app[_-]?id$)/i;
  requireValid([...url.searchParams.keys()].every((key) => !privateParameter.test(key)), "Private parameter");
  requireValid([...new URLSearchParams(url.hash.slice(1)).keys()].every((key) => !privateParameter.test(key)), "Private parameter in hash");
  return { url, original };
}

const POINTER_KEYS = ["snapshot_id", "schema_version", "manifest_url", "published_at", "expires_at"] as const;
const MANIFEST_KEYS = ["snapshot_id", "schema_version", "published_at", "coverage", "sources", "files"] as const;
const COVERAGE_KEYS = ["countries", "roles"] as const;
const SOURCE_KEYS = ["public_index", "label", "site_url", "link_origins"] as const;
const FILE_KEYS = ["url", "bytes", "sha256"] as const;
const JOB_KEYS = ["row_id", "posting_key", "title", "company", "location", "country", "role_id", "mode", "published_at", "skill_ids", "source", "source_url"] as const;
const FACET_OPTION_KEYS = ["id", "label", "rows"] as const;
const JOBS_KEYS = ["schema_version", "snapshot_id", "jobs"] as const;
const FACETS_KEYS = ["schema_version", "snapshot_id", "facets"] as const;

function validateCoverage(value: unknown) {
  const coverage = object(value, COVERAGE_KEYS);
  const countries = list(coverage.countries).map((item) => {
    const code = text(item, 2);
    requireValid(/^[A-Z]{2}$/.test(code), "Invalid coverage country");
    return code;
  });
  requireValid(new Set(countries).size === countries.length, "Duplicate coverage country");
  const roles = list(coverage.roles).map(id);
  requireValid(new Set(roles).size === roles.length, "Duplicate coverage role");
}

function readSources(value: unknown) {
  const sourcesObj = object(value);
  const sources = new Map<string, { label: string; site_url: string; linkOrigins: Set<string> }>();
  for (const [key, rawSource] of Object.entries(sourcesObj)) {
    const sourceId = id(key);
    const source = object(rawSource, SOURCE_KEYS);
    requireValid(!["adzuna", "remotive"].includes(sourceId.toLowerCase()) && source.public_index === true, "Invalid source");
    const rawOrigins = list(source.link_origins);
    const origins = new Set<string>();
    for (const rawOrigin of rawOrigins) {
      const { url } = bareHttpsOrigin(rawOrigin);
      requireValid(!origins.has(url.origin), "Duplicate link origin");
      origins.add(url.origin);
    }
    requireValid(origins.size > 0, "At least one link origin");
    sources.set(sourceId, { label: text(source.label), site_url: httpsUrl(source.site_url).original, linkOrigins: origins });
  }
  return sources;
}

function readJobs(value: unknown, sources: ReturnType<typeof readSources>, publishedAt: string) {
  const keys = new Set<string>();
  const rows = new Set<number>();
  const publishedMs = Date.parse(publishedAt);
  const jobs = list(value).map((rawJob): Job => {
    const job = object(rawJob, JOB_KEYS);
    const row_id = integer(job.row_id, 0);
    const posting_key = text(job.posting_key, 512);
    const source = id(job.source);
    const country = id(job.country);
    const sourcePolicy = sources.get(source);
    const link = httpsUrl(job.source_url);
    const date = timestamp(job.published_at);
    const skillIds = list(job.skill_ids).map(id);
    const prefix = `${source}:${country}:`;
    requireValid(posting_key.startsWith(prefix) && posting_key.length > prefix.length, "Invalid posting_key");
    requireValid(
      sourcePolicy?.linkOrigins.has(link.url.origin) && Date.parse(date) <= publishedMs && /^[A-Z]{2}$/.test(country),
      "Invalid job reference",
    );
    requireValid(!keys.has(posting_key) && !rows.has(row_id) && new Set(skillIds).size === skillIds.length, "Duplicate job");
    keys.add(posting_key);
    rows.add(row_id);
    return {
      row_id,
      posting_key,
      source,
      country,
      title: text(job.title),
      company: text(job.company),
      location: job.location == null ? undefined : text(job.location),
      role_id: id(job.role_id),
      mode: job.mode == null ? undefined : id(job.mode),
      published_at: date,
      skill_ids: skillIds,
      source_url: link.original,
    };
  });
  // Gold GDQ-01 contract: empty snapshots are valid; non-empty row_ids must be contiguous 0..N-1.
  if (jobs.length > 0) {
    const sortedRows = [...rows].sort((a, b) => a - b);
    for (let i = 0; i < sortedRows.length; i += 1) {
      requireValid(sortedRows[i] === i, `row_id must be contiguous 0..N-1 (expected ${i}, got ${sortedRows[i]})`);
    }
  }
  return jobs;
}

function readFacets(value: unknown, jobs: Job[]): Facets {
  const groups = object(value, facetKeys);
  const facets: Facets = { role: [], country: [], mode: [], skill: [] };
  for (const key of facetKeys) {
    const expected = new Map<string, number[]>();
    for (const job of jobs) {
      const values = { role: [job.role_id], country: [job.country], mode: job.mode ? [job.mode] : [], skill: job.skill_ids };
      for (const item of values[key]) {
        const listForKey = expected.get(item) ?? [];
        listForKey.push(job.row_id);
        expected.set(item, listForKey);
      }
    }
    const seen = new Set<string>();
    const group = list(groups[key]);
    facets[key] = group.map((rawOption) => {
      const option = object(rawOption, FACET_OPTION_KEYS);
      const code = id(option.id);
      const rows = list(option.rows).map((item) => integer(item, 0));
      const matches = expected.get(code)?.sort((a, b) => a - b) ?? [];
      requireValid(!seen.has(code) && rows.length === matches.length && rows.every((row, index) => row === matches[index]), `Facet ${code} rows mismatch`);
      seen.add(code);
      expected.delete(code);
      return { id: code, label: text(option.label), rows };
    });
    requireValid(expected.size === 0, `Missing facet option for ${key}`);
  }
  return facets;
}

function readPointer(value: unknown) {
  const pointer = object(value, POINTER_KEYS);
  const snapshotId = id(pointer.snapshot_id);
  const publishedAt = timestamp(pointer.published_at);
  const expiresAt = timestamp(pointer.expires_at);
  const manifestPath = `/data/v/${snapshotId}/manifest.json`;
  requireValid(pointer.schema_version === schemaVersion && pointer.manifest_url === manifestPath && Date.parse(expiresAt) > Date.parse(publishedAt), "Invalid pointer");
  return { snapshotId, publishedAt, expiresAt, manifestPath };
}

function verifyVersion(value: Record<string, unknown>, snapshotId: string) {
  requireValid(value.schema_version === schemaVersion && value.snapshot_id === snapshotId, "Version mismatch");
}

export function freshness(snapshot: Pick<Snapshot, "publishedAt" | "expiresAt">, now: number) {
  if (now >= Date.parse(snapshot.expiresAt)) return "expired";
  return now - Date.parse(snapshot.publishedAt) >= freshForMs ? "stale" : "fresh";
}

export function createSnapshotReader(fetchFile: typeof fetch = fetch, now = Date.now) {
  const versions = new Map<string, Promise<Snapshot>>();
  let latest: Check | undefined;
  let lastConfirmed: { snapshot: Snapshot; at: number } | undefined;

  function request(path: string, cache: RequestCache = "default") {
    return fetchFile(path, { cache, credentials: "same-origin", redirect: "error", signal: AbortSignal.timeout(10000) });
  }

  async function readVersion(pointer: ReturnType<typeof readPointer>, pointerBytes: number): Promise<Snapshot> {
    const { snapshotId, publishedAt, expiresAt, manifestPath } = pointer;
    const manifestResponse = await request(manifestPath);
    requireValid(manifestResponse.ok, "Manifest fetch failed");
    const manifestBuffer = await manifestResponse.arrayBuffer();
    requireValid(manifestBuffer.byteLength > 0 && manifestBuffer.byteLength <= maxManifestBytes, "Manifest size out of bounds");
    const manifest = object(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(manifestBuffer)), MANIFEST_KEYS);
    verifyVersion(manifest, snapshotId);
    requireValid(timestamp(manifest.published_at) === publishedAt, "Manifest timestamp mismatch");
    if ("coverage" in manifest) validateCoverage(manifest.coverage);
    const sourcePolicies = readSources(manifest.sources);
    const files = object(manifest.files, ["jobs", "facets"]);
    // Checked on declared sizes before any data file is requested. Each file must then match its size.
    const declaredBytes = (["jobs", "facets"] as const).map((name) => integer(object(files[name], FILE_KEYS).bytes, 1));
    const totalBytes = declaredBytes.reduce((sum, bytes) => sum + bytes, pointerBytes + manifestBuffer.byteLength);
    requireValid(totalBytes <= maxSnapshotBytes, `snapshot ${totalBytes} bytes exceeds ${maxSnapshotBytes} byte limit`);

    async function readDataFile(name: "jobs" | "facets") {
      const descriptor = object(files[name], FILE_KEYS);
      const path = `/data/v/${snapshotId}/${name}.json`;
      const bytes = integer(descriptor.bytes, 1);
      requireValid(descriptor.url === path && typeof descriptor.sha256 === "string" && /^[a-f0-9]{64}$/.test(descriptor.sha256), "Invalid file descriptor");
      const response = await request(path);
      requireValid(response.ok, `${name} fetch failed`);
      const buffer = await response.arrayBuffer();
      requireValid(buffer.byteLength === bytes, `${name} byte count mismatch`);
      const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", buffer));
      requireValid(Array.from(digest, (byte) => byte.toString(16).padStart(2, "0")).join("") === descriptor.sha256, `${name} checksum mismatch`);
      const value = object(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(buffer)), name === "jobs" ? JOBS_KEYS : FACETS_KEYS);
      verifyVersion(value, snapshotId);
      return value;
    }

    const [jobsData, facetsData] = await Promise.all([readDataFile("jobs"), readDataFile("facets")]);
    const jobs = readJobs(jobsData.jobs, sourcePolicies, publishedAt);
    const facets = readFacets(facetsData.facets, jobs);
    const sources = Object.fromEntries([...sourcePolicies].map(([key, { label, site_url }]) => [key, { label, site_url }]));
    return { id: snapshotId, publishedAt, expiresAt, jobs, facets, sources };
  }

  /** What current.json says now. Throws when it, or the version it names, cannot be validated. */
  async function fetchCurrent(): Promise<Confirmed> {
    // no-cache always asks the server, and lets it answer 304 when it sent a validator.
    const response = await request("/data/current.json", "no-cache");
    if (response.status === 404) return { kind: "unpublished" };
    requireValid(response.ok, "current.json fetch failed");
    const pointerBuffer = await response.arrayBuffer();
    requireValid(pointerBuffer.byteLength > 0 && pointerBuffer.byteLength <= maxManifestBytes, "Pointer size out of bounds");
    const pointer = readPointer(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(pointerBuffer)));
    if (freshness(pointer, now()) === "expired") return { kind: "expired" };
    const key = pointer.snapshotId;
    if (!versions.has(key)) {
      versions.set(key, readVersion(pointer, pointerBuffer.byteLength).catch((error: unknown) => {
        versions.delete(key);
        throw error;
      }));
    }
    const snapshot = await versions.get(key);
    requireValid(snapshot?.publishedAt === pointer.publishedAt && snapshot.expiresAt === pointer.expiresAt, "Snapshot mismatch");
    return { kind: "ready", snapshot };
  }

  function settle(confirmed: Confirmed | undefined, startedAt: number): SnapshotResult {
    // An answer that arrives this late (a suspended tab) no longer confirms anything.
    if (confirmed && now() - startedAt < checkEveryMs) {
      lastConfirmed = undefined;
      if (confirmed.kind === "ready") {
        lastConfirmed = { snapshot: confirmed.snapshot, at: startedAt };
        // A page can stay open across many publications: keep only the current one.
        for (const key of versions.keys()) if (key !== confirmed.snapshot.id) versions.delete(key);
      }
      return confirmed;
    }
    // Fall back only after a failed check, never after a withdrawal or expiry, and only briefly.
    if (lastConfirmed) {
      const { snapshot, at } = lastConfirmed;
      const until = Math.min(at + checkEveryMs, Date.parse(snapshot.expiresAt));
      if (now() >= at && now() < until) return { kind: "stale", snapshot, reason: "unavailable", until };
    }
    lastConfirmed = undefined;
    return { kind: "unavailable" };
  }

  /** One check at a time. A newer check replaces an abandoned one, whose answer is then ignored. */
  function check() {
    const startedAt = now();
    if (latest && !latest.done && Math.abs(startedAt - latest.startedAt) < abandonCheckAfterMs) return latest.result;
    const started: Check = {
      startedAt,
      done: false,
      result: fetchCurrent().catch(() => undefined).then((confirmed) => {
        started.done = true;
        return latest && latest !== started ? latest.result : settle(confirmed, startedAt);
      }),
    };
    latest = started;
    return started.result;
  }

  const untilNextCheck = () => (latest ? Math.min(checkEveryMs, Math.max(0, latest.startedAt + checkEveryMs - now())) : 0);

  return {
    /** The latest answer while it is current, otherwise a new check. */
    read: () => (latest && (!latest.done || untilNextCheck() > 0) ? latest.result : check()),
    /** Checks current.json again. An unchanged snapshot is not downloaded again. */
    reload: check,
    untilNextCheck,
  };
}

export const snapshotReader = createSnapshotReader();

import { expect, test } from "@playwright/test";
import { createHash } from "node:crypto";
import { emptySearch, parseSearch, searchHref, searchJobs, unknownFacets } from "../src/lib/search";
import { createSnapshotReader } from "../src/lib/snapshot";
import { fixtureFiles } from "./fixture";

const now = Date.parse("2026-01-05T12:00:00Z");

function reader(settings?: Parameters<typeof fixtureFiles>[0]) {
  const { files } = fixtureFiles(settings, now);
  const requests: string[] = [];
  const fetchFile: typeof fetch = async (input) => {
    const path = String(input);
    requests.push(path);
    return path in files ? new Response(files[path]) : new Response(null, { status: 404 });
  };
  return { ...createSnapshotReader(fetchFile, () => now), requests };
}

function makeSnapshotFiles(overrides: {
  pointer?: Partial<Record<string, unknown>>;
  manifest?: Partial<Record<string, unknown>>;
  jobs?: Array<Record<string, unknown>>;
  facets?: Partial<Record<string, unknown>>;
  fileBytes?: Partial<Record<string, number>>;
} = {}) {
  const source = "test_publisher";
  const root = "/data/v/test-v1";
  const publishedAt = "2026-01-01T00:00:00.000Z";
  const expiresAt = "2026-02-01T00:00:00.000Z";

  const defaultJobs = Array.from({ length: 24 }, (_, index) => {
    const num = index + 1;
    const country = num % 3 === 0 ? "NL" : "GB";
    return {
      row_id: index,
      country,
      posting_key: `${source}:${country}:${String(num).padStart(2, "0")}`,
      title: `Fixture Engineer ${num}`,
      company: num === 1 ? "Needle Company" : "Fixture Company",
      location: country === "NL" ? "Test Amsterdam" : "Test London",
      role_id: num % 4 === 0 ? "data_analyst" : "data_engineer",
      mode: num % 2 === 0 ? "remote" : "hybrid",
      published_at: publishedAt,
      skill_ids: num % 2 === 0 ? ["sql", "python"] : ["sql"],
      source,
      source_url: `https://publisher.example/listing/${num}?tracking=approved`,
    };
  });
  const jobs = overrides.jobs ?? defaultJobs;

  const facetDefinitions = {
    role: [["data_engineer", "Data Engineer"], ["data_analyst", "Data Analyst"]],
    country: [["GB", "United Kingdom"], ["NL", "Netherlands"]],
    mode: [["remote", "Remote"], ["hybrid", "Hybrid"]],
    skill: [["sql", "SQL"], ["python", "Python"]],
  } as const;
  const computedFacets: Record<string, Array<{ id: string; label: string; rows: number[] }>> = {
    role: [], country: [], mode: [], skill: [],
  };
  for (const key of Object.keys(facetDefinitions) as Array<keyof typeof facetDefinitions>) {
    for (const [id, label] of facetDefinitions[key]) {
      const rows = jobs
        .filter((job) => {
          const values: Record<string, string[]> = {
            role: [String(job.role_id)],
            country: [String(job.country)],
            mode: job.mode ? [String(job.mode)] : [],
            skill: Array.isArray(job.skill_ids) ? (job.skill_ids as string[]) : [],
          };
          return values[key].includes(id);
        })
        .map((job) => Number(job.row_id))
        .sort((a, b) => a - b);
      if (rows.length > 0) computedFacets[key].push({ id, label, rows });
    }
  }
  const facets = overrides.facets ?? computedFacets;

  const jobsBody = JSON.stringify({ schema_version: 1, snapshot_id: "test-v1", jobs });
  const facetsBody = JSON.stringify({ schema_version: 1, snapshot_id: "test-v1", facets });
  const describe = (name: string, body: string) => ({
    url: `${root}/${name}.json`,
    bytes: Buffer.byteLength(body),
    sha256: createHash("sha256").update(body).digest("hex"),
  });

  const manifest = {
    snapshot_id: "test-v1",
    schema_version: 1,
    published_at: publishedAt,
    sources: {
      [source]: {
        public_index: true,
        label: "Fixture Publisher",
        site_url: "https://publisher.example",
        link_origins: ["https://publisher.example"],
      },
    },
    files: { jobs: describe("jobs", jobsBody), facets: describe("facets", facetsBody) },
    ...overrides.manifest,
  };

  if (overrides.fileBytes?.jobs !== undefined) manifest.files.jobs.bytes = overrides.fileBytes.jobs;
  if (overrides.fileBytes?.facets !== undefined) manifest.files.facets.bytes = overrides.fileBytes.facets;

  const pointer = {
    snapshot_id: "test-v1",
    schema_version: 1,
    manifest_url: `${root}/manifest.json`,
    published_at: publishedAt,
    expires_at: expiresAt,
    ...overrides.pointer,
  };

  const files: Record<string, string> = {
    "/data/current.json": JSON.stringify(pointer),
    [`${root}/manifest.json`]: JSON.stringify(manifest),
    [`${root}/jobs.json`]: jobsBody,
    [`${root}/facets.json`]: facetsBody,
  };
  return { files, jobs, facets };
}

function snapshotReaderFor(files: Record<string, string>, testNow = now) {
  const fetchFile: typeof fetch = async (input) => {
    const path = String(input);
    return path in files ? new Response(files[path]) : new Response(null, { status: 404 });
  };
  return createSnapshotReader(fetchFile, () => testNow);
}

test("URL state round-trips, validates and deduplicates query values", () => {
  const state = parseSearch("?role=data_engineer&role=data_engineer&country=GB&country=NL&skill=sql&skillMatch=any&sort=oldest&page=2&q=Needle+Company");
  expect(state.role).toEqual(["data_engineer"]);
  expect(state.country).toEqual(["GB", "NL"]);
  expect(parseSearch(new URL(searchHref("/jobs", state), "https://test.example").search)).toEqual(state);
  expect(parseSearch("page=-2&country=%2F&skillMatch=bad&sort=bad")).toEqual(emptySearch);
});

test("filter groups, skill match, keyword, sort and pagination use snapshot rows", async () => {
  const result = await reader().read();
  expect(result.kind).toBe("ready");
  if (result.kind !== "ready") throw new Error("Fixture should be valid");
  const snapshot = result.snapshot;
  const state = parseSearch("country=NL&country=GB&role=data_engineer&mode=remote&skill=sql&skill=python");
  expect(searchJobs(snapshot, state).jobs.map(({ row_id }) => row_id).sort((a, b) => a - b)).toEqual([1, 5, 9, 13, 17, 21]);
  expect(searchJobs(snapshot, { ...state, mode: ["hybrid"] }).jobs).toEqual([]);
  expect(searchJobs(snapshot, { ...state, mode: ["hybrid"], skillMatch: "any", q: "nEEdle" }).jobs.map(({ row_id }) => row_id)).toEqual([0]);
  const first = searchJobs(snapshot, emptySearch);
  const second = searchJobs(snapshot, { ...emptySearch, page: 2 });
  expect(first.jobs).toHaveLength(20);
  expect(second.jobs).toHaveLength(4);
  expect([...first.jobs, ...second.jobs].map(({ posting_key }) => posting_key)).toEqual(snapshot.jobs.map(({ posting_key }) => posting_key).sort());
  expect(searchJobs(snapshot, { ...emptySearch, sort: "oldest" }).jobs).toEqual(first.jobs);
  const older = { ...snapshot.jobs[0], published_at: "2019-01-01T00:00:00.000Z" };
  const mixed = { ...snapshot, jobs: [older, ...snapshot.jobs.slice(1)] };
  expect(searchJobs(mixed, { ...emptySearch, sort: "oldest" }).jobs[0]).toBe(older);
  expect(searchJobs(mixed, emptySearch).jobs).not.toContain(older);
  expect(unknownFacets({ ...state, country: ["ZZ"] }, snapshot.facets)).toEqual(["ZZ"]);
  expect(snapshot.jobs[0]).not.toHaveProperty("unapproved_note");
});

test("concurrent readers share a load and refresh reuses immutable version files", async () => {
  const { read, reload, requests } = reader();
  const results = await Promise.all([read(), read(), read()]);
  expect(results[0]).toBe(results[1]);
  await reload();
  expect(requests.filter((path) => path === "/data/current.json")).toHaveLength(2);
  expect(requests.filter((path) => path.startsWith("/data/v/"))).toHaveLength(3);
  expect(requests.some((path) => path.includes("metrics"))).toBe(false);
});

for (const invalid of ["checksum", "version", "index", "source", "link", "missing"] as const) {
  test(`rejects a snapshot with invalid ${invalid}`, async () => {
    expect(await reader({ invalid }).read()).toEqual({ kind: "unavailable" });
  });
}

test("expired pointer suppresses its version before fetching files", async () => {
  const { read, requests } = reader({ expired: true });
  expect(await read()).toEqual({ kind: "expired" });
  expect(requests).toEqual(["/data/current.json"]);
});

test("accepts valid empty snapshot with four empty facet arrays", async () => {
  const { files } = makeSnapshotFiles({ jobs: [] });
  const result = await snapshotReaderFor(files).read();
  expect(result.kind).toBe("ready");
  if (result.kind === "ready") {
    expect(result.snapshot.jobs).toEqual([]);
    expect(result.snapshot.facets).toEqual({ role: [], country: [], mode: [], skill: [] });
  }
});

test("enforces 0-based contiguous row_id without gaps or duplicates", async () => {
  const baseJob = (row_id: number, num: number) => ({
    row_id,
    country: "GB",
    posting_key: `test_publisher:GB:${String(num).padStart(2, "0")}`,
    title: `Job ${num}`,
    company: "Co",
    role_id: "data_engineer",
    published_at: "2026-01-01T00:00:00.000Z",
    skill_ids: ["sql"],
    source: "test_publisher",
    source_url: `https://publisher.example/listing/${num}`,
  });

  // Starts at 1 instead of 0
  expect((await snapshotReaderFor(makeSnapshotFiles({ jobs: [baseJob(1, 1), baseJob(2, 2)] }).files).read()).kind).toBe("unavailable");
  // Gap [0, 2]
  expect((await snapshotReaderFor(makeSnapshotFiles({ jobs: [baseJob(0, 1), baseJob(2, 2)] }).files).read()).kind).toBe("unavailable");
  // Duplicate [0, 0]
  expect((await snapshotReaderFor(makeSnapshotFiles({ jobs: [baseJob(0, 1), baseJob(0, 2)] }).files).read()).kind).toBe("unavailable");
});

test("accepts UTC seconds precision and rejects microseconds, offsets and rollover", async () => {
  const seconds = makeSnapshotFiles({
    pointer: { published_at: "2026-01-01T00:00:00Z", expires_at: "2026-02-01T00:00:00Z" },
    manifest: { published_at: "2026-01-01T00:00:00Z" },
  });
  expect((await snapshotReaderFor(seconds.files).read()).kind).toBe("ready");

  for (const badTs of ["2026-01-01T00:00:00.123456Z", "2026-01-01T00:00:00+00:00", "2026-02-30T00:00:00.000Z"]) {
    const bad = makeSnapshotFiles({ pointer: { published_at: badTs }, manifest: { published_at: badTs } });
    expect((await snapshotReaderFor(bad.files).read()).kind).toBe("unavailable");
  }
});

test("validates strict schema allowlist, NULL required fields, coverage, origins and control chars", async () => {
  // NULL required fields
  expect((await snapshotReaderFor(makeSnapshotFiles({ pointer: { schema_version: null } }).files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({ manifest: { schema_version: null } }).files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({
    jobs: [{ row_id: null, posting_key: "test_publisher:GB:01", title: "Job", company: "Co", country: "GB", role_id: "data_engineer", published_at: "2026-01-01T00:00:00.000Z", skill_ids: ["sql"], source: "test_publisher", source_url: "https://publisher.example/listing/1" }],
  }).files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({
    jobs: [{ row_id: 0, posting_key: null, title: "Job", company: "Co", country: "GB", role_id: "data_engineer", published_at: "2026-01-01T00:00:00.000Z", skill_ids: ["sql"], source: "test_publisher", source_url: "https://publisher.example/listing/1" }],
  }).files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({
    jobs: [{ row_id: 0, posting_key: "test_publisher:GB:01", title: "Job", company: "Co", country: "GB", role_id: "data_engineer", published_at: "2026-01-01T00:00:00.000Z", skill_ids: ["sql"], source: "test_publisher", source_url: null }],
  }).files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({
    manifest: { sources: { test_publisher: { public_index: true, label: null, site_url: "https://publisher.example", link_origins: ["https://publisher.example"] } } },
  }).files).read()).kind).toBe("unavailable");

  // Extra unapproved properties rejected
  expect((await snapshotReaderFor(makeSnapshotFiles({ pointer: { extra_field: true } }).files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({ manifest: { unapproved_aggregate: { count: 1 } } }).files).read()).kind).toBe("unavailable");

  // Invalid coverage & non-bare or duplicate link_origins
  expect((await snapshotReaderFor(makeSnapshotFiles({ manifest: { coverage: { countries: ["gb"], roles: ["data_engineer"] } } }).files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({ manifest: { coverage: { countries: ["GB"], roles: ["data_engineer"], extra: 1 } } }).files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({ manifest: { coverage: { countries: ["GB", "GB"], roles: ["data_engineer"] } } }).files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({
    manifest: { sources: { test_publisher: { public_index: true, label: "Pub", site_url: "https://publisher.example", link_origins: ["https://publisher.example/jobs"] } } },
  }).files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({
    manifest: { sources: { test_publisher: { public_index: true, label: "Pub", site_url: "https://publisher.example", link_origins: ["https://publisher.example", "https://publisher.example/"] } } },
  }).files).read()).kind).toBe("unavailable");

  // Control character in title & zero bytes descriptor
  expect((await snapshotReaderFor(makeSnapshotFiles({
    jobs: [{ row_id: 0, posting_key: "test_publisher:GB:01", title: "Bad\u0000Title", company: "Co", country: "GB", role_id: "data_engineer", published_at: "2026-01-01T00:00:00.000Z", skill_ids: [], source: "test_publisher", source_url: "https://publisher.example/1" }],
  }).files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({ fileBytes: { jobs: 0 } }).files).read()).kind).toBe("unavailable");
});

test("applies one 2,000,000-byte budget to the four snapshot files together", async () => {
  const bigJobs = Array.from({ length: 4000 }, (_, i) => ({
    row_id: i,
    posting_key: `test_publisher:GB:${String(i).padStart(5, "0")}`,
    title: "A".repeat(400),
    company: "Test Company",
    country: "GB",
    role_id: "data_engineer",
    published_at: "2026-01-01T00:00:00.000Z",
    skill_ids: ["sql"],
    source: "test_publisher",
    source_url: `https://publisher.example/listing/${i}`,
  }));
  const { files } = makeSnapshotFiles({ jobs: bigJobs });
  expect(Buffer.byteLength(files["/data/v/test-v1/jobs.json"])).toBeGreaterThan(2_000_000);
  expect((await snapshotReaderFor(files).read()).kind).toBe("unavailable");
  expect((await snapshotReaderFor(makeSnapshotFiles({ fileBytes: { jobs: 3_000_000 } }).files).read()).kind).toBe("unavailable");

  // Exactly at the budget loads. One more byte is refused before any data file is requested.
  const small = makeSnapshotFiles().files;
  const root = "/data/v/test-v1";
  const pad = (over: number) => {
    const files = { ...small };
    const manifest = JSON.parse(files[`${root}/manifest.json`]);
    const jobsBody = files[`${root}/jobs.json`];
    const others = () => ["/data/current.json", `${root}/manifest.json`, `${root}/facets.json`]
      .reduce((sum, path) => sum + Buffer.byteLength(files[path]), 0);
    manifest.files.jobs.bytes = 1_000_000; // same number of digits as the final size
    files[`${root}/manifest.json`] = JSON.stringify(manifest);
    const body = jobsBody.padEnd(2_000_000 - others() + over, " "); // ASCII, still valid JSON
    manifest.files.jobs = { ...manifest.files.jobs, bytes: body.length, sha256: createHash("sha256").update(body).digest("hex") };
    files[`${root}/jobs.json`] = body;
    files[`${root}/manifest.json`] = JSON.stringify(manifest);
    expect(others() + body.length).toBe(2_000_000 + over);
    return files;
  };
  expect((await snapshotReaderFor(pad(0)).read()).kind).toBe("ready");
  const requested: string[] = [];
  const over = pad(1);
  const refusing = createSnapshotReader(async (input) => {
    requested.push(String(input));
    return new Response(over[String(input)]);
  }, () => now);
  expect((await refusing.read()).kind).toBe("unavailable");
  expect(requested).toEqual(["/data/current.json", `${root}/manifest.json`]);
});

test("rejects mismatched facet rows and missing required facet options", async () => {
  const mismatch = makeSnapshotFiles({
    facets: {
      role: [{ id: "data_engineer", label: "Data Engineer", rows: [0, 1, 999] }],
      country: [{ id: "GB", label: "United Kingdom", rows: [] }],
      mode: [{ id: "remote", label: "Remote", rows: [] }],
      skill: [{ id: "sql", label: "SQL", rows: [] }],
    },
  });
  expect((await snapshotReaderFor(mismatch.files).read()).kind).toBe("unavailable");

  const missingOpt = makeSnapshotFiles({
    facets: {
      role: [],
      country: [{ id: "GB", label: "United Kingdom", rows: [] }],
      mode: [{ id: "remote", label: "Remote", rows: [] }],
      skill: [{ id: "sql", label: "SQL", rows: [] }],
    },
  });
  expect((await snapshotReaderFor(missingOpt.files).read()).kind).toBe("unavailable");
});

test("single reader preserves last-known-good on corrupt reload and clears on explicit expiry or 404", async () => {
  let activeFiles = makeSnapshotFiles().files;
  let currentNow = now;
  const fetchFile: typeof fetch = async (input) => {
    const path = String(input);
    return path in activeFiles ? new Response(activeFiles[path]) : new Response(null, { status: 404 });
  };
  const sharedReader = createSnapshotReader(fetchFile, () => currentNow);

  const first = await sharedReader.read();
  expect(first.kind).toBe("ready");

  // Reload sees corrupt pointer/checksum -> serves unexpired last-known-good marked stale
  activeFiles = {
    ...activeFiles,
    "/data/current.json": activeFiles["/data/current.json"].replace('"test-v1"', '"bad-v2"'),
  };
  const degraded = await sharedReader.reload();
  expect(degraded.kind).toBe("stale");
  if (degraded.kind === "stale") {
    expect(degraded.reason).toBe("unavailable");
    expect(degraded.snapshot.jobs[0].company).toBe("Needle Company");
  }

  // Explicit 404 clears last-known-good (fail-closed)
  activeFiles = {};
  expect(await sharedReader.reload()).toEqual({ kind: "unpublished" });
  expect(await sharedReader.read()).toEqual({ kind: "unpublished" });

  // Reload valid again, then advance clock past expiry -> explicit expired clears last-known-good
  activeFiles = makeSnapshotFiles().files;
  expect((await sharedReader.reload()).kind).toBe("ready");
  currentNow = Date.parse("2026-02-02T00:00:00Z");
  expect(await sharedReader.reload()).toEqual({ kind: "expired" });
});

test("withdrawal and expiry always win over last-known-good", async () => {
  let files: Record<string, string> | undefined = makeSnapshotFiles({ pointer: { expires_at: "2026-01-06T00:00:00.000Z" } }).files;
  let clock = Date.parse("2026-01-05T12:00:00Z");
  const reader = createSnapshotReader(async (input) => {
    if (!files) throw new TypeError("network down");
    return String(input) in files ? new Response(files[String(input)]) : new Response(null, { status: 404 });
  }, () => clock);
  expect((await reader.read()).kind).toBe("ready");

  // A network failure keeps the unexpired snapshot, only until its own expiry.
  const published = files;
  files = undefined;
  expect((await reader.reload()).kind).toBe("stale");
  clock = Date.parse("2026-01-06T00:00:00Z");
  expect(await reader.reload()).toEqual({ kind: "unavailable" });

  // After an explicit withdrawal (no pointer) a later failure must not bring the snapshot back.
  clock = Date.parse("2026-01-05T12:00:00Z");
  files = published;
  expect((await reader.reload()).kind).toBe("ready");
  files = {};
  expect(await reader.reload()).toEqual({ kind: "unpublished" });
  files = undefined;
  expect(await reader.reload()).toEqual({ kind: "unavailable" });
});

test("representative near-2MB snapshot validates and filters within 150 ms", async () => {
  const count = 4500;
  const roles = ["data_engineer", "data_analyst", "analytics_engineer"] as const;
  const countries = ["GB", "NL", "DE"] as const;
  const modes = ["remote", "hybrid", "onsite"] as const;
  const skillPool = ["sql", "python", "apache_spark", "dbt", "aws", "snowflake"];
  const source = "test_publisher";

  const jobs = Array.from({ length: count }, (_, i) => {
    const country = countries[i % countries.length];
    const day = String((i % 28) + 1).padStart(2, "0");
    return {
      row_id: i,
      posting_key: `${source}:${country}:${String(i).padStart(5, "0")}`,
      title: `Senior Platform Data Engineer ${i} Specialist`,
      company: i === 2500 ? "Needle Analytics Ltd" : `Example Corporation ${i % 200}`,
      location: country === "GB" ? "London" : country === "NL" ? "Amsterdam" : "Berlin",
      country,
      role_id: roles[i % roles.length],
      mode: modes[i % modes.length],
      published_at: `2025-12-${day}T10:00:00.000Z`,
      skill_ids: [skillPool[i % skillPool.length], skillPool[(i + 1) % skillPool.length]],
      source,
      source_url: `https://publisher.example/listing/${i}?tracking=approved`,
    };
  });

  const facetLabels: Record<string, Record<string, string>> = {
    role: { data_engineer: "Data Engineer", data_analyst: "Data Analyst", analytics_engineer: "Analytics Engineer" },
    country: { GB: "United Kingdom", NL: "Netherlands", DE: "Germany" },
    mode: { remote: "Remote", hybrid: "Hybrid", onsite: "On-site" },
    skill: { sql: "SQL", python: "Python", apache_spark: "Apache Spark", dbt: "dbt", aws: "AWS", snowflake: "Snowflake" },
  };
  const facets: Record<string, Array<{ id: string; label: string; rows: number[] }>> = { role: [], country: [], mode: [], skill: [] };
  for (const key of ["role", "country", "mode", "skill"] as const) {
    for (const [id, label] of Object.entries(facetLabels[key])) {
      const rows = jobs
        .filter((j) => {
          const vals = key === "role" ? [j.role_id] : key === "country" ? [j.country] : key === "mode" ? [j.mode] : j.skill_ids;
          return vals.includes(id);
        })
        .map((j) => j.row_id);
      facets[key].push({ id, label, rows });
    }
  }

  const { files } = makeSnapshotFiles({ jobs, facets });
  const jobsBytes = Buffer.byteLength(files["/data/v/test-v1/jobs.json"]);
  const facetsBytes = Buffer.byteLength(files["/data/v/test-v1/facets.json"]);
  expect(jobsBytes).toBeGreaterThan(1_500_000);
  const totalBytes = Object.values(files).reduce((sum, body) => sum + Buffer.byteLength(body), 0);
  expect(totalBytes).toBeLessThanOrEqual(2_000_000);

  const loadStart = performance.now();
  const loaded = await snapshotReaderFor(files).read();
  const loadMs = performance.now() - loadStart;
  expect(loaded.kind).toBe("ready");
  if (loaded.kind !== "ready") throw new Error("Expected ready snapshot");

  // Warm cache on first search, then measure cached filtering + sorting + keyword search
  const s1Start = performance.now();
  const rEmpty = searchJobs(loaded.snapshot, emptySearch);
  const coldSearchMs = performance.now() - s1Start;

  const s2Start = performance.now();
  const rFiltered = searchJobs(loaded.snapshot, {
    role: ["data_engineer"], country: ["GB", "NL"], mode: ["remote"], skill: ["sql", "python"],
    q: "", skillMatch: "all", sort: "oldest", page: 1,
  });
  const filteredMs = performance.now() - s2Start;

  const s3Start = performance.now();
  const rKeyword = searchJobs(loaded.snapshot, {
    ...emptySearch, q: "needle analytics",
  });
  const keywordMs = performance.now() - s3Start;

  console.log(
    `BENCH_7B count=${count} jobsBytes=${jobsBytes} facetsBytes=${facetsBytes} ` +
    `loadMs=${loadMs.toFixed(2)} coldSearchMs=${coldSearchMs.toFixed(2)} ` +
    `filteredMs=${filteredMs.toFixed(2)} keywordMs=${keywordMs.toFixed(2)}`,
  );

  expect(rEmpty.jobs).toHaveLength(20);
  expect(rFiltered.jobs.length).toBeGreaterThan(0);
  expect(rKeyword.jobs.map((j) => j.row_id)).toEqual([2500]);
  expect(coldSearchMs).toBeLessThan(150);
  expect(filteredMs).toBeLessThan(150);
  expect(keywordMs).toBeLessThan(150);
});

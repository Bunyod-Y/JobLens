import { expect, test } from "@playwright/test";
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
  expect(searchJobs(snapshot, state).jobs.map(({ row_id }) => row_id).sort((a, b) => a - b)).toEqual([2, 6, 10, 14, 18, 22]);
  expect(searchJobs(snapshot, { ...state, mode: ["hybrid"] }).jobs).toEqual([]);
  expect(searchJobs(snapshot, { ...state, mode: ["hybrid"], skillMatch: "any", q: "nEEdle" }).jobs.map(({ row_id }) => row_id)).toEqual([1]);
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

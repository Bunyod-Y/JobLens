import { createHash } from "node:crypto";
import type { Page } from "@playwright/test";
import { facetKeys, type FacetOption, type Facets, type Job } from "../src/lib/search";

export const fixtureOrigin = "https://publisher.example";

const source = "test_publisher";
const root = "/data/v/test-v1";
const day = 24 * 60 * 60 * 1000;

function listing(row: number): Job {
  const country = row % 3 === 0 ? "NL" : "GB";
  return {
    row_id: row, posting_key: `${source}:${country}:${String(row).padStart(2, "0")}`,
    title: `Fixture Engineer ${row}`, company: row === 1 ? "Needle Company" : "Fixture Company",
    location: country === "NL" ? "Test Amsterdam" : "Test London", country,
    role_id: row % 4 === 0 ? "data_analyst" : "data_engineer", mode: row % 2 === 0 ? "remote" : "hybrid",
    published_at: "2020-01-01T00:00:00.000Z", skill_ids: row % 2 === 0 ? ["sql", "python"] : ["sql"],
    source, source_url: `${fixtureOrigin}/listing/${row}?tracking=approved`,
  };
}

function options(jobs: Job[]): Facets {
  const definitions = {
    role: [["data_engineer", "Data Engineer"], ["data_analyst", "Data Analyst"]],
    country: [["GB", "United Kingdom"], ["NL", "Netherlands"]],
    mode: [["remote", "Remote"], ["hybrid", "Hybrid"]],
    skill: [["sql", "SQL"], ["python", "Python"]],
  };
  const facets: Facets = { role: [], country: [], mode: [], skill: [] };
  for (const key of facetKeys) {
    facets[key] = definitions[key].map(([id, label]): FacetOption => ({
      id, label,
      rows: jobs.filter((job) => ({ role: [job.role_id], country: [job.country], mode: [job.mode], skill: job.skill_ids })[key].includes(id)).map((job) => job.row_id),
    }));
  }
  return facets;
}

type FixtureOptions = {
  ageDays?: number;
  expired?: boolean;
  empty?: boolean;
  invalid?: "checksum" | "version" | "index" | "source" | "link" | "missing";
};

export function fixtureFiles({ ageDays = 0.25, expired, empty, invalid }: FixtureOptions = {}, now = Date.now()) {
  const publishedAt = new Date(now - ageDays * day).toISOString();
  const expiresAt = new Date(now + (expired ? -0.1 : 2) * day).toISOString();
  const jobs = empty ? [] : Array.from({ length: 24 }, (_, index) => listing(index + 1));
  const facets = options(jobs);
  if (invalid === "index") facets.role[0].rows.push(1000);
  if (invalid === "link") jobs[0].source_url = "https://unapproved.example/listing";
  const version = { snapshot_id: "test-v1", schema_version: 1 };
  const jobsBody = JSON.stringify({ ...version, jobs: jobs.map((job) => ({ ...job, unapproved_note: "FIXTURE_PRIVATE" })) });
  const facetsBody = JSON.stringify({ ...version, facets });
  const describe = (name: string, body: string) => ({
    url: `${root}/${name}.json`, bytes: Buffer.byteLength(body),
    sha256: createHash("sha256").update(body).digest("hex"),
  });
  const manifest = {
    ...version, published_at: publishedAt,
    sources: { [source]: { public_index: invalid !== "source", label: "Fixture Publisher", site_url: fixtureOrigin, link_origins: [fixtureOrigin] } },
    files: { jobs: describe("jobs", jobsBody), facets: describe("facets", facetsBody), metrics: { url: `${root}/metrics.json` } },
    unapproved_aggregate: { label: "FIXTURE_PRIVATE" },
  };
  const files: Record<string, string> = {
    "/data/current.json": JSON.stringify({ ...version, schema_version: invalid === "version" ? 9 : 1, manifest_url: `${root}/manifest.json`, published_at: publishedAt, expires_at: expiresAt }),
    [`${root}/manifest.json`]: JSON.stringify(manifest),
    [`${root}/jobs.json`]: invalid === "checksum" ? jobsBody.replace("Needle", "Noodle") : jobsBody,
    [`${root}/facets.json`]: facetsBody,
  };
  if (invalid === "missing") delete files[`${root}/facets.json`];
  return { files, jobs, facets };
}

export async function interceptSnapshot(page: Page, settings?: FixtureOptions) {
  const { files } = fixtureFiles(settings);
  const requests: string[] = [];
  await page.route("**/data/**", async (route) => {
    const path = new URL(route.request().url()).pathname;
    requests.push(path);
    if (!(path in files)) return route.fulfill({ status: 404, body: "" });
    return route.fulfill({ contentType: "application/json", body: files[path] });
  });
  return requests;
}

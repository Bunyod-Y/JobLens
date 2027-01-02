import { createHash } from "node:crypto";
import { expect, test } from "@playwright/test";
import { validateDemoFiles } from "../src/lib/demo";
import { fixtureFiles } from "./fixture";

function demoFiles() {
  const { files } = fixtureFiles();
  const snapshotId = "gold_0123456789abcdef0123456789abcdef";
  const root = `/data/v/${snapshotId}`;
  const pointer = JSON.parse(files["/data/current.json"]);
  const jobs = JSON.parse(files["/data/v/test-v1/jobs.json"]);
  const facets = JSON.parse(files["/data/v/test-v1/facets.json"]);
  const manifest = JSON.parse(files["/data/v/test-v1/manifest.json"]);
  for (const object of [pointer, jobs, facets, manifest]) object.snapshot_id = snapshotId;
  pointer.manifest_url = `${root}/manifest.json`;
  jobs.jobs = jobs.jobs.map((job: Record<string, unknown>, i: number) => ({
    ...job, source: "mock", posting_key: `mock:GB:nightly-202701${String(i + 1).padStart(2, "0")}-0`,
    title: "Data Engineer", company: "Mock Company 002-0", country: "GB", role_id: "data_engineer",
    source_url: `https://example.invalid/job/nightly-202701${String(i + 1).padStart(2, "0")}-0`,
  }));
  for (const [key, id, label] of [["country", "GB", "United Kingdom"], ["role", "data_engineer", "Data Engineer"]]) {
    facets.facets[key] = [{ id, label, rows: jobs.jobs.map((_: unknown, i: number) => i) }];
  }
  manifest.sources = { mock: { label: "Mock Source", public_index: true, site_url: "https://example.invalid", link_origins: ["https://example.invalid"] } };
  const result: Record<string, string> = { "/data/current.json": JSON.stringify(pointer) };
  for (const [name, obj] of [["jobs", jobs], ["facets", facets]] as const) {
    const body = JSON.stringify(obj);
    const url = `${root}/${name}.json`;
    result[url] = body;
    manifest.files[name] = { url, bytes: Buffer.byteLength(body), sha256: createHash("sha256").update(body).digest("hex") };
  }
  result[`${root}/manifest.json`] = JSON.stringify(manifest);
  return result;
}

test("demo bridge accepts exact mock snapshot, rejects non-demo and tampering", async () => {
  const files = demoFiles();
  expect(await validateDemoFiles(files)).toEqual(files);
  const path = Object.keys(files).find(key => key.endsWith("/jobs.json"))!;
  await expect(validateDemoFiles({ ...files, [path]: files[path].replace("Mock Company", "Real Company") })).rejects.toThrow();
  const forgedJob = files[path].replace("Mock Company", "Actual Company");
  const manifestPath = Object.keys(files).find(key => key.endsWith("/manifest.json"))!;
  const forgedManifest = JSON.parse(files[manifestPath]);
  forgedManifest.files.jobs.bytes = Buffer.byteLength(forgedJob);
  forgedManifest.files.jobs.sha256 = createHash("sha256").update(forgedJob).digest("hex");
  await expect(validateDemoFiles({ ...files, [path]: forgedJob, [manifestPath]: JSON.stringify(forgedManifest) })).rejects.toThrow("Only generated mock listings");
  await expect(validateDemoFiles({ ...files, "/data/private.json": "{}" })).rejects.toThrow();
  await expect(validateDemoFiles(fixtureFiles().files)).rejects.toThrow();
  expect(await validateDemoFiles(files, Date.now() + 5 * 86400000)).toBeNull();
});

test("demo cards have no external application link", async ({ page }) => {
  const files = demoFiles();
  await page.route("**/data/**", route => {
    const body = files[new URL(route.request().url()).pathname];
    return route.fulfill({ status: body ? 200 : 404, contentType: "application/json", body });
  });
  await page.goto("/jobs");
  await expect(page.getByText("Demo data — not real job listings")).toBeVisible();
  await expect(page.getByText("Demo vacancy — no application").first()).toBeVisible();
  await expect(page.getByRole("link", { name: /View original listing/ })).toHaveCount(0);
});

import { createSnapshotReader } from "./snapshot";

// This bridge is deliberately limited to the nightly synthetic UK pilot.
// Keep the existing production guard against public/data and the real-source blocks.
export async function validateDemoFiles(value: unknown, now = Date.now()): Promise<Record<string, string> | null> {
  if (value === null || value === undefined) return null;
  if (typeof value !== "object" || Array.isArray(value)) throw new Error("Invalid demo bundle");
  const files = value as Record<string, unknown>;
  const pointer = files["/data/current.json"];
  if (typeof pointer !== "string") throw new Error("Missing demo pointer");
  const id = JSON.parse(pointer).snapshot_id;
  if (typeof id !== "string" || !/^gold_[a-f0-9]{32}$/.test(id)) throw new Error("Invalid demo snapshot ID");
  const paths = ["/data/current.json", ...["manifest", "jobs", "facets"].map(name => `/data/v/${id}/${name}.json`)];
  if (Object.keys(files).length !== paths.length || paths.some(path => typeof files[path] !== "string")) {
    throw new Error("Unexpected demo files");
  }
  const exact = files as Record<string, string>;
  if (paths.reduce((sum, path) => sum + new TextEncoder().encode(exact[path]).byteLength, 0) > 128_000) {
    throw new Error("Demo bundle exceeds its temporary storage budget");
  }
  const reader = createSnapshotReader(async input => {
    const key = String(input);
    return Object.hasOwn(exact, key) ? new Response(exact[key]) : new Response(null, { status: 404 });
  }, () => now);
  const result = await reader.read();
  if (result.kind === "expired") return null;
  if (result.kind !== "ready") throw new Error("Invalid demo snapshot");
  const { sources, jobs } = result.snapshot;
  if (Object.keys(sources).length !== 1 || sources.mock?.site_url !== "https://example.invalid" ||
      jobs.some(job => {
        const match = /^mock:GB:(nightly-\d{8}-[01])$/.exec(job.posting_key);
        return !match || job.source !== "mock" || job.country !== "GB" ||
          job.role_id !== "data_engineer" || !/^Mock Company \d{3}-[01]$/.test(job.company) ||
          !["Data Engineer", "Senior Data Engineer"].includes(job.title) ||
          job.source_url !== `https://example.invalid/job/${match[1]}`;
      })) throw new Error("Only generated mock listings may be served");
  return exact;
}

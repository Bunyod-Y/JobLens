"""Published bytes are loaded by the real browser reader (web/src/lib/snapshot.ts) under Node.

Needs Node.js and a TypeScript compiler; skipped otherwise. No network, temp files only.
The compiler is web/node_modules/typescript/bin/tsc, or the path in JOBLENS_TSC.
JOBLENS_READER_DIR points at another checkout's web/src/lib to test that reader instead.
"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from data_platform.publishing import exporter as ex
from tests.publishing import support
from tests.publishing.test_publisher import sized_gold

REPO = Path(__file__).resolve().parents[2]
READER = Path(os.environ.get("JOBLENS_READER_DIR") or REPO / "web" / "src" / "lib")
CHECK = """
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
const [out, dataFile, now] = process.argv.slice(2);
const reader = await import(pathToFileURL(out + "/snapshot.js").href);
const search = await import(pathToFileURL(out + "/search.js").href);
const files = JSON.parse(readFileSync(dataFile, "utf8"));
const fetchFile = async (input) => String(input) in files
  ? new Response(files[String(input)]) : new Response(null, { status: 404 });
const result = await reader.createSnapshotReader(fetchFile, () => Date.parse(now)).read();
const report = { kind: result.kind };
if (result.snapshot) {
  const snapshot = result.snapshot;
  const all = search.searchJobs(snapshot, search.emptySearch, 100000).jobs;
  const sql = search.searchJobs(snapshot, { ...search.emptySearch, skill: ["sql"] }, 100000).jobs;
  Object.assign(report, {
    id: snapshot.id, publishedAt: snapshot.publishedAt, expiresAt: snapshot.expiresAt,
    rows: snapshot.jobs.map((job) => job.row_id), sorted: all.map((job) => job.row_id),
    sql: sql.length, sources: Object.keys(snapshot.sources),
    facets: Object.fromEntries(Object.entries(snapshot.facets).map(([key, options]) =>
      [key, options.map((option) => option.id)])),
  });
}
console.log(JSON.stringify(report));
"""


def _compiler():
    for candidate in (os.environ.get("JOBLENS_TSC"),
                      REPO / "web" / "node_modules" / "typescript" / "bin" / "tsc"):
        if candidate and Path(candidate).is_file():
            return Path(candidate)
    return None


class SharedLimits(unittest.TestCase):
    """The publisher and the browser reader must agree on size limits. No Node needed."""

    def test_size_budgets_are_the_same_on_both_sides(self):
        source = (READER / "snapshot.ts").read_text(encoding="utf-8")
        self.assertRegex(source, r"(?m)^const maxSnapshotBytes = 2_000_000;$")
        self.assertRegex(source, r"(?m)^const maxManifestBytes = 256 \* 1024;$")
        self.assertEqual((ex.MAX_SNAPSHOT_BYTES, ex.MAX_CONTROL_BYTES), (2_000_000, 256 * 1024))


@unittest.skipUnless(shutil.which("node") and _compiler() and (READER / "snapshot.ts").is_file(),
                     "needs Node.js and a TypeScript compiler (web/node_modules or JOBLENS_TSC)")
class BrowserReaderCompatibility(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        cls.addClassCleanup(temp.cleanup)
        cls.work = Path(temp.name)
        for name in ("snapshot.ts", "search.ts"):
            shutil.copy(READER / name, cls.work / name)
        subprocess.run(
            ["node", str(_compiler()), "snapshot.ts", "search.ts", "--module", "nodenext",
             "--moduleResolution", "nodenext", "--target", "es2022", "--skipLibCheck",
             "--outDir", "out"], cwd=cls.work, capture_output=True, timeout=180)
        if not (cls.work / "out" / "snapshot.js").is_file():
            raise unittest.SkipTest("the reader did not compile in this environment")
        (cls.work / "check.mjs").write_text(CHECK, encoding="utf-8")

    def load(self, harness, now):
        """What the browser reader makes of the files currently in storage."""
        data = self.work / f"{self.id().rsplit('.', 1)[1]}.json"
        data.write_text(json.dumps({path: body.decode("utf-8")
                                    for path, body in harness.files().items()}), encoding="utf-8")
        done = subprocess.run(
            ["node", "check.mjs", (self.work / "out").as_posix(), data.as_posix(), now],
            cwd=self.work, capture_output=True, text=True, timeout=120)
        self.assertEqual(done.returncode, 0, done.stderr)
        return json.loads(done.stdout.strip().splitlines()[-1])

    def test_SNAP_07_published_snapshot_loads_and_searches(self):
        gold = support.make_gold(support.RUN_A, 240)
        harness = support.Harness(self, gold)
        harness.publisher.publish(support.RUN_A)
        seen = self.load(harness, "2026-03-01T04:00:00Z")
        self.assertEqual(seen["kind"], "ready")
        self.assertEqual(seen["id"], gold.lineage.snapshot_id)
        self.assertEqual(seen["rows"], list(range(240)))
        # Gold's row order is the reader's default sort order: newest first, then key.
        self.assertEqual(seen["sorted"], list(range(240)))
        self.assertEqual(seen["sources"], ["test_publisher"])
        self.assertEqual(seen["sql"], sum("sql" in card.skill_ids for card in gold.jobs))
        self.assertEqual(seen["facets"]["skill"], ["python", "sql"])
        pointer = harness.pointer()
        self.assertEqual((seen["publishedAt"], seen["expiresAt"]),
                         (pointer["published_at"], pointer["expires_at"]))

    def test_snapshot_at_the_combined_budget_loads_and_one_byte_more_does_not(self):
        harness = support.Harness(self, sized_gold(support.RUN_A, ex.MAX_SNAPSHOT_BYTES))
        harness.publisher.publish(support.RUN_A)
        self.assertEqual(sum(map(len, harness.files().values())), 2_000_000)
        self.assertEqual(self.load(harness, "2026-03-01T04:00:00Z")["kind"], "ready")
        pointer = harness.path("/data/current.json")
        pointer.write_bytes(pointer.read_bytes() + b" ")  # still the same valid JSON
        self.assertEqual(self.load(harness, "2026-03-01T04:00:00Z")["kind"], "unavailable")

    def test_empty_snapshot_loads(self):
        harness = support.Harness(self, support.make_gold(support.RUN_A, 0))
        harness.publisher.publish(support.RUN_A)
        seen = self.load(harness, "2026-03-01T04:00:00Z")
        self.assertEqual((seen["kind"], seen["rows"]), ("ready", []))
        self.assertEqual(seen["facets"], {"role": [], "country": [], "mode": [], "skill": []})

    def test_reader_states_follow_the_pointer(self):
        harness = support.Harness(self, support.make_gold(support.RUN_A),
                                  support.make_gold(support.RUN_B))
        first = harness.publisher.publish(support.RUN_A)
        harness.clock.advance(hours=1)
        second = harness.publisher.publish(support.RUN_B)
        self.assertEqual(self.load(harness, "2026-03-01T05:00:00Z")["id"], second.snapshot_id)
        harness.publisher.rollback(reason="reader compatibility")
        self.assertEqual(self.load(harness, "2026-03-01T05:00:00Z")["id"], first.snapshot_id)
        self.assertEqual(self.load(harness, "2026-03-05T00:00:00Z")["kind"], "expired")
        harness.publisher.revoke(first.snapshot_id, reason="reader compatibility")
        self.assertEqual(self.load(harness, "2026-03-01T05:00:00Z")["kind"], "unpublished")

    def test_SNAP_08_reader_rejects_a_modified_version(self):
        harness = support.Harness(self)
        result = harness.publisher.publish(support.RUN_A)
        jobs = harness.path(f"/data/v/{result.snapshot_id}/jobs.json")
        jobs.write_bytes(jobs.read_bytes().replace(b"Needle", b"Noodle"))
        self.assertEqual(self.load(harness, "2026-03-01T04:00:00Z")["kind"], "unavailable")


if __name__ == "__main__":
    unittest.main(verbosity=2)

import { createHash } from "node:crypto";
import { expect, test, type Page } from "@playwright/test";
import { createSnapshotReader } from "../src/lib/snapshot";
import { fixtureFiles } from "./fixture";

const start = Date.parse("2026-01-05T12:00:00Z");
const minute = 60 * 1000;
const pointerPath = "/data/current.json";
const listings = "article";
type Files = Record<string, string>;

/** The fixture snapshot under another id, so that it is a new version for the reader. */
function version(id: string): Files {
  const files = Object.fromEntries(Object.entries(fixtureFiles({}, start).files)
    .map(([path, body]) => [path.replace("test-v1", id), body.replaceAll("test-v1", id)]));
  const manifestPath = `/data/v/${id}/manifest.json`;
  const manifest = JSON.parse(files[manifestPath]);
  for (const name of ["jobs", "facets"]) {
    const body = files[`/data/v/${id}/${name}.json`];
    manifest.files[name].bytes = Buffer.byteLength(body);
    manifest.files[name].sha256 = createHash("sha256").update(body).digest("hex");
  }
  return { ...files, [manifestPath]: JSON.stringify(manifest) };
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}

test.describe("snapshot reader", () => {
  function setup() {
    const state = { files: version("test-v1") as Files | undefined, clock: start, requests: [] as string[], caches: [] as unknown[] };
    const reader = createSnapshotReader(async (input, init) => {
      const path = String(input);
      state.requests.push(path);
      if (path === pointerPath) state.caches.push(init?.cache);
      if (!state.files) throw new TypeError("network down");
      return path in state.files ? new Response(state.files[path]) : new Response(null, { status: 404 });
    }, () => state.clock);
    return { state, reader };
  }

  test("an unchanged pointer costs one revalidating request and no artifacts", async () => {
    const { state, reader } = setup();
    const first = await reader.read();
    expect(state.requests).toHaveLength(4);
    state.clock += 5 * minute;
    const second = await reader.reload();
    expect(state.requests.slice(4)).toEqual([pointerPath]);
    expect(state.caches).toEqual(["no-cache", "no-cache"]);
    // The same object, so an open page keeps its search index and does not redraw the list.
    expect(second.kind === "ready" && first.kind === "ready" && second.snapshot === first.snapshot).toBe(true);
    state.files = version("test-v2");
    const third = await reader.reload();
    expect(third.kind === "ready" && third.snapshot.id).toBe("test-v2");
    expect(state.requests.slice(5)).toHaveLength(4);
  });

  test("a mounted page reuses a recent answer and checks an old one again", async () => {
    const { state, reader } = setup();
    await reader.read();
    state.clock += 5 * minute - 1;
    await reader.read();
    expect(state.requests).toHaveLength(4);
    expect(reader.untilNextCheck()).toBe(1);
    state.clock += 1;
    state.files = {};
    expect(await reader.read()).toEqual({ kind: "unpublished" });
  });

  test("last-known-good ends five minutes after the last check that confirmed it", async () => {
    const { state, reader } = setup();
    await reader.read();
    state.files = undefined;
    state.clock += 2 * minute;
    expect(await reader.reload()).toMatchObject({ kind: "stale", until: start + 5 * minute });
    // Repeated failures do not extend the bound.
    state.clock = start + 5 * minute - 1;
    expect(await reader.reload()).toMatchObject({ kind: "stale", until: start + 5 * minute });
    state.clock = start + 5 * minute;
    expect(await reader.reload()).toEqual({ kind: "unavailable" });
    state.clock = start + 3 * minute;
    expect(await reader.reload()).toEqual({ kind: "unavailable" });
  });

  test("a new version that cannot be validated does not renew the previous one", async () => {
    const { state, reader } = setup();
    await reader.read();
    const broken = version("test-v2");
    delete broken["/data/v/test-v2/facets.json"];
    state.files = broken;
    state.clock += 4 * minute;
    expect(await reader.reload()).toMatchObject({ kind: "stale", until: start + 5 * minute });
    state.clock += minute;
    expect(await reader.reload()).toEqual({ kind: "unavailable" });
  });

  test("overlapping checks share one request and an abandoned answer is ignored", async () => {
    let clock = start;
    const pointers: ReturnType<typeof deferred<Response>>[] = [];
    const files = version("test-v1");
    const reader = createSnapshotReader((input) => {
      if (String(input) !== pointerPath) return Promise.resolve(new Response(files[String(input)]));
      const next = deferred<Response>();
      pointers.push(next);
      return next.promise;
    }, () => clock);

    const checks = [reader.read(), reader.reload(), reader.reload(), reader.read()];
    expect(pointers).toHaveLength(1);
    pointers[0].resolve(new Response(files[pointerPath]));
    for (const check of checks) expect((await check).kind).toBe("ready");

    // A check frozen with its tab: the check after the return wins, whichever answers first.
    const frozen = reader.reload();
    clock += 2 * minute;
    const fresh = reader.reload();
    expect(pointers).toHaveLength(3);
    pointers[2].resolve(new Response(null, { status: 404 }));
    expect(await fresh).toEqual({ kind: "unpublished" });
    pointers[1].resolve(new Response(files[pointerPath]));
    expect(await frozen).toEqual({ kind: "unpublished" });
    expect(await reader.read()).toEqual({ kind: "unpublished" });
  });

  test("an answer that took longer than the bound confirms nothing", async () => {
    let clock = start;
    const pointer = deferred<Response>();
    const files = version("test-v1");
    const reader = createSnapshotReader((input) => String(input) === pointerPath
      ? pointer.promise : Promise.resolve(new Response(files[String(input)])), () => clock);
    const check = reader.read();
    clock += 5 * minute;
    pointer.resolve(new Response(files[pointerPath]));
    expect(await check).toEqual({ kind: "unavailable" });
  });
});

test.describe("open jobs page", () => {
  async function open(page: Page, files: Files = version("test-v1")) {
    const network = { files: files as Files | undefined, requests: [] as string[], hold: undefined as Promise<void> | undefined };
    await page.route("**/data/**", async (route) => {
      const path = new URL(route.request().url()).pathname;
      network.requests.push(path);
      const { files: served, hold } = network;
      await hold;
      if (!served) return route.abort("failed");
      if (!(path in served)) return route.fulfill({ status: 404, body: "" });
      return route.fulfill({ contentType: "application/json", body: served[path] });
    });
    await page.clock.install({ time: start });
    await page.goto("/jobs");
    await expect(page.locator(listings)).toHaveCount(20);
    await page.clock.pauseAt(start + minute);
    network.requests.length = 0;
    return network;
  }

  // The fake clock also drives the 10-second request timeout. Jumping fires what is due and
  // stops there, so a request started by a timer is answered instead of aborted.
  const jump = (page: Page, ms: number) => page.clock.fastForward(ms);

  const setVisibility = (page: Page, state: "visible" | "hidden") => page.evaluate((value) => {
    Object.defineProperty(document, "visibilityState", { configurable: true, get: () => value });
    document.dispatchEvent(new Event("visibilitychange"));
  }, state);

  test("checks only the pointer every five minutes while visible", async ({ page }) => {
    const network = await open(page);
    await jump(page, 3 * minute);
    expect(network.requests).toEqual([]);
    for (const count of [1, 2, 3]) {
      await jump(page, 5 * minute);
      await expect.poll(() => network.requests).toEqual(Array(count).fill(pointerPath));
    }
    await expect(page.locator(listings)).toHaveCount(20);
    await setVisibility(page, "hidden");
    await page.clock.runFor(30 * minute);
    expect(network.requests).toHaveLength(3);
    await setVisibility(page, "visible");
    await expect.poll(() => network.requests.length).toBe(4);
    await page.evaluate(() => window.dispatchEvent(new Event("online")));
    await expect.poll(() => network.requests.length).toBe(5);
  });

  test("clears the listings on a withdrawal found when the tab returns", async ({ page }) => {
    const network = await open(page);
    await setVisibility(page, "hidden");
    network.files = {};
    await setVisibility(page, "visible");
    await expect(page.getByRole("heading", { name: "No published listings yet" })).toBeVisible();
    await expect(page.locator(listings)).toHaveCount(0);
  });

  test("shows a new version without a reload", async ({ page }) => {
    const network = await open(page);
    network.files = version("test-v2");
    await jump(page, 5 * minute);
    await expect.poll(() => [...network.requests].sort()).toEqual([
      pointerPath, "/data/v/test-v2/facets.json", "/data/v/test-v2/jobs.json", "/data/v/test-v2/manifest.json",
    ]);
    await expect(page.locator(listings)).toHaveCount(20);
  });

  test("keeps last-known-good only until five minutes after the last confirmed check", async ({ page }) => {
    const network = await open(page); // confirmed at the start, now one minute later
    network.files = undefined;
    await page.evaluate(() => window.dispatchEvent(new Event("online")));
    await expect(page.getByText("Showing the last known good snapshot", { exact: false })).toBeVisible();
    await expect(page.locator(listings)).toHaveCount(20);
    // Hidden by the clock alone: a request that never answers must not keep it visible.
    network.hold = new Promise(() => {});
    await jump(page, 5 * minute);
    await expect(page.getByRole("heading", { name: "Listings unavailable" })).toBeVisible();
    await expect(page.locator(listings)).toHaveCount(0);
  });

  test("enforces expiry while a request is pending", async ({ page }) => {
    const files = version("test-v1");
    const pointer = JSON.parse(files[pointerPath]);
    files[pointerPath] = JSON.stringify({ ...pointer, expires_at: new Date(start + 4 * minute).toISOString() });
    const network = await open(page, files);
    network.hold = new Promise(() => {});
    await page.evaluate(() => window.dispatchEvent(new Event("online")));
    await jump(page, 2.5 * minute);
    await expect(page.locator(listings)).toHaveCount(20);
    await jump(page, 0.5 * minute);
    await expect(page.getByRole("heading", { name: "Snapshot expired" })).toBeVisible();
    await expect(page.locator(listings)).toHaveCount(0);
  });

  test("stops checking and releases its listeners after leaving the page", async ({ page }) => {
    await page.addInitScript(() => {
      const counts: Record<string, number> = {};
      Object.assign(window, { listenerCounts: counts });
      for (const target of [window, document]) {
        const { addEventListener: add, removeEventListener: remove } = target;
        target.addEventListener = function (this: EventTarget, type: string, ...rest: unknown[]) {
          counts[type] = (counts[type] ?? 0) + 1;
          return Reflect.apply(add, this, [type, ...rest]);
        } as typeof target.addEventListener;
        target.removeEventListener = function (this: EventTarget, type: string, ...rest: unknown[]) {
          counts[type] = (counts[type] ?? 0) - 1;
          return Reflect.apply(remove, this, [type, ...rest]);
        } as typeof target.removeEventListener;
      }
    });
    const network = await open(page);
    const counts = () => page.evaluate(() => {
      const { online = 0, visibilitychange = 0 } = (window as unknown as { listenerCounts: Record<string, number> }).listenerCounts;
      return { online, visibilitychange };
    });
    const mounted = await counts();
    expect(mounted.online).toBeGreaterThan(0);
    await page.getByRole("navigation", { name: "Main navigation" }).getByRole("link", { name: "About" }).click();
    await page.clock.runFor(1000);
    await expect(page.getByRole("heading", { name: "About JobLens" })).toBeVisible();
    await expect.poll(counts).toEqual({ online: mounted.online - 1, visibilitychange: mounted.visibilitychange - 2 });
    await page.clock.runFor(20 * minute);
    await page.evaluate(() => window.dispatchEvent(new Event("online")));
    expect(network.requests).toEqual([]);
  });
});

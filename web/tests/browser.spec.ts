import { expect, test } from "@playwright/test";
import { interceptSnapshot } from "./fixture";

test("production preview serves the four pages without demo listings", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "Which data job fits your skills?" })).toBeVisible();
  const nav = page.getByRole("navigation", { name: "Main navigation" });
  await nav.getByRole("link", { name: "How It Works" }).click();
  await expect(page.getByRole("heading", { name: "How it works", exact: true })).toBeVisible();
  await nav.getByRole("link", { name: "About" }).click();
  await expect(page.getByRole("heading", { name: "About JobLens" })).toBeVisible();
  await nav.getByRole("link", { name: "Jobs", exact: true }).click();
  await expect(page.getByRole("heading", { name: "No published listings yet" })).toBeVisible();
  await expect(page.locator("article")).toHaveCount(0);
});

test("keyboard search carries role and country both ways on mobile", async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 640 });
  await page.goto("/");
  const role = page.getByLabel("Role", { exact: true });
  const country = page.getByLabel("Country", { exact: true });
  await expect(role).toBeVisible();
  const submit = page.getByRole("button", { name: "Explore jobs" });
  await expect(submit).toBeInViewport({ ratio: 1 });
  for (const control of [role, country, submit]) {
    expect((await control.boundingBox())?.height).toBeGreaterThanOrEqual(44);
  }
  await page.keyboard.press("Tab");
  await expect(page.getByRole("link", { name: "Skip to content" })).toBeFocused();
  await page.keyboard.press("Enter");
  await page.keyboard.press("Tab");
  await expect(role).toBeFocused();
  await page.keyboard.press("End");
  await expect(role).toHaveValue("data_engineer");
  await page.keyboard.press("Tab");
  await expect(country).toBeFocused();
  await page.keyboard.press("End");
  await expect(country).toHaveValue("GB");
  await page.keyboard.press("Tab");
  await expect(submit).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/jobs\?role=data_engineer&country=GB$/);
  await expect(page.getByRole("heading", { name: "No published listings yet" })).toBeInViewport();
  const filters = page.getByLabel("Search filters");
  await expect(filters.locator("details")).not.toHaveAttribute("open");
  await filters.getByText("Filters (2)").click();
  await expect(page.getByRole("checkbox", { name: "Data Engineer" })).toBeChecked();
  await expect(page.getByRole("checkbox", { name: "United Kingdom" })).toBeChecked();
  await page.getByRole("link", { name: "Home", exact: true }).click();
  await expect(role).toHaveValue("data_engineer");
  await expect(country).toHaveValue("GB");
});

test("phone filters stay open while editing and keep selections when collapsed", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await interceptSnapshot(page);
  await page.goto("/jobs?country=GB");
  const summary = page.locator("summary");
  await expect(page.locator("article").first()).toBeInViewport();
  await summary.click();
  const python = page.getByRole("checkbox", { name: "Python" });
  await python.check();
  await expect(summary).toHaveText("Filters (2)");
  await expect(python).toBeVisible();
  await summary.click();
  await expect(page.locator("article")).toHaveCount(8);
  await summary.click();
  await expect(python).toBeChecked();
  await page.getByRole("button", { name: "Clear all" }).click();
  await expect(summary).toHaveText("Filters");
  await expect(page.locator("article")).toHaveCount(20);
});

test("filter, sort and pagination make zero network requests after the snapshot loads", async ({ page }) => {
  const snapshotRequests = await interceptSnapshot(page);
  const duringInteraction: string[] = [];
  await page.goto("/jobs");
  await expect(page.locator("article")).toHaveCount(20);
  expect(snapshotRequests.sort()).toEqual([
    "/data/current.json", "/data/v/test-v1/facets.json", "/data/v/test-v1/jobs.json", "/data/v/test-v1/manifest.json",
  ]);
  await expect(page.getByRole("link", { name: "View original listing for Fixture Engineer 1", exact: true })).toHaveAttribute("href", "https://publisher.example/listing/1?tracking=approved");
  const labels = await page.locator("article .source-link").all();
  expect(labels).toHaveLength(20);
  for (const label of labels) {  // Adzuna requires a linked label of at least 116 x 23 pixels on every advert
    await expect(label).toHaveAttribute("href", "https://publisher.example");
    const box = await label.boundingBox();
    expect(box!.width).toBeGreaterThanOrEqual(116);
    expect(box!.height).toBeGreaterThanOrEqual(23);
  }
  await expect(page.locator("body")).not.toContainText("FIXTURE_PRIVATE");
  page.on("request", (request) => duringInteraction.push(request.url()));

  await page.getByRole("button", { name: "Next" }).click();
  await expect(page.locator("article")).toHaveCount(4);
  await expect(page).toHaveURL(/page=2$/);
  await page.getByLabel("Sort by").selectOption("oldest");
  await expect(page).toHaveURL(/sort=oldest$/);
  await expect(page.locator("article")).toHaveCount(20);

  const country = page.getByRole("checkbox", { name: "Netherlands" });
  for (let index = 0; index < 10; index += 1) {
    await country.click();
    await expect(country).toBeChecked();
    await expect(page.locator("article")).toHaveCount(8);
    await country.click();
    await expect(country).not.toBeChecked();
    await expect(page.locator("article")).toHaveCount(20);
  }
  await country.check();
  await expect(page).toHaveURL(/country=NL&sort=oldest$/);
  await page.getByRole("button", { name: "Clear all" }).click();
  await expect(page).toHaveURL(/\/jobs$/);
  await page.goBack();
  await expect(country).toBeChecked();
  await page.goForward();
  await expect(country).not.toBeChecked();
  expect(duringInteraction).toEqual([]);
});

test("stale data is labeled and an unknown saved filter can be cleared", async ({ page }) => {
  await interceptSnapshot(page, { ageDays: 1.5 });
  await page.goto("/jobs?country=ZZ");
  await expect(page.getByText("This snapshot is stale.", { exact: false })).toBeVisible();
  await expect(page.getByText("Some selected filters are unavailable", { exact: false })).toBeVisible();
  await expect(page.getByRole("heading", { name: "No matches" })).toBeVisible();
  await page.getByRole("button", { name: "Clear all" }).click();
  await expect(page.locator("article")).toHaveCount(20);
});

test("expired and empty snapshots show distinct states", async ({ page }) => {
  await interceptSnapshot(page, { expired: true });
  await page.goto("/jobs");
  await expect(page.getByRole("heading", { name: "Snapshot expired" })).toBeVisible();
  await expect(page.locator("article")).toHaveCount(0);
  await interceptSnapshot(page, { empty: true });
  await page.getByRole("button", { name: "Try again" }).click();
  await expect(page.getByRole("heading", { name: "No published listings", exact: true })).toBeVisible();
});

test("unavailable snapshot can be retried without exposing validation errors", async ({ page }) => {
  await interceptSnapshot(page, { invalid: "checksum" });
  await page.goto("/jobs");
  await expect(page.getByRole("heading", { name: "Listings unavailable" })).toBeVisible();
  await expect(page.locator("article")).toHaveCount(0);
  await interceptSnapshot(page);
  await page.getByRole("button", { name: "Try again" }).click();
  await expect(page.locator("article")).toHaveCount(20);
});

for (const width of [320, 360, 768, 1440]) {
  test(`home and jobs fit a ${width}px viewport`, async ({ page }) => {
    await page.setViewportSize({ width, height: 850 });
    await interceptSnapshot(page);
    for (const [route, heading] of [["/", "Which data job fits your skills?"], ["/jobs", "Explore data jobs"]]) {
      await page.goto(route);
      await expect(page.getByRole("heading", { name: heading, exact: true })).toBeVisible();
      if (route === "/jobs") await expect(page.locator("article")).toHaveCount(20);
      expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(width);
    }
  });
}

import { execFileSync, spawnSync } from "node:child_process";
import { expect, test } from "@playwright/test";
import { contactHref, releaseProblems, site } from "../src/lib/site";

const complete = { ...site, country: "Testland", contact: "hello@example.org", heroImageOrigin: "Test" };

test("a release needs country, contact, image origin and no data folder", () => {
  expect(releaseProblems(complete, false)).toEqual([]);
  for (const change of [{ country: " " }, { contact: "" }, { contact: "hello" }, { contact: "http://example.org" }, { heroImageOrigin: "" }]) {
    expect(releaseProblems({ ...complete, ...change }, false)).toHaveLength(1);
  }
  expect(releaseProblems(complete, true)).toHaveLength(1);
});

// Loads next.config.ts as a build does, without building.
function loadConfig(environment: string) {
  const script = `require("next/dist/server/config").default("phase-production-build", process.cwd())
    .then(() => process.exit(0), (error) => { console.error(error.message); process.exit(1); })`;
  const result = spawnSync(process.execPath, ["-e", script], {
    encoding: "utf8", env: { ...process.env, VERCEL_ENV: environment, SITE_CONTACT: "" },
  });
  return { stopped: result.status !== 0, output: result.stdout + result.stderr };
}

test("a production build stops while a detail is missing, a preview build does not", () => {
  const production = loadConfig("production");
  expect(production.stopped).toBe(true);
  expect(production.output).toContain("Not ready for a public release");
  expect(production.output).toContain("SITE_CONTACT");
  expect(loadConfig("preview").stopped).toBe(false);
});

test("contact accepts a mail address or an HTTPS page only", () => {
  expect(contactHref("hello@example.org")).toBe("mailto:hello@example.org");
  expect(contactHref("https://example.org/contact")).toBe("https://example.org/contact");
  for (const value of ["javascript:alert(1)", "http://example.org", "a b@example.org", ""]) expect(contactHref(value)).toBeUndefined();
});

test("the owner's facts are recorded; only the contact stays outside Git", () => {
  expect(releaseProblems({ ...site, contact: "" }, false)).toEqual(["SITE_CONTACT is not a mail address or HTTPS page"]);
});

test("no snapshot is committed to the public repository", () => {
  expect(execFileSync("git", ["ls-files", "public/data"], { encoding: "utf8" })).toBe("");
});

test("every page links to the privacy notice and the home page identifies the demo", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByText("Demo preview: sample listings only. No real vacancies are published.")).toBeVisible();
  for (const path of ["/", "/jobs", "/how-it-works", "/about"]) {
    await page.goto(path);
    await expect(page.getByRole("contentinfo").getByRole("link", { name: "Privacy" })).toHaveAttribute("href", "/privacy");
  }
  await page.getByRole("contentinfo").getByRole("link", { name: "Privacy" }).click();
  await expect(page.getByRole("heading", { level: 1, name: "Privacy" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Your rights" })).toBeVisible();
  // The tested build may have been made with or without the details of the operator.
  const contact = page.locator(".contact-link");
  if (site.contact) {
    await expect(contact).toHaveText(site.contact);
    await expect(contact).toHaveAttribute("href", contactHref(site.contact)!);
  } else {
    await expect(page.getByText("This preview must not be published.")).toBeVisible();
  }
  if (site.country) await expect(page.getByText(`based in ${site.country}`)).toBeVisible();
  await page.setViewportSize({ width: 320, height: 640 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
});

test("pages carry the security headers and a missing snapshot answers 404", async ({ request }) => {
  for (const path of ["/", "/jobs", "/privacy"]) {
    const headers = (await request.get(path)).headers();
    expect(headers["x-content-type-options"]).toBe("nosniff");
    expect(headers["referrer-policy"]).toBe("strict-origin");
    expect(headers["content-security-policy"]).toBe("frame-ancestors 'none'");
    expect(headers["x-powered-by"]).toBeUndefined();
  }
  expect((await request.get("/data/current.json", { maxRedirects: 0 })).status()).toBe(404);
});

test("no page sets cookies, stores data or contacts another host", async ({ page, context }) => {
  const foreign: string[] = [];
  page.on("request", (request) => {
    const { protocol, hostname } = new URL(request.url());
    if (protocol.startsWith("http") && hostname !== "127.0.0.1") foreign.push(hostname);
  });
  for (const path of ["/", "/jobs", "/how-it-works", "/about", "/privacy"]) {
    await page.goto(path, { waitUntil: "networkidle" });
    expect(await page.evaluate(() => localStorage.length + sessionStorage.length)).toBe(0);
  }
  expect(foreign).toEqual([]);
  expect(await context.cookies()).toEqual([]);
});

for (const colorScheme of ["light", "dark"] as const) {
  test(`an unknown address shows our own page in ${colorScheme} mode`, async ({ page }) => {
    await page.emulateMedia({ colorScheme });
    await page.setViewportSize({ width: 320, height: 640 });
    const response = await page.goto("/lander");
    expect(response?.status()).toBe(404);
    await expect(page.getByRole("heading", { level: 1, name: "Page not found" })).toBeVisible();
    await expect(page).toHaveTitle("Page not found | JobLens");
    await expect(page.locator('meta[name="robots"][content="noindex"]').first()).toBeAttached();
    const colors = () => page.evaluate(() => {
      const { backgroundColor, color } = getComputedStyle(document.body);
      return [backgroundColor, color];
    });
    const errorPage = await colors();
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
    await page.getByRole("link", { name: "See jobs" }).click();
    await expect(page.getByRole("heading", { name: "No published listings yet" })).toBeVisible();
    expect(errorPage).toEqual(await colors());
    await page.goto("/lander");
    await page.getByRole("link", { name: "Go to Home" }).click();
    await expect(page.getByRole("heading", { name: "Which data job fits your skills?" })).toBeVisible();
  });
}

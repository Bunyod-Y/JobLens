import { expect, test } from "@playwright/test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { Workflow } from "../src/components/how-it-works/workflow";
import {
  connections, layout, particleCount, sourceGroups, sources, stages,
} from "../src/components/how-it-works/workflow.config";

const url = "/how-it-works";

for (const count of [1, 2, 3, 5, 10, 20]) {
  test(`groups and renders ${count} configured sources without shrinking labels`, async ({ page }) => {
    const enabled = Array.from({ length: count }, (_, i) => ({
      ...sources[i % sources.length], id: "source-" + i, name: "Example feed " + i,
    }));
    const config = [...enabled, { ...sources[0], id: "excluded", enabled: false }];
    const groups = sourceGroups(config);
    expect(groups).toHaveLength(Math.ceil(count / 3));
    expect(groups.flat()).toEqual(enabled);
    const markup = renderToStaticMarkup(createElement(Workflow, { config }));
    expect(markup.includes("Next sources")).toBe(count > 3);
    expect(markup).not.toContain("excluded");

    await page.goto(url);
    // Render every visible batch with the production styles, without a test-only URL or API.
    const batches = groups.map(group => renderToStaticMarkup(createElement(Workflow, { config: group })));
    await page.evaluate(html => { document.querySelector("main")!.innerHTML = html; }, batches.join(""));
    const buttons = page.locator(".jl-source");
    await expect(buttons).toHaveCount(count);
    expect(await buttons.locator("strong").allTextContents()).toEqual(enabled.map(s => s.name));
    for (const width of [320, 768, 1440]) {
      await page.setViewportSize({ width, height: 800 });
      expect(await buttons.evaluateAll(nodes => nodes.every(node => {
        const box = node.getBoundingClientRect();
        const label = node.querySelector("strong")!;
        return box.x >= 0 && box.right <= innerWidth && node.scrollWidth <= node.clientWidth
          && parseFloat(getComputedStyle(label).fontSize) >= 13;
      }))).toBe(true);
    }
    for (const group of groups) {
      const links = connections(group);
      expect(links.filter(link => link.to === "intake").map(link => link.from)).toEqual(group.map(s => s.id));
      const counts = links.map(link => particleCount(link, links.length, false));
      expect(Math.min(...counts)).toBeGreaterThanOrEqual(2);
      expect(counts.reduce((a, b) => a + b)).toBeLessThanOrEqual(layout.maxParticles);
    }
  });
}

test("connections follow stage configuration and skip disabled sources", () => {
  const layers = [stages[0], { ...stages[1], id: "extra" }, ...stages.slice(1)];
  const [group] = sourceGroups([{ ...sources[0], enabled: false }, sources[2]]);
  expect(connections(group, layers).map(link => link.from + "-" + link.to)).toEqual([
    "future-intake", "intake-bronze", "bronze-extra", "extra-silver", "silver-gold", "gold-snapshot", "snapshot-dashboard",
  ]);
});

for (const width of [320, 375, 390, 768, 1024, 1440]) {
  test(`routes all streams without clipping or bypassing stages at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 844 });
    await page.goto(url);
    const streams = page.locator("[data-stream]");
    await expect(streams).toHaveCount(8);
    await page.evaluate(() => document.fonts.ready);
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(width);
    const data = await streams.evaluateAll(elements => elements.map(element => {
      const path = element.querySelector("path")!;
      const length = path.getTotalLength();
      const box = element.closest("svg")!.getBoundingClientRect();
      const [from, to] = element.getAttribute("data-stream")!.split("-");
      const ports = (key: string) => document.querySelector(`[data-port="${key}"]`)!.getBoundingClientRect();
      const start = path.getPointAtLength(0);
      const end = path.getPointAtLength(length);
      const engine = ports("engine");
      const wide = box.width >= 980;
      const phone = box.width < 610;
      const atIntake = (p: DOMPoint) => wide ? Math.abs(p.x + box.x - engine.x) < 1
        : Math.abs(p.y + box.y - engine.y) < 1;
      const atPort = (key: string, point: DOMPoint) => {
        if (key === "intake") return atIntake(point);
        const rect = ports(key);
        return point.x + box.x >= rect.x - 1 && point.x + box.x <= rect.right + 1
          && point.y + box.y >= rect.y - 1 && point.y + box.y <= rect.bottom + 1;
      };
      return {
        from, to, length,
        start: atPort(from, start), end: atPort(to, end),
        delays: Array.from(element.querySelectorAll(".jl-particle"), node => getComputedStyle(node).animationDelay),
        direction: phone ? end.y - start.y : end.x - start.x,
      };
    }));
    expect(data.map(d => d.from + "-" + d.to)).toEqual([
      "apis-intake", "feeds-intake", "future-intake", "intake-bronze", "bronze-silver",
      "silver-gold", "gold-snapshot", "snapshot-dashboard",
    ]);
    for (const stream of data) {
      expect(stream.start && stream.end, stream.from).toBe(true);
      expect(stream.length).toBeGreaterThan(15);
      expect(stream.delays.length).toBeGreaterThanOrEqual(2);
      expect(new Set(stream.delays).size).toBe(stream.delays.length);
      if (["bronze", "silver"].includes(stream.from)) expect(stream.direction).toBeGreaterThan(20);
    }
    const particles = page.locator(".jl-particle");
    expect(await particles.count()).toBeLessThanOrEqual(layout.maxParticles);
    const positions = () => streams.evaluateAll(nodes => nodes.map(n => getComputedStyle(n.querySelector(".jl-particle")!).offsetDistance));
    const initial = await positions();
    await expect.poll(async () => (await positions()).every((value, i) => value !== initial[i])).toBe(true);
    expect(await page.locator("[data-part]").evaluateAll(nodes => nodes.every(node => {
      const rect = node.getBoundingClientRect();
      return rect.left >= 0 && rect.right <= innerWidth && rect.height >= 44;
    }))).toBe(true);
  });
}

test("exposes status, keyboard details and mouse previews without external data", async ({ page }) => {
  const requests: string[] = [];
  page.on("request", request => {
    const target = new URL(request.url());
    if (target.hostname !== "127.0.0.1" || target.pathname.startsWith("/data/")) requests.push(request.url());
  });
  await page.goto(url);
  const canvas = page.getByRole("region", { name: "JobLens target architecture" });
  await expect(canvas).toHaveAttribute("data-playing", "true");
  await expect(canvas.getByText("Illustrative data")).toBeVisible();
  await expect(canvas.locator('[data-status="Active"]')).toHaveCount(0);
  await expect(canvas.locator('[data-status="In validation"]')).toHaveCount(2);
  for (const part of ["gold", "jobs", "snapshot", "feeds", "future"]) {
    await expect(canvas.locator(`[data-part="${part}"]`)).toHaveAttribute("data-status", "Planned");
  }
  await canvas.getByRole("button", { name: "Pause animation" }).focus();
  const parts = canvas.locator("[data-part]");
  await expect(parts).toHaveCount(13);
  for (const button of await parts.all()) {
    await page.keyboard.press("Tab");
    await expect(button).toBeFocused();
    await expect(button).toHaveCSS("outline-style", "solid");
    await page.keyboard.press("Enter");
    await expect(button).toHaveAttribute("aria-pressed", "true");
    await expect(canvas.locator("[aria-live] p")).not.toBeEmpty();
    await page.keyboard.press("Escape");
    await expect(button).toHaveAttribute("aria-pressed", "false");
  }
  await canvas.getByRole("button", { name: /Silver/ }).hover();
  await expect(canvas.locator("[aria-live]")).toContainText("SCD Type 2");
  expect(requests).toEqual([]);
});

test("details leave the hovered platform control visible in a short window", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 800 });
  await page.goto(url);
  await expect(page.locator(".jl-workflow")).toHaveAttribute("data-playing", "true");
  const button = page.locator('[data-part="catalog"]');
  const rect = (await button.boundingBox())!;
  await page.mouse.move(rect.x + rect.width / 2, rect.y + rect.height / 2);
  await expect(page.locator(".jl-details")).toContainText("Unity Catalog");
  const details = (await page.locator(".jl-details").boundingBox())!;
  expect(details.y + details.height).toBeLessThan(rect.y);
  expect(await button.evaluate(el => el.matches(":hover"))).toBe(true);
});

test("phone tap opens and dismisses the explanation", async ({ browser }) => {
  const page = await browser.newPage({ hasTouch: true, viewport: { width: 375, height: 812 } });
  await page.goto(url);
  await page.getByRole("button", { name: "Bronze, In validation" }).tap();
  await expect(page.locator(".jl-details [aria-live]")).toBeInViewport();
  await expect(page.locator(".jl-details [aria-live]")).toContainText("source ID");
  await page.getByRole("button", { name: "Close details" }).tap();
  await expect(page.locator(".jl-details [aria-live]")).toContainText("Explore");
  await page.close();
});

test("reduced motion preserves all static paths and explanations", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.goto(url);
  await expect(page.getByRole("button", { name: "Reduced motion" })).toBeDisabled();
  await expect(page.locator("[data-stream]")).toHaveCount(8);
  expect(await page.locator(".jl-workflow").evaluate(el => el.getAnimations({ subtree: true }).length)).toEqual(0);
  await page.getByRole("button", { name: /Lakeflow/ }).click();
  await expect(page.locator(".jl-details [aria-live]")).toContainText("schedule");
  await page.emulateMedia({ reducedMotion: "no-preference" });
  await expect(page.locator(".jl-workflow")).toHaveAttribute("data-playing", "true");
});

test("viewport, hidden tab and manual pause independently gate all animation", async ({ page }) => {
  await page.setViewportSize({ width: 1200, height: 175 });
  await page.goto(url);
  const workflow = page.locator(".jl-workflow");
  const active = (running: boolean) => expect(workflow).toHaveAttribute("data-playing", String(running));
  await active(false);
  await workflow.scrollIntoViewIfNeeded();
  await active(true);
  const hidden = (value: boolean) => page.evaluate(hidden => {
    Object.defineProperty(document, "hidden", { configurable: true, value: hidden });
    document.dispatchEvent(new Event("visibilitychange"));
  }, value);
  await hidden(true);
  await active(false);
  await hidden(false);
  await active(true);
  await page.getByRole("button", { name: "Pause animation" }).click();
  await active(false);
  await hidden(true);
  await hidden(false);
  await active(false);
  expect(await workflow.evaluate(node => node.getAnimations({ subtree: true }).every(a => a.playState !== "running"))).toBe(true);
  await page.getByRole("button", { name: "Resume animation" }).click();
  await active(true);
  await page.evaluate(() => window.scrollTo(0, 0));
  await active(false);
});

test("route navigation releases workflow observers and visibility and motion listeners", async ({ page }) => {
  await page.addInitScript(() => {
    const observers = new Set<object>();
    const listeners = new Map<object, Set<EventListenerOrEventListenerObject>>();
    window.IntersectionObserver = class extends IntersectionObserver {
      observe(node: Element) {
        if (node.matches(".jl-canvas")) observers.add(this);
        super.observe(node);
      }
      disconnect() { observers.delete(this); super.disconnect(); }
    };
    window.ResizeObserver = class extends ResizeObserver {
      observe(node: Element, options?: ResizeObserverOptions) {
        if (node.matches(".jl-canvas")) observers.add(this);
        super.observe(node, options);
      }
      disconnect() { observers.delete(this); super.disconnect(); }
    };
    const relevant = (target: EventTarget, type: string) =>
      (target === document && type === "visibilitychange") ||
      (target instanceof MediaQueryList && target.media.includes("prefers-reduced-motion") && type === "change");
    const { addEventListener, removeEventListener } = EventTarget.prototype;
    EventTarget.prototype.addEventListener = function(type, callback, opts) {
      if (relevant(this, type) && callback) {
        if (!listeners.has(this)) listeners.set(this, new Set());
        listeners.get(this)!.add(callback);
      }
      addEventListener.call(this, type, callback, opts);
    };
    EventTarget.prototype.removeEventListener = function(type, callback, opts) {
      if (relevant(this, type) && callback) listeners.get(this)?.delete(callback);
      removeEventListener.call(this, type, callback, opts);
    };
    Object.assign(window, { workflowCounts: () => [
      observers.size, Array.from(listeners.values()).reduce((sum, set) => sum + set.size, 0),
    ] });
  });
  const counts = () => page.evaluate(() => (window as Window & typeof globalThis & { workflowCounts(): number[] }).workflowCounts());
  await page.goto("/about");
  const nav = page.getByRole("navigation");
  await expect(nav.getByRole("link", { name: "About" })).toHaveAttribute("aria-current", "page");
  const baseline = await counts();
  await nav.getByText("How It Works").click();
  await expect.poll(counts).toEqual([2, baseline[1] + 2]);
  await nav.getByText("About").click();
  await expect.poll(counts).toEqual(baseline);
});

test("the static architecture and publication boundaries survive without JavaScript", async ({ browser }) => {
  const page = await browser.newPage({ javaScriptEnabled: false });
  await page.goto(url);
  await expect(page.locator("noscript h2")).toBeVisible();
  await expect(page.locator("noscript h2")).toHaveText("From source to search");
  await expect(page.locator("noscript p").first()).toContainText("validated JSON snapshot");
  await expect(page.locator(".jl-disclosure")).toContainText("under validation");
  await expect(page.locator(".jl-layer")).toHaveCount(3);
  await page.close();
});

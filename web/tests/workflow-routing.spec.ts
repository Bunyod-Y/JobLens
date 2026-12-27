import { expect, test } from "@playwright/test";
import { layout } from "../src/components/how-it-works/workflow.config";

const widths = [1440, 320, 768, 375, 1024, 390];

// Use the rendered geometry as an independent check, including curved portions of each route.
function routingErrors() {
  const svg = document.querySelector<SVGSVGElement>(".jl-streams")!;
  const box = svg.getBoundingClientRect();
  const frame = document.querySelector(".jl-engine")!.getBoundingClientRect();
  const wide = box.width >= 980;
  const errors = new Set<string>();
  const socket = (key: string) => {
    const node = svg.querySelector<SVGCircleElement>(`[data-socket="${key}"] circle`)!;
    return { x: node.cx.baseVal.value + box.x, y: node.cy.baseVal.value + box.y };
  };
  const entry = socket("entry"), exit = socket("exit");
  if (Math.abs(wide ? entry.x - frame.left : entry.y - frame.top) > .5) errors.add("entry detached");
  if (Math.abs(wide ? exit.x - frame.right : exit.y - frame.bottom) > .5) errors.add("exit detached");
  const obstacles = Array.from(document.querySelectorAll(
    ".jl-platform,.jl-jobs,.jl-tool,.jl-layer>span:last-child,.jl-source,.jl-dashboard,.jl-snapshot,.jl-art"
  ), element => ({ rect: element.getBoundingClientRect(), label: element.closest("[data-part]")!.getAttribute("data-part")! }));

  for (const track of svg.querySelectorAll<SVGPathElement>(".jl-track")) {
    const name = track.parentElement!.dataset.stream!;
    const source = name.endsWith("-intake"), input = name.startsWith("intake-");
    const output = name.endsWith("-snapshot"), delivery = name.startsWith("snapshot-");
    const length = track.getTotalLength();
    let crossings = 0;
    let inside = !source && !delivery;
    let closestExit = Infinity;
    for (let i = 0; i <= Math.ceil(length); i++) {
      const point = track.getPointAtLength(Math.min(i, length));
      const x = point.x + box.x, y = point.y + box.y;
      const rim = Math.min(x - frame.left, frame.right - x, y - frame.top, frame.bottom - y);
      const entryDistance = Math.hypot(x - entry.x, y - entry.y);
      const exitDistance = Math.hypot(x - exit.x, y - exit.y);
      closestExit = Math.min(closestExit, exitDistance);
      if ((input && i === 0 || source && i >= length) && entryDistance > .5) errors.add(name + " misses entry");
      if (output && Math.abs(rim) > .01 && (rim > 0) !== inside) {
        inside = !inside;
        crossings++;
        if (exitDistance > 1.1) errors.add(name + " crosses away from exit");
      }
      if ((inside ? rim : -rim) < -.5) errors.add(name + " wrong side of frame");
      if (Math.min(entryDistance, exitDistance) > 18 && Math.abs(rim) < 10) errors.add(name + " hugs rim");
      if (x < box.left + 4 || x > box.right - 4 || y < box.top + 4 || y > box.bottom - 4) errors.add(name + " clips");
      for (const { rect, label } of obstacles) {
        if (name.startsWith(label + "-") || name.endsWith("-" + label)) continue;
        if (x > rect.left - 4 && x < rect.right + 4 && y > rect.top - 4 && y < rect.bottom + 4)
          errors.add(name + " overlaps " + label);
      }
    }
    if (output && (crossings !== 1 || closestExit > .6)) errors.add(name + " misses exit");
  }
  if (document.documentElement.scrollWidth > innerWidth) errors.add("horizontal overflow");
  return [...errors];
}

test("frame sockets and clearances survive repeated live breakpoint changes", async ({ page }) => {
  await page.goto("/how-it-works");
  await expect(page.locator("[data-socket]")).toHaveCount(2);
  await page.evaluate(() => document.fonts.ready);
  for (const width of [...widths, widths[0]]) {
    await page.setViewportSize({ width, height: 815 });
    await expect.poll(() => page.evaluate(routingErrors), { message: `routing at ${width}px` }).toEqual([]);
  }
});

test("packet speed, position, spacing and fades are deterministic across all eight streams", async ({ page }) => {
  await page.goto("/how-it-works");
  await expect(page.locator("[data-stream]")).toHaveCount(8);
  await page.evaluate(() => document.fonts.ready);
  for (const width of widths) {
    await page.setViewportSize({ width, height: 815 });
    await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    const errors = await page.locator("[data-stream]").evaluateAll((streams, inset) => {
      const errors = new Set<string>();
      streams.forEach((stream, index) => {
        const label = stream.getAttribute("data-stream");
        const track = stream.querySelector<SVGPathElement>(".jl-track")!;
        const length = track.getTotalLength();
        const packets = stream.querySelectorAll<SVGGElement>(".jl-particle");
        const travel = length - 2 * inset;
        const phase = (index + .5) / streams.length;
        if (packets.length < 2 || travel / packets.length < 9) errors.add(label + " density");
        packets.forEach((packet, i) => {
          const animation = packet.getAnimations()[0];
          animation.pause();
          const timing = animation.effect!.getTiming();
          const duration = Number(timing.duration);
          const offset = (i + phase) / packets.length;
          if (Math.abs(-(timing.delay ?? 0) / duration - offset) > .0001) errors.add(label + " spacing");
          if (Math.abs(travel * 1000 / duration - 24) > .01) errors.add(label + " speed");
          // Seek the browser animation and compare the actual center to SVG arc length.
          for (const t of [.00001, .125, .375, .625, .875, .99999]) {
            animation.currentTime = duration * (1 + t - offset);
            const expected = track.getPointAtLength(inset + t * travel).matrixTransform(track.getScreenCTM()!);
            const actual = packet.getScreenCTM()!;
            if (Math.hypot(actual.e - expected.x, actual.f - expected.y) > .7) errors.add(label + " motion at " + t);
            const opacity = Number(getComputedStyle(packet).opacity);
            if (Math.abs(opacity - (t < .01 || t > .99 ? 0 : 1)) > .01) errors.add(label + " fade");
          }
        });
      });
      return [...errors];
    }, layout.packetInset);
    expect(errors, `motion at ${width}px`).toEqual([]);
  }
});

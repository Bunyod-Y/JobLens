# How it works visualization

The App Router page at `/how-it-works` describes the target architecture. All example IDs, counts and charts are fictional. Bronze, Silver, Gold, the job and the snapshot export run in a private test environment with synthetic data. Permissions, real sources and public snapshots are still pending. No data client, credentials, external assets or pipeline calls are involved.

## Files and behavior

The server page owns the introduction, no-script explanation and snapshot guidance. Under `src/components/how-it-works/`, `workflow.tsx` renders the controls, source groups, Databricks engine, export and miniature search UI. `layer-art.tsx` draws three original isometric SVG illustrations. `workflow.config.ts` defines the content, availability, icons, layout limits and directed connections.

`streams.tsx` measures ports relative to the canvas on mount, group changes and resize. Each SVG track and its particles share the same calculated path. The five fixed connections join intake to Bronze, each adjacent layer, Gold to the snapshot and the snapshot to JobLens. Every visible source adds one blue stream. The measured SVG arc length, less a four-pixel inset at each end, determines the duration at 24 CSS pixels per second. The packets travel linearly, with equal phase intervals per stream and a fade at each endpoint. The entrance takes about nine seconds. The layer illustrations, export and dashboard share a staggered nine-second cycle. React does no per-frame updates.

`workflow.css` uses the canvas width. At 980 px and above, inputs and outputs flank the engine. Below 980 px, inputs sit above the engine and the output runs right to left below it. Below 610 px, the layers and output stack vertically. Keep both thresholds in sync with `layout`. The horizontal ports line up with the outer plates. Stacked views reserve an inset lane around the header and a gap between tool buttons for the exit. A single continuous Gold path passes through the exit socket. Groups of three keep text legible and bound each view to eight connections and at most 24 particles. Each stream requests at least two packets. Shorter tracks and phones reduce density.

## Add a source

Append an object to `sources` in `workflow.config.ts`. The existing Globe icon is already imported.

```ts
{
  id: "boards",
  name: "Job boards",
  icon: Globe,
  enabled: true,
  status: "Pending approval",
  description: "A job board could provide listings after granting reuse permission.",
  stream: { color: "#70cfff", particleCount: 4, pixelsPerSecond: 24 },
},
```

Use a unique ID distinct from every existing port and a short name. The renderer calculates placement, pagination, routes and phases. Set `enabled` to false to omit a source. Enabling a visual example grants no ingestion permission. Reserve Active for verified operational integrations.

## Change a processing layer

Edit the ordered `stages` array. Each entry needs a unique ID, name, status, icon, description, caption, three short examples, an art key and outgoing stream settings. Reuse `records`, `rows` or `chart`, or extend the Stage art union and LayerArt for a new illustration. Adjacent links are generated in array order. Keep Spark, Delta Lake and Unity Catalog in `technologies` because they support the layers together. The current spacing, cue timing and tests target three processing layers. Recheck plate width, connector clearance, the two-particle minimum and reveal timing if that count changes.

## Interaction and validation

Hover or focus previews a description. Click, tap, Enter or Space pins it. Escape or Close details clears it. Pause persists through visibility changes. Intersection and page visibility independently suspend CSS playback. The effect cleanup disconnects both observers and removes visibility and motion listeners. Reduced motion gives static tracks with arrows and fixed illustrations. Without JavaScript, the page includes a prose version of the journey.

Run `npm.cmd run lint`, `npx.cmd tsc --noEmit`, `npm.cmd run build` and `npm.cmd test` from `web`. Playwright starts the production build on loopback port 3107. Set `$env:JOBLENS_BROWSER_CHANNEL = "msedge"` for installed Edge. Use `npm.cmd test -- tests/workflow.spec.ts tests/workflow-routing.spec.ts` for the focused suite. Check a narrow phone, tablet and wide screen when changing geometry. Browser emulation does not measure physical device battery use, graphics performance or screen reader output.

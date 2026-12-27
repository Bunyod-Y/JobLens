import { memo, useEffect, useState, type CSSProperties, type RefObject } from "react";
import { layout, particleCount, technologies, type Connection } from "./workflow.config";

type Point = { x: number; y: number };

function curve(a: Point, b: Point, vertical: boolean) {
  const x = (a.x + b.x) / 2;
  const y = (a.y + b.y) / 2;
  return vertical
    ? `C${a.x} ${y} ${b.x} ${y} ${b.x} ${b.y}`
    : `C${x} ${a.y} ${x} ${b.y} ${b.x} ${b.y}`;
}

function move(p: Point) {
  return `M${p.x} ${p.y}`;
}

// Right-angle turns are tangent to both adjoining runs, even in narrow gutters.
function corridor(...points: Point[]) {
  let path = move(points[0]);
  const distance = (p: Point, q: Point) => Math.hypot(p.x - q.x, p.y - q.y);
  for (let i = 1; i < points.length - 1; i++) {
    const p = points[i], before = points[i - 1], after = points[i + 1];
    const radius = Math.min(13, distance(p, before) / 2, distance(p, after) / 2);
    const toward = (q: Point) =>
      `${p.x + Math.sign(q.x - p.x) * radius} ${p.y + Math.sign(q.y - p.y) * radius}`;
    path += ` L${toward(before)} Q${p.x} ${p.y} ${toward(after)}`;
  }
  const end = points[points.length - 1];
  return path + ` L${end.x} ${end.y}`;
}

function measure(canvas: HTMLElement, links: Connection[]) {
  const box = canvas.getBoundingClientRect();
  const wide = box.width >= layout.landscapeWidth;
  const phone = box.width < layout.compactWidth;
  const nodes = new Map(Array.from(canvas.querySelectorAll<HTMLElement>("[data-port]"),
    node => [node.dataset.port, node.getBoundingClientRect()]));
  const at = (key: string, dx: number, dy: number) => {
    const rect = nodes.get(key)!;
    return { x: rect.left - box.left + rect.width * dx, y: rect.top - box.top + rect.height * dy };
  };
  const first = links.find(link => link.from === "intake")!.to;
  const last = links.find(link => link.to === "snapshot")!.from;
  const left = at("engine", 0, 0), right = at("engine", 1, 1);
  // Half the reserved inner padding keeps the intake clear of the rim and header.
  const lane = (at("layers", 0, 0).x - left.x) / 2;
  const intake = wide ? { x: left.x, y: at(first, 0, .55).y } : at("engine", .5, 0);
  // Route through the actual gap between tool buttons, never across a label.
  const gap = phone ? 0 : technologies.length - 2;
  const gapX = (at(technologies[gap].id, 1, 0).x + at(technologies[gap + 1].id, 0, 0).x) / 2;
  const exit = wide ? { x: right.x, y: at(last, 0, .55).y } : { x: gapX, y: right.y };

  function path({ from, to }: Connection) {
    if (to === "intake") {
      const source = wide ? at(from, 1, .5) : at(from, .5, 1);
      return move(source) + curve(source, intake, !wide);
    }
    if (from === "intake") {
      const target = at(to, .06, .55);
      if (wide) return corridor(intake, target);
      const x = left.x + lane, y = left.y + lane;
      return corridor(intake, { x: intake.x, y }, { x, y }, { x, y: target.y }, target);
    }
    if (from === "snapshot") {
      const across = !phone && !wide;
      const start = across ? at(from, 0, .5) : at(from, .5, 1);
      const end = across ? at(to, 1, .5) : at(to, .5, 0);
      return move(start) + curve(start, end, !across);
    }
    if (to === "snapshot") {
      const gold = phone ? at(from, .5, .98) : at(from, .94, .55);
      if (wide) return corridor(gold, exit) + curve(exit, at(to, 0, .5), false);
      const y = (at("layers", 0, 1).y + at("tools", 0, 0).y) / 2;
      const x = right.x - lane;
      const join = { x: gapX, y: at("tools", 0, 0).y };
      const inside = phone
        ? move(gold) + curve(gold, join, true) + ` V${exit.y}`
        : corridor(gold, { x, y: gold.y }, { x, y }, { x: gapX, y }, exit);
      return inside + curve(exit, at(to, .5, 0), true);
    }
    return phone ? corridor(at(from, .5, .98), at(to, .5, .08))
      : corridor(at(from, .94, .55), at(to, .06, .55));
  }

  // Measure once per layout, including turns. CSS interpolates distance, not curve parameters.
  const meter = document.createElementNS("http://www.w3.org/2000/svg", "path");
  const routes = links.map((link, i) => {
    const d = path(link);
    meter.setAttribute("d", d);
    const travel = meter.getTotalLength() - 2 * layout.packetInset;
    const density = Math.max(2, Math.round(travel / 46));
    return {
      ...link, path: d, phase: (i + .5) / links.length,
      durationMs: 1000 * travel / link.pixelsPerSecond,
      count: Math.min(density, particleCount(link, links.length, phone)),
    };
  });
  return { routes, intake, exit };
}

export const Streams = memo(function Streams({ root, links }: { root: RefObject<HTMLDivElement | null>; links: Connection[] }) {
  const [drawing, setDrawing] = useState<ReturnType<typeof measure>>();
  useEffect(() => {
    const canvas = root.current!;
    const update = () => setDrawing(measure(canvas, links));
    const observer = new ResizeObserver(update);
    observer.observe(canvas);
    canvas.querySelectorAll("[data-port]").forEach(node => observer.observe(node));
    update();
    return () => observer.disconnect();
  }, [links, root]);

  if (!drawing) return null;
  return (
    <svg className="jl-streams" style={{ "--inset": layout.packetInset + "px" } as CSSProperties} aria-hidden="true" width="100%" height="100%" fill="none">
      <defs>
        <marker id="jl-arrow" viewBox="0 0 10 10" refX="11" refY="5" markerWidth="6" markerHeight="6" orient="auto">
          <path d="M0 0L10 5L0 10L2 5Z" fill="white" />
        </marker>
      </defs>
      {drawing.routes.map(({ from, to, path, count, durationMs, color, phase, cue }) =>
        <g key={from} data-stream={from + "-" + to} color={color}>
          <path d={path} stroke="currentColor" strokeOpacity=".09" strokeWidth="6" />
          <path className="jl-track" d={path} stroke="currentColor" strokeOpacity=".55" strokeWidth="1.3" />
          <g className="jl-cue" style={{ animationDelay: cue + "ms" }}>
            {Array.from({ length: count }, (_, i) =>
              <g key={i} className="jl-particle" style={{
                offsetPath: `path("${path}")`,
                animationDuration: durationMs + "ms",
                animationDelay: -durationMs * ((i + phase) / count) + "ms",
              }}>
                <circle r="3.8" fill="currentColor" opacity=".2" />
                <path d="M-4 0L0-1.5V1.5Z" fill="currentColor" />
                <circle r="1.65" fill="#fff" stroke="currentColor" strokeWidth=".8" />
              </g>
            )}
          </g>
        </g>
      )}
      {[drawing.intake, drawing.exit].map(({ x, y }, i) =>
        <g key={i} data-socket={i ? "exit" : "entry"} color={i ? "#ffcf64" : "#79dfff"}>
          <circle cx={x} cy={y} r="7" fill="#17152c" stroke="#41385b" strokeWidth="2" />
          <circle cx={x} cy={y} r="5" stroke="currentColor" strokeWidth="1.3" />
          <circle cx={x} cy={y} r="2" fill="currentColor" />
        </g>
      )}
    </svg>
  );
});

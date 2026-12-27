import { useId } from "react";
import type { Stage } from "./workflow.config";

const metals = {
  records: ["#fff0cf", "#ffac69", "#da642c", "#56221e"],
  rows: ["#ffffff", "#d3e4ff", "#859cbe", "#293752"],
  chart: ["#fffccd", "#ffdb55", "#e69b13", "#582e09"],
};

// Each plate shares a projection. The front faces meet along the central ridge.
const surface = "M14 65 Q9 62 15 59 L74 31 Q80 28 86 31 L145 59 Q151 62 146 65 L86 95 Q80 98 74 95Z";
const edge = "M12 62 Q12 64 14 65 L74 95 Q80 98 86 95 L146 65 Q148 64 148 62 V72 Q148 74 145 76 L86 106 Q80 109 74 106 L15 76 Q12 74 12 72Z";

export function LayerArt({ art }: Pick<Stage, "art">) {
  const id = useId();
  const [light, mid, deep, dark] = metals[art];
  const fill = (key: string) => `url(#${id}-${key})`;
  return (
    <svg viewBox="0 0 160 148" className="jl-art" aria-hidden="true" fill="none">
      <defs>
        <linearGradient id={id + "-side"}>
          {[deep, dark, deep, mid, dark, deep, dark].map((color, i) =>
            <stop key={i} offset={[0, .16, .47, .5, .54, .94, 1][i]} stopColor={color} />)}
        </linearGradient>
        <linearGradient id={id + "-top"} x2=".7" y2="1">
          <stop stopColor={mid} /><stop offset=".45" stopColor={dark} />
          <stop offset=".85" stopColor={deep} /><stop offset="1" stopColor={mid} />
        </linearGradient>
        <linearGradient id={id + "-bright"} x2="0" y2="1">
          <stop stopColor={light} /><stop offset="1" stopColor={mid} />
        </linearGradient>
        <radialGradient id={id + "-light"}>
          <stop stopColor={mid} stopOpacity=".65" /><stop offset="1" stopColor={deep} stopOpacity="0" />
        </radialGradient>
      </defs>
      <ellipse cx="80" cy="105" rx="88" ry="42" fill={fill("light")} />
      {[34, 17, 0].map(y =>
        <g key={y} transform={`translate(0 ${y})`}>
          <path d={edge} fill={fill("side")} stroke={mid} strokeWidth=".7" />
          <path d={surface} fill={fill("top")} stroke={light} strokeWidth="1.2" />
          <path d="M15 72L75 102Q80 105 85 102L145 72" stroke={mid} opacity=".45" />
          <path d="M22 62L80 35L138 62L80 91Z" stroke={light} opacity=".5" strokeWidth=".8" />
          <path d="M17 70l8 4m3 1.5 3 1.5m3 1.5 3 1.5M130 78l11-5.5" stroke={light} strokeWidth="2" className="jl-led" />
        </g>
      )}
      {art === "records" && (
        <g stroke={light} strokeLinejoin="round">
          {[10, 5, 0].map(y => <g key={y} transform={`translate(0 ${y})`}>
            <path d="M43 47L83 26L117 44L77 65Z" fill={dark} />
          </g>)}
          <g className="jl-payload">
            <path d="M43 47L83 26L117 44L77 65Z" fill={deep} />
            <path d="M59 47l20-10M64 50l9-5M76 44l7-4M70 53l22-11" strokeWidth="2" />
            <text x="80" y="31" textAnchor="middle" stroke="none" fill={light} fontFamily="monospace" fontWeight="bold" fontSize="26">{"{ }"}</text>
          </g>
        </g>
      )}
      {art === "rows" && (
        <g transform="translate(80 26) scale(1 .64) rotate(45)">
          {[0, 1, 2].map(i => <g key={i} transform={`translate(0 ${i * 20})`}>
            <g className="jl-row" style={{ animationDelay: `calc(var(--cue) + ${i * 140}ms)` }}>
              <rect width="62" height="16" rx="4" fill={fill("bright")} stroke={light} />
              <path d="M6 8l3 3 5-6M20 6h34M20 10h18" stroke={dark} strokeWidth="2" />
            </g>
          </g>)}
        </g>
      )}
      {art === "chart" && [15, 29, 44, 54].map((height, i) =>
        <g key={i} transform={`translate(${45 + 18 * i} ${78 - 8 * i})`}>
          <g className="jl-bar" style={{ animationDelay: `calc(var(--cue) + ${i * 95}ms)` }}>
            <path d={`M0 0l9 5v-${height}l-9-5Z`} fill={fill("bright")} />
            <path d={`M9 5l9-5v-${height}l-9 5Z`} fill={deep} stroke={mid} strokeWidth=".9" />
            <path d="M0 0l9-5 9 5-9 5Z" transform={`translate(0 -${height})`} fill={light} />
          </g>
        </g>
      )}
    </svg>
  );
}

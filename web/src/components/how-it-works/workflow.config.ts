import {
  Braces, ChartNoAxesCombined, Database, FileJson, Globe, Layers, ListChecks,
  Network, Plus, Rss, Search, ShieldCheck, Sparkles, Workflow,
  type LucideIcon,
} from "lucide-react";

export type ComponentInfo = {
  id: string;
  name: string;
  icon: LucideIcon;
  status: "Pending approval" | "Planned" | "In private test" | "Preview" | "Platform" | "Active";
  description: string;
};

type Stream = { color: string; particleCount: number; pixelsPerSecond: number };
export type Source = ComponentInfo & { enabled: boolean; stream: Stream };
export type Stage = ComponentInfo & {
  art: "records" | "rows" | "chart";
  caption: string;
  examples: [string, string, string];
  stream: Stream;
};

const speed = 24;
const blue = { color: "#63d9ff", particleCount: 3, pixelsPerSecond: speed };

export const sources: Source[] = [
  { id: "apis", name: "Job APIs", icon: Globe, status: "Pending approval", enabled: true,
    description: "An approved jobs API could supply original job postings and their source IDs. This example uses fictional listings.",
    stream: blue },
  { id: "feeds", name: "Partner feeds", icon: Rss, status: "Planned", enabled: true,
    description: "A publisher could share a batch of listings after agreeing which fields JobLens may use and display.",
    stream: blue },
  { id: "future", name: "Future sources", icon: Plus, status: "Planned", enabled: true,
    description: "New sources would need permission and checks on the format and quality of their records before ingestion.",
    stream: blue },
];

export const platform: ComponentInfo = {
  id: "engine", name: "Databricks", icon: Layers, status: "Platform",
  description: "JobLens uses Databricks to keep original listings, clean them and trace each change. The analytics layer summarizes trends. So far it has processed invented data only.",
};
export const jobs: ComponentInfo = {
  id: "jobs", name: "Lakeflow Jobs", icon: Workflow, status: "In private test",
  description: "Lakeflow Jobs runs the layers in order, can start them on a schedule and retries some failed tasks.",
};
export const stages: Stage[] = [
  { id: "bronze", name: "Bronze", caption: "Raw data", icon: Braces, art: "records", status: "In private test",
    examples: ['{"id":"A7"}', "Source · API", "Copy stored"],
    description: "Bronze stores each original JSON payload with its source ID and arrival time so a listing can be traced and replayed.",
    stream: { color: "#ff9a58", particleCount: 2, pixelsPerSecond: speed } },
  { id: "silver", name: "Silver", caption: "Clean data", icon: ListChecks, art: "rows", status: "In private test",
    examples: ["SQL · Python", "2 rows → 1", "History v1 → v2"],
    description: "Silver checks and deduplicates rows, standardizes titles and extracts skills. It keeps dated versions of each listing (SCD Type 2).",
    stream: { color: "#d0e6ff", particleCount: 2, pixelsPerSecond: speed } },
  { id: "gold", name: "Gold", caption: "Analytics", icon: ChartNoAxesCombined, art: "chart", status: "In private test",
    examples: ["SQL · 8 roles", "Python · 5 roles", "BI · 3 roles"],
    description: "Gold counts how often each skill appears in clean listings, for one role and country at a time. The counts shown here are illustrative.",
    stream: { color: "#ffd052", particleCount: 4, pixelsPerSecond: speed } },
];
export const technologies: ComponentInfo[] = [
  { id: "spark", name: "Apache Spark", icon: Sparkles, status: "Platform",
    description: "Spark distributes the work of reading, checking and transforming listings across processing tasks." },
  { id: "delta", name: "Delta Lake", icon: Database, status: "Platform",
    description: "Delta Lake stores the tables and commits each transaction as a unit so readers see consistent data." },
  { id: "catalog", name: "Unity Catalog", icon: ShieldCheck, status: "Platform",
    description: "Unity Catalog manages metadata, access permissions and lineage so teams can govern and trace the data." },
];
export const snapshot: ComponentInfo = {
  id: "snapshot", name: "JSON snapshot", icon: FileJson, status: "In private test",
  description: "An exporter packages approved fields and filter indexes as versioned JSON files and checks them. None has been published yet.",
};
export const dashboard: ComponentInfo = {
  id: "dashboard", name: "JobLens", icon: Search, status: "Preview",
  description: "The browser can search and filter one snapshot locally. The skill trends shown here are a preview using illustrative data.",
};
export const overview = { name: "Target architecture", icon: Network };
export const layout = { groupSize: 3, maxParticles: 24, packetInset: 4, compactWidth: 610, landscapeWidth: 980 };
export function sourceGroups(config: Source[]) {
  const enabled = config.filter(source => source.enabled);
  return Array.from({ length: Math.ceil(enabled.length / layout.groupSize) }, (_, index) =>
    enabled.slice(index * layout.groupSize, (index + 1) * layout.groupSize));
}

export const layerCue = (index: number) => 1800 + index * 1500;

export type Connection = Stream & { from: string; to: string; cue: number };
export function particleCount(link: Connection, total: number, phone: boolean) {
  const limit = Math.floor(layout.maxParticles / total);
  return Math.max(2, Math.min(limit, link.particleCount - Number(phone)));
}
export function connections(group: Source[], layers: Stage[] = stages): Connection[] {
  return [
    ...group.map(source => ({ from: source.id, to: "intake", ...source.stream, cue: 400 })),
    { from: "intake", to: layers[0].id, ...blue, particleCount: 4, cue: 1300 },
    ...layers.map((stage, i) => ({
      from: stage.id, to: layers[i + 1]?.id ?? snapshot.id, ...stage.stream, cue: layerCue(i) + 700,
    })),
    { from: snapshot.id, to: dashboard.id, color: "#59edbe", particleCount: 2, pixelsPerSecond: speed, cue: layerCue(layers.length) + 400 },
  ];
}

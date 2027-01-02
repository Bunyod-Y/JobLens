import type { Metadata } from "next";
import { Suspense } from "react";
import { JobsExplorer } from "@/components/jobs-explorer";

export const metadata: Metadata = { title: "Jobs", robots: { index: false, follow: true } };

export default function Jobs() {
  return (
    <div className="shell jobs-page">
      <h1>Explore data jobs</h1>
      <p className="page-intro">Find listings by role, country, work arrangement, and skill.</p>
      <p className="notice"><strong>Demo data — not real job listings</strong>. These are generated examples; applications are unavailable.</p>
      <Suspense fallback={<p role="status" className="results-state">Loading listings…</p>}><JobsExplorer /></Suspense>
    </div>
  );
}

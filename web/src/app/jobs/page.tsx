import type { Metadata } from "next";
import { Suspense } from "react";
import { JobsExplorer } from "@/components/jobs-explorer";

export const metadata: Metadata = {
  title: "Data Jobs",
  description: "Preview JobLens search and filters for data roles, countries, work arrangements, and skills.",
  alternates: { canonical: "/jobs" },
  // Do not index an empty or synthetic catalogue. Revisit for real listings.
  robots: { index: false, follow: true },
};

export default function Jobs() {
  return (
    <div className="shell jobs-page">
      <h1>Explore data jobs</h1>
      <p className="page-intro">Find listings by role, country, work arrangement, and skill.</p>
      <Suspense fallback={<p role="status" className="results-state">Loading listings…</p>}><JobsExplorer /></Suspense>
    </div>
  );
}

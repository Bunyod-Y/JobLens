import type { Metadata } from "next";
import Link from "next/link";
import { Workflow } from "@/components/how-it-works/workflow";
import "@/components/how-it-works/workflow.css";

export const metadata: Metadata = {
  title: "How It Works",
  description: "Discover how JobLens plans to turn approved job listings into searchable, validated snapshots using Databricks and the Medallion architecture.",
  alternates: { canonical: "/how-it-works" },
};

export default function HowItWorks() {
  return (
    <div className="jl-page">
      <div className="shell jl-intro">
        <h1>How it works</h1>
        <p>Follow a job listing from its source through Databricks to a searchable JobLens snapshot.</p>
      </div>
      <Workflow />
      <noscript>
        <div className="shell prose-section">
          <h2>From source to search</h2>
          <p>Approved sources would feed Bronze for raw storage, Silver for checked listings and Gold for skill trends. A validated JSON snapshot would then power search and filtering in the browser.</p>
          <p>Lakeflow Jobs would schedule the work. Spark processes records, Delta Lake stores tables and Unity Catalog governs access and metadata.</p>
        </div>
      </noscript>
      <div className="shell">
        <p className="jl-disclosure">Bronze, Silver, Gold and the snapshot export run in a private test environment with invented data. Real listings and public snapshots are still planned.</p>
        <section className="prose-section">
          <h2>When data is missing or out of date</h2>
          <p>JobLens checks snapshot versions, file checksums, and listing fields before showing results. The Jobs page displays when the data was published, warns when it is stale, and hides expired listings.</p>
          <p>Browse the implementation in the <a className="text-link" href="https://github.com/Bunyod-Y/JobLens">JobLens repository</a>.</p>
        </section>
        <Link className="button button-primary" href="/jobs">Explore jobs <span aria-hidden="true">→</span></Link>
      </div>
    </div>
  );
}

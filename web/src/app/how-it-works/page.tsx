import type { Metadata } from "next";
import Link from "next/link";

export const metadata: Metadata = { title: "How It Works" };

const stages = [
  ["Collect approved listings", "The planned Databricks job checks source permissions before collecting and cleaning listings."],
  ["Publish a snapshot", "The planned exporter validates public job fields and filter indexes, then points the site to the approved version."],
  ["Search in your browser", "JobLens loads the files for one version. Filters, sorting, and pagination use the data already in your browser."],
];

export default function HowItWorks() {
  return (
    <div className="shell content-page">
      <h1>How it works</h1>
      <p className="page-intro">JobLens separates data processing from the search experience. The local preview implements the browser side of the flow.</p>
      <ol className="pipeline" aria-label="Planned data and search flow">
        {stages.map(([title, description]) => <li key={title}><h2>{title}</h2><p>{description}</p></li>)}
      </ol>
      <section className="prose-section">
        <h2>When data is missing or out of date</h2>
        <p>JobLens checks snapshot versions, file checksums, and listing fields before showing results. The Jobs page displays when the data was published, warns when it is stale, and hides expired listings.</p>
        <p>Browse the implementation in the <a className="text-link" href="https://github.com/Bunyod-Y/JobLens">JobLens repository</a>.</p>
      </section>
      <Link className="button button-primary" href="/jobs">Explore jobs <span aria-hidden="true">→</span></Link>
    </div>
  );
}

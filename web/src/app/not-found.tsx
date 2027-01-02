import type { Metadata } from "next";
import Link from "next/link";

export const metadata: Metadata = { title: "Page not found" };

// Replaces the page built into Next.js, which turns black when the device uses a dark theme.
export default function NotFound() {
  return (
    <div className="shell content-page">
      <h1>Page not found</h1>
      <p className="page-intro">This address does not exist on JobLens. It may be mistyped or out of date.</p>
      <div className="button-group">
        <Link className="button button-primary" href="/">Go to Home <span aria-hidden="true">→</span></Link>
        <Link className="button button-secondary" href="/jobs">See jobs</Link>
      </div>
    </div>
  );
}

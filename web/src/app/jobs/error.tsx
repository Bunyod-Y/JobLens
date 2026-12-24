"use client";

export default function JobsError({ reset }: { reset: () => void }) {
  return (
    <div className="shell content-page">
      <h1>Listings unavailable</h1>
      <p className="page-intro">The Jobs page could not load.</p>
      <button type="button" className="button button-secondary" onClick={reset}>Try again</button>
    </div>
  );
}

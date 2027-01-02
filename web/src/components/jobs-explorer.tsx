"use client";

import { useEffect, useMemo, useState, useSyncExternalStore } from "react";
import { useSearchParams } from "next/navigation";
import { pilotOptions } from "@/lib/pilot";
import {
  emptySearch, facetKeys, parseSearch, searchHref, searchJobs, unknownFacets,
  type FacetKey, type Job, type SearchState, type Snapshot,
} from "@/lib/search";
import { freshness, snapshotReader } from "@/lib/snapshot";

const facetLabels = { role: "Role", country: "Country", mode: "Work arrangement", skill: "Skills" };
const dayFormat = new Intl.DateTimeFormat("en-GB", { dateStyle: "medium", timeZone: "UTC" });
const updateFormat = new Intl.DateTimeFormat("en-GB", { dateStyle: "medium", timeStyle: "short", timeZone: "UTC" });
type LoadResult = Awaited<ReturnType<typeof snapshotReader.read>>;
const searchChanged = "joblens-search-change";

function subscribeToSearch(onChange: () => void) {
  window.addEventListener("popstate", onChange);
  window.addEventListener(searchChanged, onChange);
  return () => {
    window.removeEventListener("popstate", onChange);
    window.removeEventListener(searchChanged, onChange);
  };
}

function browserSearch() {
  return window.location.search;
}

function updateUrl(state: SearchState) {
  const href = searchHref("/jobs", state);
  if (href !== `${window.location.pathname}${window.location.search}`) {
    window.history.pushState(null, "", href);
    window.dispatchEvent(new Event(searchChanged));
  }
}

const desktopFilters = "(width > 640px)";

function subscribeToLayout(onChange: () => void) {
  const media = window.matchMedia(desktopFilters);
  media.addEventListener("change", onChange);
  return () => media.removeEventListener("change", onChange);
}

function FilterPanel({ state, snapshot }: { state: SearchState; snapshot?: Snapshot }) {
  const wide = useSyncExternalStore(subscribeToLayout, () => window.matchMedia(desktopFilters).matches, () => false);
  const activeCount = facetKeys.reduce((count, key) => count + state[key].length, state.q ? 1 : 0);

  function changeFilter(key: FacetKey, id: string, checked: boolean) {
    const selected = state[key].filter((value) => value !== id);
    if (checked) selected.push(id);
    updateUrl({ ...state, [key]: selected, page: 1 });
  }

  return (
    <aside className="filter-panel" aria-label="Search filters">
      <details open={wide}>
        <summary>Filters{activeCount > 0 && ` (${activeCount})`}</summary>
        <div className="filter-content">
          <form className="keyword-form" key={state.q} onSubmit={(event) => {
            event.preventDefault();
            const query = String(new FormData(event.currentTarget).get("q") ?? "").trim();
            updateUrl({ ...state, q: query, page: 1 });
          }}>
            <label htmlFor="job-query">Keyword</label>
            <div className="keyword-field">
              <input type="search" name="q" id="job-query" maxLength={200} placeholder="Title or company" defaultValue={state.q} />
              <button type="submit" className="button button-secondary">Search</button>
            </div>
          </form>
          {facetKeys.map((key) => {
            const available = snapshot?.facets[key] ?? (key === "role" || key === "country" ? pilotOptions[key] : []);
            const missing = state[key].filter((id) => !available.some((option) => option.id === id));
            const options = [...available, ...missing.map((id) => ({ id, label: id }))];
            if (options.length === 0) return null;
            return (
              <fieldset key={key}>
                <legend>{facetLabels[key]}</legend>
                {options.map(({ id, label }) => (
                  <label className="checkbox-option" key={id}>
                    <input type="checkbox" checked={state[key].includes(id)} onChange={(event) => changeFilter(key, id, event.target.checked)} />
                    {label}
                  </label>
                ))}
                {key === "skill" && <label className="skill-mode">Match skills
                  <select value={state.skillMatch} onChange={(event) => updateUrl({ ...state, skillMatch: event.target.value === "any" ? "any" : "all", page: 1 })}>
                    <option value="all">All selected</option>
                    <option value="any">Any selected</option>
                  </select>
                </label>}
              </fieldset>
            );
          })}
          <button type="button" className="text-button" onClick={() => updateUrl(emptySearch)}>Clear all</button>
        </div>
      </details>
    </aside>
  );
}

function JobCard({ job, snapshot, labels }: {
  job: Job; snapshot: Snapshot; labels: Record<FacetKey, Map<string, string>>;
}) {
  const source = snapshot.sources[job.source];
  const country = labels.country.get(job.country);
  const mode = job.mode && labels.mode.get(job.mode);

  return (
    <article className="job-card">
      <div className="job-card-heading">
        <h3>{job.title}</h3>
        <time dateTime={job.published_at}>{dayFormat.format(new Date(job.published_at))}</time>
      </div>
      <p className="job-company">{job.company}</p>
      <p className="job-location">{[job.location, country, mode].filter(Boolean).join(" · ")}</p>
      {job.skill_ids.length > 0 && <ul className="skill-tags" aria-label="Skills">
        {job.skill_ids.map((id) => <li key={id}>{labels.skill.get(id)}</li>)}
      </ul>}
      <footer className="job-card-footer">
        {job.source === "mock" ? <span className="source-link">Demo vacancy — no application</span> : <>
          <a className="source-link" href={source.site_url} rel="noreferrer">{source.label}</a>
          <a className="text-link" href={job.source_url} rel="noreferrer" aria-label={`View original listing for ${job.title}`}>
            View original listing <span aria-hidden="true">↗</span>
          </a>
        </>}
      </footer>
    </article>
  );
}

function JobResults({ snapshot, state }: { snapshot: Snapshot; state: SearchState }) {
  const labels = useMemo(() => ({
    role: new Map(snapshot.facets.role.map(({ id, label }) => [id, label])),
    country: new Map(snapshot.facets.country.map(({ id, label }) => [id, label])),
    mode: new Map(snapshot.facets.mode.map(({ id, label }) => [id, label])),
    skill: new Map(snapshot.facets.skill.map(({ id, label }) => [id, label])),
  }), [snapshot]);
  const { jobs, page, pages } = searchJobs(snapshot, state);
  const unknown = unknownFacets(state, snapshot.facets);

  return (
    <>
      {unknown.length > 0 && <p className="notice" role="status">Some selected filters are unavailable in this snapshot. Remove them to broaden your search.</p>}
      {jobs.length ? (
        <>
          <div className="job-list">{jobs.map((job) => <JobCard job={job} labels={labels} snapshot={snapshot} key={job.posting_key} />)}</div>
          {pages > 1 && <nav className="pagination" aria-label="Results pages">
            <button type="button" className="button button-secondary" disabled={page <= 1} onClick={() => updateUrl({ ...state, page: page - 1 })}>Previous</button>
            <span aria-live="polite">Page {page}</span>
            <button type="button" className="button button-secondary" disabled={page >= pages} onClick={() => updateUrl({ ...state, page: page + 1 })}>Next</button>
          </nav>}
        </>
      ) : (
        <div className="results-state" role="status">
          <h3>{snapshot.jobs.length ? "No matches" : "No published listings"}</h3>
          <p>{snapshot.jobs.length ? "Try fewer filters." : "This snapshot has no approved listings to display."}</p>
        </div>
      )}
    </>
  );
}

export function JobsExplorer() {
  const routerQuery = useSearchParams().toString();
  const query = useSyncExternalStore(subscribeToSearch, browserSearch, () => routerQuery);
  const state = parseSearch(query);
  const [result, setResult] = useState<LoadResult>();
  const [clock, setClock] = useState(Date.now);
  const [attempt, setAttempt] = useState(0);

  useEffect(() => {
    let active = true;
    let timer: number | undefined;

    function show(check: Promise<LoadResult>) {
      void check.then((loaded) => {
        if (!active) return;
        setClock(Date.now());
        setResult(loaded);
      });
    }
    function schedule() {
      window.clearTimeout(timer);
      if (document.visibilityState === "visible") timer = window.setTimeout(revalidate, snapshotReader.untilNextCheck());
    }
    // Withdrawals reach an open page through current.json: check it while visible, on return and on reconnect.
    function revalidate() {
      if (document.visibilityState === "visible") show(snapshotReader.reload());
      schedule();
    }

    show(attempt ? snapshotReader.reload() : snapshotReader.read());
    schedule();
    document.addEventListener("visibilitychange", revalidate);
    window.addEventListener("online", revalidate);
    return () => {
      active = false;
      window.clearTimeout(timer);
      document.removeEventListener("visibilitychange", revalidate);
      window.removeEventListener("online", revalidate);
    };
  }, [attempt]);

  const loadedSnapshot = (result?.kind === "ready" || result?.kind === "stale") ? result.snapshot : undefined;
  const hideAt = loadedSnapshot && (result?.kind === "stale" ? result.until : Date.parse(loadedSnapshot.expiresAt));
  useEffect(() => {
    if (hideAt === undefined) return;
    // The deadline never waits for the network. Recheck while open and when a suspended tab returns.
    const check = () => setClock(Date.now());
    const remaining = hideAt - Date.now();
    // Longer delays overflow the browser timer. The interval covers them.
    const deadline = remaining < 2 ** 31
      ? window.setTimeout(() => setClock(Math.max(Date.now(), hideAt)), Math.max(0, remaining)) : undefined;
    const interval = window.setInterval(check, 30000);
    document.addEventListener("visibilitychange", check);
    return () => {
      window.clearInterval(interval);
      window.clearTimeout(deadline);
      document.removeEventListener("visibilitychange", check);
    };
  }, [hideAt]);

  const age = loadedSnapshot && freshness(loadedSnapshot, clock);
  const snapshot = hideAt !== undefined && clock < hideAt ? loadedSnapshot : undefined;
  const expired = result?.kind === "expired" || age === "expired";
  const unavailable = result?.kind === "unavailable" || (result?.kind === "stale" && !snapshot && !expired);
  const usingLastKnownGood = result?.kind === "stale";

  return (
    <div className="explorer-layout">
      <FilterPanel state={state} snapshot={snapshot} />
      <section className="results" aria-labelledby="results-title">
        <div className="results-heading">
          <h2 id="results-title">Listings</h2>
          <label className="sort-control">Sort by
            <select value={state.sort} onChange={(event) => updateUrl({ ...state, sort: event.target.value === "oldest" ? "oldest" : "newest", page: 1 })}>
              <option value="newest">Newest first</option>
              <option value="oldest">Oldest first</option>
            </select>
          </label>
        </div>
        {snapshot ? (
          <>
            <p className="snapshot-status">Last updated <time dateTime={snapshot.publishedAt}>{updateFormat.format(new Date(snapshot.publishedAt))} UTC</time></p>
            {usingLastKnownGood && result.kind === "stale" && result.reason === "unavailable" && (
              <p className="notice" role="status">The latest snapshot could not be validated. Showing the last known good snapshot. Check the original listing for current availability.</p>
            )}
            {age === "stale" && !usingLastKnownGood && <p className="notice" role="status">This snapshot is stale. Check the original listing for current availability.</p>}
            <JobResults snapshot={snapshot} state={state} />
          </>
        ) : (
          <div className="results-state">
            <div role="status">
              <h3>{!result ? "Loading listings…" : result.kind === "unpublished" ? "No published listings yet" : expired ? "Snapshot expired" : "Listings unavailable"}</h3>
              {result?.kind === "unpublished" && <p>Approved job listings will appear here when the first snapshot is published.</p>}
              {expired && <p>The latest snapshot is past its expiry date. Listings will return when an updated snapshot is available.</p>}
              {unavailable && <p>We couldn’t load a valid snapshot. Try again in a moment.</p>}
            </div>
            {result && <button type="button" className="button button-secondary" onClick={() => {
              setResult(undefined);
              setAttempt((value) => value + 1);
            }}>Try again</button>}
          </div>
        )}
      </section>
    </div>
  );
}

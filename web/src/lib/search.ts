export const facetKeys = ["role", "country", "mode", "skill"] as const;
export type FacetKey = (typeof facetKeys)[number];

export type Job = {
  row_id: number;
  posting_key: string;
  title: string;
  company: string;
  location?: string;
  country: string;
  role_id: string;
  mode?: string;
  published_at: string;
  skill_ids: string[];
  source: string;
  source_url: string;
};

export type FacetOption = { id: string; label: string; rows: number[] };
export type Facets = Record<FacetKey, FacetOption[]>;
export type Source = { label: string; site_url: string };
export type Snapshot = {
  id: string;
  publishedAt: string;
  expiresAt: string;
  jobs: Job[];
  facets: Facets;
  sources: Record<string, Source>;
};

export type SearchState = Record<FacetKey, string[]> & {
  q: string;
  skillMatch: "all" | "any";
  sort: "newest" | "oldest";
  page: number;
};

export const emptySearch: SearchState = {
  role: [], country: [], mode: [], skill: [], q: "", skillMatch: "all", sort: "newest", page: 1,
};

export const facetId = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/;

export function parseSearch(query: string): SearchState {
  const params = new URLSearchParams(query);
  const selection = (key: FacetKey) => [...new Set(params.getAll(key).filter((id) => facetId.test(id)))];
  const page = Number(params.get("page"));

  return {
    role: selection("role"),
    country: selection("country"),
    mode: selection("mode"),
    skill: selection("skill"),
    q: (params.get("q") ?? "").trim().slice(0, 200),
    skillMatch: params.get("skillMatch") === "any" ? "any" : "all",
    sort: params.get("sort") === "oldest" ? "oldest" : "newest",
    page: Number.isSafeInteger(page) && page > 0 ? page : 1,
  };
}

export function searchHref(path: "/" | "/jobs", state: SearchState) {
  const params = new URLSearchParams();
  for (const key of facetKeys) for (const id of state[key]) params.append(key, id);
  if (state.q) params.set("q", state.q);
  if (state.skillMatch !== "all") params.set("skillMatch", state.skillMatch);
  if (state.sort !== "newest") params.set("sort", state.sort);
  if (state.page !== 1) params.set("page", String(state.page));
  const query = params.toString();
  return query ? `${path}?${query}` : path;
}

export function unknownFacets(state: SearchState, facets: Facets) {
  return facetKeys.flatMap((key) => state[key].filter((id) => !facets[key].some((option) => option.id === id)));
}

export function searchJobs(snapshot: Snapshot, state: SearchState, pageSize = 20) {
  const selectedGroups = facetKeys.flatMap((key) => {
    if (state[key].length === 0) return [];
    const rowSets = state[key].map((id) => new Set(snapshot.facets[key].find((option) => option.id === id)?.rows));
    return [{ rowSets, matchAll: key === "skill" && state.skillMatch === "all" }];
  });
  const query = state.q.toLowerCase();
  const matches = snapshot.jobs.filter((job) => (
    selectedGroups.every(({ rowSets, matchAll }) => matchAll
      ? rowSets.every((rows) => rows.has(job.row_id))
      : rowSets.some((rows) => rows.has(job.row_id)))
    && (!query || job.title.toLowerCase().includes(query) || job.company.toLowerCase().includes(query))
  ));
  matches.sort((a, b) => {
    const byDate = Date.parse(b.published_at) - Date.parse(a.published_at);
    const byKey = a.posting_key < b.posting_key ? -1 : Number(a.posting_key > b.posting_key);
    return (state.sort === "oldest" ? -byDate : byDate) || byKey;
  });

  const pages = Math.max(1, Math.ceil(matches.length / pageSize));
  const page = Math.min(state.page, pages);
  return { jobs: matches.slice((page - 1) * pageSize, page * pageSize), page, pages };
}

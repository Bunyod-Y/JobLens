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

type SearchIndex = {
  facetSets: Record<FacetKey, Map<string, Set<number>>>;
  lowerTitle: string[];
  lowerCompany: string[];
  newestOrder: number[];
  oldestOrder: number[];
};

const indexCache = new WeakMap<Snapshot, SearchIndex>();
const emptySet = new Set<number>();

function getSearchIndex(snapshot: Snapshot): SearchIndex {
  const cached = indexCache.get(snapshot);
  if (cached) return cached;

  const facetSets: Record<FacetKey, Map<string, Set<number>>> = {
    role: new Map(),
    country: new Map(),
    mode: new Map(),
    skill: new Map(),
  };
  for (const key of facetKeys) {
    const group = facetSets[key];
    for (const option of snapshot.facets[key]) {
      group.set(option.id, new Set(option.rows));
    }
  }

  const jobs = snapshot.jobs;
  const count = jobs.length;
  const lowerTitle = new Array<string>(count);
  const lowerCompany = new Array<string>(count);
  const publishedMs = new Array<number>(count);
  const newestOrder = new Array<number>(count);
  const oldestOrder = new Array<number>(count);

  for (let i = 0; i < count; i += 1) {
    const job = jobs[i];
    lowerTitle[i] = job.title.toLowerCase();
    lowerCompany[i] = job.company.toLowerCase();
    publishedMs[i] = Date.parse(job.published_at);
    newestOrder[i] = i;
    oldestOrder[i] = i;
  }

  const compareKeys = (a: string, b: string) => (a < b ? -1 : Number(a > b));
  newestOrder.sort((ia, ib) => (publishedMs[ib] - publishedMs[ia]) || compareKeys(jobs[ia].posting_key, jobs[ib].posting_key));
  oldestOrder.sort((ia, ib) => (publishedMs[ia] - publishedMs[ib]) || compareKeys(jobs[ia].posting_key, jobs[ib].posting_key));

  const built: SearchIndex = { facetSets, lowerTitle, lowerCompany, newestOrder, oldestOrder };
  indexCache.set(snapshot, built);
  return built;
}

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
  const index = getSearchIndex(snapshot);
  const selectedGroups = facetKeys.flatMap((key) => {
    if (state[key].length === 0) return [];
    const group = index.facetSets[key];
    const rowSets = state[key].map((id) => group.get(id) ?? emptySet);
    return [{ rowSets, matchAll: key === "skill" && state.skillMatch === "all" }];
  });
  const query = state.q.toLowerCase();
  const order = state.sort === "oldest" ? index.oldestOrder : index.newestOrder;
  const jobs = snapshot.jobs;
  const matches: Job[] = [];

  for (let i = 0; i < order.length; i += 1) {
    const jobIndex = order[i];
    const job = jobs[jobIndex];
    let ok = true;
    for (let g = 0; g < selectedGroups.length; g += 1) {
      const { rowSets, matchAll } = selectedGroups[g];
      if (matchAll) {
        for (let r = 0; r < rowSets.length; r += 1) {
          if (!rowSets[r].has(job.row_id)) { ok = false; break; }
        }
      } else {
        let any = false;
        for (let r = 0; r < rowSets.length; r += 1) {
          if (rowSets[r].has(job.row_id)) { any = true; break; }
        }
        if (!any) ok = false;
      }
      if (!ok) break;
    }
    if (ok && (!query || index.lowerTitle[jobIndex].includes(query) || index.lowerCompany[jobIndex].includes(query))) {
      matches.push(job);
    }
  }

  const pages = Math.max(1, Math.ceil(matches.length / pageSize));
  const page = Math.min(state.page, pages);
  return { jobs: matches.slice((page - 1) * pageSize, page * pageSize), page, pages };
}

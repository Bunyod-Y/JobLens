"use client";

import { BriefcaseBusiness, ChevronDown, MapPin, Search } from "lucide-react";
import { useRouter, useSearchParams } from "next/navigation";
import type { FormEvent } from "react";
import { pilotOptions } from "@/lib/pilot";
import { parseSearch, searchHref, type SearchState } from "@/lib/search";

function choiceLabel(key: "role" | "country", value: string) {
  return pilotOptions[key].find(({ id }) => id === value)?.label ?? value.replaceAll("_", " ");
}

export function HeroSearchForm({ state, onSubmit }: { state: SearchState; onSubmit?: (event: FormEvent<HTMLFormElement>) => void }) {
  return (
    <form className="hero-search" action="/jobs" onSubmit={onSubmit} aria-label="Find data jobs">
      {(["role", "country"] as const).map((key) => {
        const chosen = state[key];
        const selected = chosen.join(",");
        const selectId = `hero-${key}`;
        const Icon = key === "role" ? BriefcaseBusiness : MapPin;
        return (
          <div className="hero-field" key={key}>
            <Icon aria-hidden="true" size={22} />
            <label htmlFor={selectId}>{key === "role" ? "Role" : "Country"}</label>
            <select id={selectId} name={key} defaultValue={selected}>
              <option value="">{key === "role" ? "Any role" : "Any country"}</option>
              {pilotOptions[key].map(({ id, label }) => <option key={id} value={id}>{label}</option>)}
              {selected && !pilotOptions[key].some(({ id }) => id === selected) && (
                <option value={selected}>{chosen.map((id) => choiceLabel(key, id)).join(", ")}</option>
              )}
            </select>
            <ChevronDown aria-hidden="true" size={18} />
          </div>
        );
      })}
      <button type="submit" className="button button-primary">
        <Search aria-hidden="true" size={20} /> Explore jobs
      </button>
    </form>
  );
}

export function HeroSearch() {
  const router = useRouter();
  const query = useSearchParams().toString();
  const state = parseSearch(query);

  return <HeroSearchForm key={query} state={state} onSubmit={(event) => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const role = String(data.get("role") ?? "").split(",").filter(Boolean);
    const country = String(data.get("country") ?? "").split(",").filter(Boolean);
    const changed = role.join(",") !== state.role.join(",") || country.join(",") !== state.country.join(",");
    router.push(searchHref("/jobs", { ...state, role, country, page: changed ? 1 : state.page }));
  }} />;
}

"use client";

import Link from "next/link";
import { usePathname, useSearchParams } from "next/navigation";
import { parseSearch, searchHref } from "@/lib/search";

const links = [
  { path: "/", label: "Home" },
  { path: "/jobs", label: "Jobs" },
  { path: "/how-it-works", label: "How It Works" },
  { path: "/about", label: "About" },
] as const;

export function Navigation({ pathname, query = "" }: { pathname?: string; query?: string }) {
  const search = parseSearch(query);
  return (
    <header className="site-header">
      <div className="shell header-inner">
        <Link className="wordmark" href={searchHref("/", search)} aria-label="JobLens home" prefetch={false}>
          <span className="brand-icon" aria-hidden="true" />JobLens
        </Link>
        <nav className="site-nav" aria-label="Main navigation">
          {links.map(({ path, label }) => (
            <Link key={path} href={path === "/" || path === "/jobs" ? searchHref(path, search) : path} prefetch={false}
              aria-current={pathname === path ? "page" : undefined}>
              {label}
            </Link>
          ))}
        </nav>
      </div>
    </header>
  );
}

export function ConnectedNavigation() {
  const pathname = usePathname();
  const query = useSearchParams().toString();
  return <Navigation pathname={pathname} query={query} />;
}

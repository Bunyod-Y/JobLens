import type { Metadata } from "next";
import { ArrowRight, Database, Layers, Search } from "lucide-react";
import Link from "next/link";
import { Suspense } from "react";
import { HeroSearch, HeroSearchForm } from "@/components/hero-search";
import { emptySearch } from "@/lib/search";

export const metadata: Metadata = {
  alternates: { canonical: "/" },
  verification: { google: "ohMqqoDhM8rC8_LpaSO0SLok_pZILFfqT-td7KR0Zn0" },
};

export default function Home() {
  return (
    <>
      <section className="home-hero">
        <div className="shell hero-content">
          <h1>Which data job<br /> fits your <em>skills?</em></h1>
          <p className="hero-description">Start with a role and country, then filter by skill.</p>
          <Suspense fallback={<HeroSearchForm state={emptySearch} />}><HeroSearch /></Suspense>
          <p className="preview-note">Preview: no job listings are published yet.</p>
        </div>
      </section>
      <section className="shell home-architecture" aria-labelledby="architecture-title">
        <div className="architecture-flow" aria-hidden="true">
          <Database /><ArrowRight /><Layers /><ArrowRight /><Search />
        </div>
        <div>
          <h2 id="architecture-title">From source to search</h2>
          <p>See how we plan to publish approved listings and how search works in your browser.</p>
        </div>
        <Link href="/how-it-works" className="architecture-link">
          Explore the architecture <ArrowRight size={18} aria-hidden="true" />
        </Link>
      </section>
    </>
  );
}

import Link from "next/link";
import { Suspense } from "react";
import { HeroSearch, HeroSearchForm } from "@/components/hero-search";
import { emptySearch } from "@/lib/search";

export default function Home() {
  return (
    <>
      <section className="home-hero">
        <div className="shell hero-inner">
          <div className="hero-art" aria-hidden="true"><span /><span /><span /><i /></div>
          <div className="hero-content">
            <p className="section-label"><span /> Find data jobs</p>
            <h1>Which data job<br className="hero-break" /> fits your <em>skills?</em></h1>
            <p className="hero-description">Choose a role and country to explore data jobs. Narrow your search by skills and go directly to the original listing.</p>
            <Suspense fallback={<HeroSearchForm state={emptySearch} />}><HeroSearch /></Suspense>
          </div>
        </div>
      </section>
      <section className="shell home-architecture" aria-labelledby="architecture-title">
        <div className="architecture-card">
          <div>
            <h2 id="architecture-title">From source to search</h2>
            <p>See how JobLens plans to publish approved listings as snapshots you can filter right in your browser.</p>
          </div>
          <Link href="/how-it-works" className="button button-secondary">Explore the architecture <span aria-hidden="true">↗</span></Link>
        </div>
      </section>
    </>
  );
}

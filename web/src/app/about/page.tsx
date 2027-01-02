import type { Metadata } from "next";
import Link from "next/link";

export const metadata: Metadata = { title: "About" };

export default function About() {
  return (
    <div className="shell content-page">
      <h1>About JobLens</h1>
      <p className="page-intro">JobLens is an open-source data engineering project by Bunyod Yoqubov. It helps people explore data roles by country and skill and find the original job postings.</p>
      <section className="prose-section">
        <h2>Current status</h2>
        <p>This preview may display invented job listings exported by our private Databricks test pipeline. These are demonstrations, not real vacancies.</p>
      </section>
      <section className="prose-section">
        <h2>Planned coverage</h2>
        <p>The first pilot is planned for Data Engineer roles in the United Kingdom. Live coverage depends on permission to publish the source listings.</p>
      </section>
      <section className="prose-section">
        <h2>Using JobLens</h2>
        <p>You can browse the demo without an account. Applications will be available once real listings are approved and published. Share a search by copying its URL.</p>
      </section>
      <section className="prose-section">
        <h2>Picture</h2>
        <p>The drawing of London on the home page was made with ChatGPT.</p>
      </section>
      <div className="button-group">
        <Link className="button button-primary" href="/how-it-works">How it works <span aria-hidden="true">→</span></Link>
        <a className="button button-secondary" href="https://github.com/Bunyod-Y">Bunyod on GitHub <span aria-hidden="true">↗</span></a>
      </div>
    </div>
  );
}

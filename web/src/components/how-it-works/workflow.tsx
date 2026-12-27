"use client";

import { Check, ChevronLeft, ChevronRight, MousePointerClick, Pause, Play, Search, SlidersHorizontal, X } from "lucide-react";
import { useEffect, useMemo, useRef, useState, type CSSProperties, type ReactNode } from "react";
import {
  connections, dashboard, jobs, layerCue, layout, overview, platform, snapshot, sourceGroups, sources,
  stages, technologies, type ComponentInfo, type Source,
} from "./workflow.config";
import { LayerArt } from "./layer-art";
import { Streams } from "./streams";

function Examples({ values }: { values: string[] }) {
  return <span aria-hidden="true" className="jl-examples">
    {values.map(value => <span key={value}>{value}</span>)}
  </span>;
}

function Preview() {
  return (
    <span className="jl-preview" aria-hidden="true">
      <span className="jl-logo"><span className="brand-icon" />JobLens</span>
      <span className="jl-query"><Search size={13} /><Examples values={["Data analyst", "BI analyst", "Engineer"]} /><SlidersHorizontal size={12} /></span>
      <span className="jl-metric">Skill demand <small>Sample</small></span>
      <svg viewBox="0 0 160 46" fill="none">
        <defs>
          <linearGradient id="jl-area" x2="0" y2="1">
            <stop stopColor="#9760f8" stopOpacity=".5" /><stop offset="1" stopColor="#9760f8" stopOpacity="0" />
          </linearGradient>
        </defs>
        <path d="M0 10H160M0 25H160M0 40H160" stroke="#e2dcf1" strokeDasharray="3 3" />
        <path d="M1 40Q18 40 26 31T47 28T68 22T90 20T113 15T133 12T157 4V46H1Z" fill="url(#jl-area)" />
        <path className="jl-trend" d="M1 40Q18 40 26 31T47 28T68 22T90 20T113 15T133 12T157 4" stroke="#763fd1" strokeWidth="2.5" />
        <circle cx="157" cy="4" r="3" fill="#763fd1" />
      </svg>
      {["SQL", "Python"].map((skill, i) =>
        <span key={skill} className="jl-skill">{skill}<span><i style={{ width: i ? "55%" : "84%" }} /></span></span>)}
    </span>
  );
}

function EngineMark() {
  return (
    <svg viewBox="0 0 40 42" width="38" height="40" stroke="#ff5540" strokeWidth="3.2" strokeLinejoin="round" fill="none" aria-hidden="true">
      <path d="M2 11L20 2L38 11L20 20Z M2 16V21L20 30L38 21V16 M2 26V31L20 40L38 31V26" />
    </svg>
  );
}

type Select = (part: ComponentInfo, className: string, children: ReactNode, style?: CSSProperties) => ReactNode;

function Engine({ node }: { node: Select }) {
  return (
    <div className="jl-engine jl-cue" data-port="engine">
      {node(platform, "jl-platform", <>
        <EngineMark /><span><strong>databricks</strong><small>Data Intelligence Engine</small></span>
      </>)}
      {node(jobs, "jl-jobs", <>
        <jobs.icon size={17} />{jobs.name}<span>Orchestration</span>
      </>)}
      <div className="jl-layers" data-port="layers">
        {stages.map((stage, index) =>
          node(stage, "jl-layer jl-cue", <>
            <span data-port={stage.id}><LayerArt art={stage.art} /></span>
            <span data-port={stage.id + "-label"}>
              <strong>{stage.name}</strong>
              <small>{stage.caption}</small>
              <Examples values={stage.examples} />
            </span>
          </>, { color: stage.stream.color, "--cue": layerCue(index) + "ms" } as CSSProperties)
        )}
      </div>
      <div className="jl-tools" data-port="tools">
        {technologies.map(tech => node(tech, "jl-tool", <><tech.icon size={18} />{tech.name}</>))}
      </div>
    </div>
  );
}

function SourceList({ group, node }: { group: Source[]; node: Select }) {
  return (
    <div className="jl-sources">
      {group.map((source, i) =>
        node(source, "jl-source jl-cue", <>
          <span className="jl-icon" style={{ color: source.stream.color }}><source.icon size={21} /></span>
          <span><strong>{source.name}</strong><small>{source.status}</small></span>
        </>, { animationDelay: i * 140 + "ms" })
      )}
    </div>
  );
}

export function Workflow({ config = sources }: { config?: Source[] }) {
  const groups = useMemo(() => sourceGroups(config), [config]);
  const root = useRef<HTMLDivElement>(null);
  const [page, setPage] = useState(0);
  const [selected, select] = useState<ComponentInfo>();
  const [hovered, hover] = useState<ComponentInfo>();
  const [above, setAbove] = useState(false);
  const [visible, setVisible] = useState(false);
  const [paused, setPaused] = useState(false);
  const [reduced, setReduced] = useState(false);
  const group = groups[page];
  const links = useMemo(() => connections(group ?? []), [group]);
  const detail = hovered ?? selected;

  useEffect(() => {
    const motion = window.matchMedia("(prefers-reduced-motion: reduce)");
    let inside = false;
    const sync = () => {
      setVisible(inside && !document.hidden);
      setReduced(motion.matches);
    };
    const observer = new IntersectionObserver(([entry]) => {
      inside = entry.isIntersecting;
      sync();
    });
    observer.observe(root.current!);
    document.addEventListener("visibilitychange", sync);
    motion.addEventListener("change", sync);
    sync();
    return () => {
      observer.disconnect();
      motion.removeEventListener("change", sync);
      document.removeEventListener("visibilitychange", sync);
    };
  }, []);

  function placeDetails(target: HTMLElement) {
    const rect = target.getBoundingClientRect();
    const clearance = target.closest(".jl-canvas")!.clientWidth < layout.compactWidth ? 190 : 135;
    setAbove(rect.bottom > window.innerHeight - clearance && rect.top > clearance);
  }

  const node: Select = (part, className, children, style) => (
    <button key={part.id} type="button" className={className} style={style}
      data-part={part.id} data-status={part.status}
      data-port={"art" in part || part === platform ? undefined : part.id}
      aria-label={`${part.name}, ${part.status}`} aria-pressed={selected === part}
      onPointerEnter={event => {
        if (event.pointerType === "mouse") {
          placeDetails(event.currentTarget);
          hover(part);
        }
      }}
      onPointerLeave={() => hover(undefined)}
      onFocus={event => {
        if (event.currentTarget.matches(":focus-visible")) {
          placeDetails(event.currentTarget);
          hover(part);
        }
      }}
      onBlur={() => hover(undefined)}
      onClick={event => {
        placeDetails(event.currentTarget);
        hover(undefined);
        select(selected === part ? undefined : part);
      }}>
      {children}
    </button>
  );
  function close() {
    select(undefined);
    hover(undefined);
  }

  return (
    <section className="jl-workflow" aria-label="JobLens target architecture"
      data-playing={visible && !paused && !reduced}
      onKeyDown={event => { if (event.key === "Escape") close(); }}>
      <div className="jl-toolbar">
        <h2><overview.icon size={17} />{overview.name}</h2>
        <span>Illustrative data</span>
        <button type="button" className="jl-pause" disabled={reduced}
          aria-label={reduced ? "Reduced motion" : paused ? "Resume animation" : "Pause animation"}
          onClick={() => setPaused(!paused)}>
          {paused ? <Play size={14} /> : <Pause size={14} />}
          {reduced ? "Static" : paused ? "Resume" : "Pause"}
        </button>
      </div>
      {groups.length > 1 && <div className="jl-groups">
        <button aria-label="Previous sources" disabled={!page} onClick={() => { close(); setPage(page - 1); }}><ChevronLeft /></button>
        Sources {page + 1} / {groups.length}
        <button aria-label="Next sources" disabled={page === groups.length - 1} onClick={() => { close(); setPage(page + 1); }}><ChevronRight /></button>
      </div>}
      <div className="jl-canvas" ref={root}>
        <SourceList group={group ?? []} node={node} />
        <Engine node={node} />
        <div className="jl-output">
          {node(snapshot, "jl-snapshot jl-cue", <>
            <span className="jl-document"><snapshot.icon size={35} /><Check size={16} /></span>
            <span><strong>{snapshot.name}</strong><small><Examples values={["Pack files", "Check fields", "Validated"]} /></small></span>
          </>)}
          {node(dashboard, "jl-dashboard jl-cue", <Preview />)}
        </div>
        <Streams root={root} links={links} />
      </div>
      <div className="jl-slot" data-edge={detail ? above ? "top" : "bottom" : undefined}>
        <div className="jl-details" data-open={!!detail}>
          {detail ? <detail.icon aria-hidden="true" /> : <MousePointerClick aria-hidden="true" />}
          <div aria-live="polite" aria-atomic="true">
            {detail ? <>
              <strong>{detail.name}</strong> <span>{detail.status}</span>
              <p>{detail.description}</p>
            </> : <>
              <strong>Explore the workflow</strong>
              <p>Select a component to see what it does.</p>
            </>}
          </div>
          {selected && <button type="button" aria-label="Close details" onClick={close}><X size={19} /></button>}
        </div>
      </div>
    </section>
  );
}

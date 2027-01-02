import { connection } from "next/server";
import { validateDemoFiles } from "@/lib/demo";

const headers = {
  "Cache-Control": "no-store, max-age=0",
  "Content-Type": "application/json; charset=utf-8",
  "X-Robots-Tag": "noindex",
};

function missing() { return new Response(null, { status: 404, headers }); }

export async function GET(request: Request) {
  await connection();
  const path = new URL(request.url).pathname;
  if (!/^\/data\/(current\.json|v\/gold_[a-f0-9]{32}\/(manifest|jobs|facets)\.json)$/.test(path)) return missing();
  const id = process.env.JOBLENS_DEMO_CONFIG_ID;
  const token = process.env.JOBLENS_DEMO_CONFIG_TOKEN;
  if (!id || !token) return missing();
  try {
    const response = await fetch(`https://global-config.vercel.com/${encodeURIComponent(id)}/item/snapshot`, {
      headers: { Authorization: `Bearer ${token}` },
      cache: "no-store", redirect: "error", signal: AbortSignal.timeout(5000),
    });
    if (response.status === 404) return missing();
    if (!response.ok) throw new Error("Demo storage unavailable");
    const files = await validateDemoFiles(await response.json());
    if (!files || !Object.hasOwn(files, path)) return missing();
    return new Response(files[path], { headers });
  } catch {
    return new Response(null, { status: 503, headers });
  }
}

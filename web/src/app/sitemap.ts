import type { MetadataRoute } from "next";

export default function sitemap(): MetadataRoute.Sitemap {
  // The Jobs catalogue is a preview and not yet indexable.
  return ["/", "/about", "/how-it-works", "/privacy"].map((path) => ({
    url: new URL(path, "https://joblens.online").href,
  }));
}

export const demoSections = [
  { name: "Release comparison", icon: "activity", href: "/demo" },
  { name: "Failed trace", icon: "traces", href: "/demo/trace" },
  { name: "Saved investigation", icon: "incidents", href: "/demo/investigation" },
  { name: "Failure groups", icon: "activity", href: "/demo/failures" }
] as const;

export function isRecordedPage(path: string) {
  return path === "/demo" || path.startsWith("/demo/");
}

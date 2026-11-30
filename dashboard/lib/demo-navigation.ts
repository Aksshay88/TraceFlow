export const demoSections = [
  { name: "Release comparison", icon: "activity", href: "/demo" },
  { name: "Failed trace", icon: "traces", href: "/demo/trace" },
  { name: "Saved investigation", icon: "incidents", href: "/demo/investigation" }
] as const;

export function isRecordedPage(path: string) {
  return demoSections.some(section => section.href === path);
}

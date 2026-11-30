"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { Icon, type IconName } from "./icon";
import { demoSections, isRecordedPage } from "../lib/demo-navigation";

const sections: {name: string; icon: IconName; href: string}[] = [
  {name: "Overview", icon: "overview", href: "/overview"},
  {name: "Traces", icon: "traces", href: "/"},
  {name: "Services", icon: "services", href: "/services"},
  {name: "Dependencies", icon: "services", href: "/dependencies"},
  {name: "Releases", icon: "activity", href: "/releases"},
  {name: "Incidents", icon: "incidents", href: "/incidents"}
];

export function Navigation() {
  const path = usePathname();
  const recorded = isRecordedPage(path);
  const links = recorded ? demoSections : sections;
  return <aside className="sidebar">
    <Link className="brand" href={recorded ? "/demo" : "/overview"}><span className="brand-mark"><Icon name="activity" /></span>TraceFlow</Link>
    <nav aria-label={recorded ? "Recorded demo" : "Main"}>{links.map(({name, icon, href}) => {
      const detail = href === "/" ? path.startsWith("/traces/") : href !== "/demo" && path.startsWith(href + "/");
      return <Link key={name} href={href} aria-current={path === href ? "page" : detail ? "location" : undefined}><Icon name={icon}/>{name}</Link>;
    })}</nav>
  </aside>;
}

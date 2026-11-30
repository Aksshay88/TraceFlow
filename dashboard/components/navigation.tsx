"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { Icon, type IconName } from "./icon";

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
  return <aside className="sidebar">
    <Link className="brand" href="/overview"><span className="brand-mark"><Icon name="activity" /></span>TraceFlow</Link>
    <nav aria-label="Main">{sections.map(({name, icon, href}) => {
      const detail = href === "/" ? path.startsWith("/traces/") : path.startsWith(href + "/");
      return <Link key={name} href={href} aria-current={path === href ? "page" : detail ? "location" : undefined}><Icon name={icon}/>{name}</Link>;
    })}</nav>
  </aside>;
}

import Link from "next/link";
import type { ReactNode } from "react";
import "./style.css";

export const metadata = { title: "TraceFlow" };

export default function Layout({children}: {children: ReactNode}) {
  return <html lang="en"><body><header><Link href="/">TraceFlow</Link><nav aria-label="Main"><Link href="/overview">Overview</Link><Link href="/">Traces</Link><Link href="/services">Services</Link><Link href="/incidents">Incidents</Link></nav></header><main>{children}</main></body></html>;
}

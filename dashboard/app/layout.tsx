import type { ReactNode } from "react";
import { Navigation } from "../components/navigation";
import "./style.css";

export const metadata = { title: "TraceFlow" };

export default function Layout({children}: {children: ReactNode}) {
  return <html lang="en"><body>
    <a href="#content" className="skip">Skip to content</a>
    <Navigation/>
    <main id="content">{children}</main>
  </body></html>;
}

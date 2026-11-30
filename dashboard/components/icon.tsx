const paths = {
  overview: "M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z",
  traces: "M3 5h13 M7 10h14 M4 15h8 M10 20h9",
  services: "M8 3h8v6H8z M3 16h7v5H3z M14 16h7v5h-7z M12 9v4 M6.5 16v-3h11v3",
  incidents: "m12 3 9 16H3z M12 9v4 M12 16v.3",
  arrow: "M5 12h14 m-5-5 5 5-5 5",
  activity: "M2 12h5l3-8 4 16 3-8h5",
  search: "M16 10a6 6 0 1 1-12 0 6 6 0 0 1 12 0z m-2 5 6 6"
};

export type IconName = keyof typeof paths;

export function Icon({name}: {name: IconName}) {
  return <svg aria-hidden="true" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.65" strokeLinecap="round" strokeLinejoin="round"><path d={paths[name]} /></svg>;
}

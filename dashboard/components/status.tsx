export function Status({value}: {value: string}) {
  const tone = value === "ERROR" ? "failed" : value === "OK" ? "success" : "neutral";
  return <span className={"status " + tone}>{value}</span>;
}

import { createHash, timingSafeEqual } from "node:crypto";
import { NextRequest, NextResponse } from "next/server";

export function proxy(request: NextRequest) {
  const token = process.env.TRACEFLOW_API_TOKEN;
  const password = process.env.TRACEFLOW_VIEWER_PASSWORD;
  if (!token && !password) return NextResponse.next();

  const headers = { "Cache-Control": "private, no-store" };
  if (!token || !password) {
    return new NextResponse("Dashboard authentication is incomplete.", { status: 503, headers });
  }

  const authorization = request.headers.get("authorization") ?? "";
  const encoded = /^Basic ([A-Za-z0-9+/]+=*)$/i.exec(authorization)?.[1] ?? "";
  const actual = createHash("sha256").update(Buffer.from(encoded, "base64")).digest();
  const expected = createHash("sha256").update("viewer:" + password).digest();
  if (!timingSafeEqual(actual, expected)) {
    return new NextResponse("Viewer login required.", {
      status: 401,
      headers: { ...headers, "WWW-Authenticate": 'Basic realm="TraceFlow", charset="UTF-8"' }
    });
  }

  const response = NextResponse.next();
  response.headers.set("Cache-Control", headers["Cache-Control"]);
  return response;
}

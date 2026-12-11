import { NextRequest, NextResponse } from "next/server";

export const dynamic = "force-dynamic";

const ALLOWED_API_ROOTS = new Set([
  "health",
  "readiness",
  "overview",
  "weather",
  "air-quality",
  "cities",
  "compare",
  "history",
  "risk",
  "forecasts",
  "quality",
  "pipeline",
  "metabase",
]);

export async function GET(
  request: NextRequest,
  context: { params: Promise<{ path: string[] }> }
) {
  const { path: segments = [] } = await context.params;

  if (
    segments.length === 0 ||
    segments.some(
      (segment) =>
        !segment ||
        segment === "." ||
        segment === ".." ||
        segment.includes("\\") ||
        segment.includes("/")
    ) ||
    !ALLOWED_API_ROOTS.has(segments[0])
  ) {
    return NextResponse.json({ detail: "Invalid API path" }, { status: 400 });
  }

  const backendBase = (
    process.env.BACKEND_INTERNAL_URL || "http://127.0.0.1:8000"
  ).replace(/\/+$/, "");
  const encodedPath = segments.map((s) => encodeURIComponent(s)).join("/");
  const targetUrl = `${backendBase}/api/v1/${encodedPath}${request.nextUrl.search}`;

  try {
    const upstream = await fetch(targetUrl, {
      method: "GET",
      headers: { Accept: "application/json" },
      cache: "no-store",
      signal: AbortSignal.timeout(15000),
      redirect: "error",
    });
    const text = await upstream.text();
    return new NextResponse(text, {
      status: upstream.status,
      headers: {
        "Content-Type": upstream.headers.get("content-type") || "application/json",
        "Cache-Control": "no-store",
      },
    });
  } catch {
    return NextResponse.json(
      { detail: "The environmental intelligence API is temporarily unavailable." },
      { status: 502 }
    );
  }
}

import { NextRequest, NextResponse } from "next/server";

export const dynamic = "force-dynamic";

export async function GET(
  request: NextRequest,
  context: { params: { path: string[] } }
) {
  const segments = context.params?.path || [];
  if (segments.some((seg) => !seg || seg === "." || seg === ".." || seg.includes("\\"))) {
    return NextResponse.json({ detail: "Invalid API path" }, { status: 400 });
  }
  const backendBase = (process.env.BACKEND_INTERNAL_URL || "http://127.0.0.1:8000").replace(/\/+$/, "");
  const encodedPath = segments.map((s) => encodeURIComponent(s)).join("/");
  const targetUrl = `${backendBase}/api/v1/${encodedPath}${request.nextUrl.search}`;

  try {
    const upstream = await fetch(targetUrl, {
      method: "GET",
      headers: { Accept: "application/json" },
      cache: "no-store",
    });
    const text = await upstream.text();
    return new NextResponse(text, {
      status: upstream.status,
      headers: {
        "Content-Type": upstream.headers.get("content-type") || "application/json",
        "Cache-Control": "no-store",
      },
    });
  } catch (err) {
    const message = err instanceof Error ? err.message : "Backend API unreachable";
    return NextResponse.json(
      { detail: `Backend proxy error: ${message}` },
      { status: 502 }
    );
  }
}

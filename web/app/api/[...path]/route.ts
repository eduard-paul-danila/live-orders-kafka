// Passes /api/* to the NestJS API. Read at request time, so one image works in
// any environment, and the browser only ever talks to this origin.
const API_URL = process.env.API_URL ?? 'http://localhost:3001';

async function proxy(request: Request): Promise<Response> {
  const { pathname, search } = new URL(request.url);
  try {
    const upstream = await fetch(API_URL + pathname + search, {
      method: request.method,
      headers: { 'content-type': request.headers.get('content-type') ?? 'application/json' },
      body: request.method === 'POST' ? await request.text() : undefined,
      signal: request.signal,
      cache: 'no-store',
    });
    return new Response(upstream.body, {
      status: upstream.status,
      headers: {
        'content-type': upstream.headers.get('content-type') ?? 'application/json',
        'cache-control': 'no-cache, no-transform',
      },
    });
  } catch {
    return Response.json({ message: 'The API is not reachable' }, { status: 502 });
  }
}

export { proxy as GET, proxy as POST };

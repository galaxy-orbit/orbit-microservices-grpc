import { describe, test, expect, afterAll, spyOn } from 'bun:test';
import { connect, constants } from 'node:http2';
import { GrpcServer } from './grpc-server';
import { GrpcClient } from './grpc-client';

const servers: GrpcServer[] = [];
const clients: GrpcClient[] = [];

afterAll(async () => {
  for (const c of clients) await c.close().catch(() => {});
  for (const s of servers) await s.close().catch(() => {});
});

async function start(handlers: Record<string, (data: any, metadata?: any) => any>, options: any = {}) {
  const server = new GrpcServer({ host: '127.0.0.1', port: 0, ...options });
  for (const [pattern, handler] of Object.entries(handlers)) server.addHandler(pattern, handler);
  await server.listen();
  servers.push(server);
  return { server, port: (server as any).server.address().port as number };
}

function rawRequest(port: number, headers: Record<string, string>, body?: Buffer): Promise<{ headers: any; trailers: any; body: Buffer; status: number }> {
  return new Promise((resolve, reject) => {
    const session = connect(`http://127.0.0.1:${port}`);
    const req = session.request({
      [constants.HTTP2_HEADER_PATH]: headers[':path'],
      [constants.HTTP2_HEADER_METHOD]: headers[':method'] ?? 'POST',
      [constants.HTTP2_HEADER_CONTENT_TYPE]: headers['content-type'] ?? 'application/grpc+json',
      ...Object.fromEntries(Object.entries(headers).filter(([k]) => !k.startsWith(':') && k !== 'content-type')),
    });
    let resHeaders: any = {};
    let resTrailers: any = {};
    const chunks: Buffer[] = [];
    let status = 0;
    req.on('response', (h) => { resHeaders = h; status = Number(h[':status']); });
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('trailers', (t) => { resTrailers = t; });
    req.on('end', () => { session.close(); resolve({ headers: resHeaders, trailers: resTrailers, body: Buffer.concat(chunks), status }); });
    req.on('error', (err) => { session.close(); reject(err); });
    if (body) req.write(body);
    req.end();
  });
}

describe('GrpcServer — protocol validation and handlers', () => {
  test('rejects non-POST methods and non-gRPC content types', async () => {
    const { port } = await start({});
    const getRes = await rawRequest(port, { ':path': '/orbit.a/B', ':method': 'GET' });
    expect(getRes.status).toBe(200);
    expect(getRes.trailers['grpc-status']).toBe('12');
    expect(decodeURIComponent(String(getRes.trailers['grpc-message']))).toBe('Only POST method is supported');

    const badType = await rawRequest(port, { ':path': '/orbit.a/B', 'content-type': 'application/json' });
    expect(badType.trailers['grpc-status']).toBe('3');
    expect(decodeURIComponent(String(badType.trailers['grpc-message']))).toBe('Invalid content-type');
  });

  test('unknown methods and malformed payloads are handled gracefully', async () => {
    const { port } = await start({
      'svc/Echo': (data: any) => data,
    });
    const unknown = await rawRequest(port, { ':path': '/orbit.missing/Nope' });
    expect(unknown.trailers['grpc-status']).toBe('12');
    expect(String(unknown.trailers['grpc-message'])).toContain('Method%20not%20found');

    // Body shorter than the 5-byte gRPC prefix decodes to {}
    const shortFrame = await rawRequest(port, { ':path': '/orbit.svc/Echo' }, Buffer.from([0, 1, 2]));
    expect(shortFrame.trailers['grpc-status']).toBe('0');
    const shortBody = shortFrame.body.subarray(5).toString();
    expect(JSON.parse(shortBody)).toEqual({});

    // Body claiming more bytes than present also decodes to {}
    const lyingFrame = Buffer.from([0, 0, 0, 0, 50, 123, 125]);
    const truncated = await rawRequest(port, { ':path': '/orbit.svc/Echo' }, lyingFrame);
    expect(JSON.parse(truncated.body.subarray(5).toString())).toEqual({});

    // Invalid JSON payload is wrapped as { raw }
    const invalid = Buffer.concat([Buffer.from([0, 0, 0, 0, 3]), Buffer.from('abc')]);
    const rawResponse = await rawRequest(port, { ':path': '/orbit.svc/Echo' }, invalid);
    const rawBody = JSON.parse(rawResponse.body.subarray(5).toString());
    expect(rawBody.raw).toEqual({ type: 'Buffer', data: [97, 98, 99] });
  });

  test('metadata and JSON object patterns are parsed, malformed braces stay strings', async () => {
    let metadataSeen: any;
    const { port } = await start({
      [JSON.stringify({ service: 'Echo', rpc: 'Repeat' })]: (data: any, metadata: any) => {
        metadataSeen = metadata;
        return { repeated: data.word + data.word };
      },
    });
    const payload = Buffer.from(JSON.stringify({ word: 'x' }));
    const body = Buffer.concat([Buffer.from([0, 0, 0, 0, payload.length]), payload]);
    const res = await rawRequest(port, { ':path': '/orbit.Echo/Repeat', 'x-custom': 'yes' }, body);
    expect(JSON.parse(res.body.subarray(5).toString())).toEqual({ repeated: 'xx' });
    expect(metadataSeen['x-custom']).toBe('yes');
    expect(metadataSeen['grpc-status']).toBeUndefined();

    // A pattern that merely starts with '{' but is not valid JSON stays a plain string pattern
    const server2 = new GrpcServer({ host: '127.0.0.1', port: 0 });
    server2.addHandler('{not-json', () => 'ok');
    await server2.listen();
    servers.push(server2);
    const addr = (server2 as any).server.address();
    const res2 = await rawRequest(addr.port, { ':path': '/orbit.Default/{not-json' }, body);
    expect(JSON.parse(res2.body.subarray(5).toString())).toBe('ok');
  });

  test('bare string patterns use Default service and object pattern without method falls back to Unknown', async () => {
    const { port } = await start({
      'Ping': () => 'pong',
      [JSON.stringify({ service: 'Svc' })]: () => 'fallback',
    });
    const body = Buffer.concat([Buffer.from([0, 0, 0, 0, 2]), Buffer.from('{}')]);
    const ping = await rawRequest(port, { ':path': '/orbit.Default/Ping' }, body);
    expect(JSON.parse(ping.body.subarray(5).toString())).toBe('pong');
    const fallback = await rawRequest(port, { ':path': '/orbit.Svc/Unknown' }, body);
    expect(JSON.parse(fallback.body.subarray(5).toString())).toBe('fallback');
  });

  test('listen errors are logged and rethrown; missing credentials rejected', async () => {
    const errorSpy = spyOn(console, 'error').mockImplementation(() => {});
    const logSpy = spyOn(console, 'log').mockImplementation(() => {});
    try {
      const server = new GrpcServer({ host: '127.0.0.1', port: 0, insecure: false });
      await expect(server.listen()).rejects.toThrow('Either insecure:true or credentials must be provided');
      expect(errorSpy).toHaveBeenCalled();
      // bind on an in-use port triggers the listen error path
      const first = new GrpcServer({ host: '127.0.0.1', port: 0 });
      await first.listen();
      servers.push(first);
      const port = (first as any).server.address().port;
      const conflicting = new GrpcServer({ host: '127.0.0.1', port });
      await expect(conflicting.listen()).rejects.toThrow();
      await conflicting.close();
    } finally {
      errorSpy.mockRestore();
      logSpy.mockRestore();
    }
  });

  test('close is idempotent and resets listening state', async () => {
    const { server } = await start({ 'a/B': () => 1 });
    await server.close();
    await server.close();
    expect((server as any).methods.size).toBe(0);
  });
});

describe('GrpcClient — connection, publish, emit, and error paths', () => {
  test('connect reuses an existing session and close resets session', async () => {
    const { port } = await start({ 'math/Sum': (d: any) => ({ sum: d.a + d.b }) });
    const client = new GrpcClient({ host: '127.0.0.1', port });
    clients.push(client);
    await client.connect();
    await client.connect();
    expect((client as any).isConnected).toBe(true);
    expect(await client.send<{ sum: number }>('math/Sum', { a: 1, b: 2 })).toEqual({ sum: 3 });
    await client.close();
    expect((client as any).session).toBeNull();
    // close again without a session is a no-op
    await client.close();
  }, 20000);

  test('publish resolves callback on OK and reports gRPC errors via callback', async () => {
    const { port } = await start({
      'math/Sum': (d: any) => ({ sum: d.a + d.b }),
      'math/Fail': () => { throw new Error('handler exploded'); },
    });
    const client = new GrpcClient({ host: '127.0.0.1', port });
    clients.push(client);
    const okPacket = await new Promise<any>((resolve) => {
      (client as any).publish({ pattern: 'math/Sum', data: { a: 4, b: 5 } }, resolve);
    });
    expect(okPacket).toEqual({ response: { sum: 9 } });

    const errPacket = await new Promise<any>((resolve) => {
      (client as any).publish({ pattern: 'math/Fail', data: {} }, resolve);
    });
    expect(errPacket.err).toContain('handler exploded');
    // publish returns an unsubscribe no-op
    const unsubscribe = (client as any).publish({ pattern: 'math/Sum', data: {} }, () => {});
    expect(typeof unsubscribe).toBe('function');
    unsubscribe();
  }, 20000);

  test('publish surfaces connection failures through the callback', async () => {
    const client = new GrpcClient({ host: '127.0.0.1', port: 1, requestTimeout: 500 });
    clients.push(client);
    const packet = await new Promise<any>((resolve) => {
      (client as any).publish({ pattern: 'math/Sum', data: {} }, resolve);
    });
    expect(typeof packet.err).toBe('string');
    expect(packet.err.length).toBeGreaterThan(0);
  }, 15000);

  test('dispatchEvent sends an RPC and emit dispatches without waiting for a reply', async () => {
    const seen: any[] = [];
    const { port } = await start({ 'events/User': (d: any) => { seen.push(d); return 'ok'; } });
    const client = new GrpcClient({ host: '127.0.0.1', port });
    clients.push(client);
    client.emit('events/User', { id: 1 });
    await new Promise((r) => setTimeout(r, 150));
    expect(seen).toEqual([{ id: 1 }]);
    await (client as any).dispatchEvent({ pattern: 'events/User', data: { id: 2 } });
    expect(seen).toEqual([{ id: 1 }, { id: 2 }]);
  }, 20000);

  test('send timeout and server error become rejected promises; requestTimeout is honored', async () => {
    const { port } = await start({
      'slow/Op': () => new Promise((r) => setTimeout(() => r('late'), 200)),
      'err/Op': () => { throw new Error('bad op'); },
    });
    const client = new GrpcClient({ host: '127.0.0.1', port, requestTimeout: 50 });
    clients.push(client);
    await expect(client.send('slow/Op', {})).rejects.toThrow('Request timeout');

    const client2 = new GrpcClient({ host: '127.0.0.1', port });
    clients.push(client2);
    await expect(client2.send('err/Op', {})).rejects.toThrow('bad op');
  }, 20000);

  test('dispatchEvent without an active connection auto-connects', async () => {
    const seen: any[] = [];
    const { port } = await start({ 'events/Auto': (d: any) => { seen.push(d); return true; } });
    const client = new GrpcClient({ host: '127.0.0.1', port });
    clients.push(client);
    await (client as any).dispatchEvent({ pattern: 'events/Auto', data: { auto: true } });
    expect(seen).toEqual([{ auto: true }]);
  }, 20000);

  test('insecure:false with credentials accepts inline Buffers (and reads files when paths are given)', async () => {
    // Generate a self-signed cert with openssl in a temp dir if available
    const { execFileSync } = await import('node:child_process');
    const { mkdtempSync, readFileSync, rmSync } = await import('node:fs');
    const { tmpdir } = await import('node:os');
    const { join } = await import('node:path');
    const dir = mkdtempSync(join(tmpdir(), 'orbit-grpc-'));
    try {
      execFileSync('openssl', [
        'req', '-x509', '-newkey', 'rsa:2048', '-keyout', join(dir, 'key.pem'),
        '-out', join(dir, 'cert.pem'), '-days', '1', '-nodes',
        '-subj', '/CN=localhost',
      ], { stdio: 'ignore' });
      const key = readFileSync(join(dir, 'key.pem'));
      const cert = readFileSync(join(dir, 'cert.pem'));
      const server = new GrpcServer({ host: '127.0.0.1', port: 0, insecure: false, credentials: { key, cert } });
      server.addHandler('secure/Ping', () => 'pong');
      await server.listen();
      servers.push(server);
      const port = (server as any).server.address().port;
      expect(port).toBeGreaterThan(0);
      await server.close();

      // File-path credentials branch too
      const server2 = new GrpcServer({
        host: '127.0.0.1', port: 0, insecure: false,
        credentials: { key: join(dir, 'key.pem'), cert: join(dir, 'cert.pem') },
      });
      await server2.listen();
      servers.push(server2);
      await server2.close();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, 30000);
});

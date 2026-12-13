import { ApiError, store } from './store.mjs';

const maxRpcBytes = 1024 * 1024;
const maxBlobBytes = 16 * 1024 * 1024;
const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

export default {
  async fetch(request, env) {
    try {
      if (!(await isAuthorized(request, env.BEEHIVE_CLOUD_TOKEN))) {
        return Response.json({ error: 'unauthorized' }, { status: 401 });
      }
      const path = new URL(request.url).pathname;
      if (path === '/v1/store' && request.method === 'POST') {
        let body;
        try {
          body = JSON.parse(decoder.decode(await readBody(request, maxRpcBytes)));
        } catch (error) {
          if (error instanceof ApiError) throw error;
          throw new ApiError('invalid', 'invalid JSON request');
        }
        return Response.json({ ok: await store(env.DB, body) });
      }
      const blob = /^\/v1\/blobs\/([0-9a-f]{64})$/.exec(path);
      if (blob && request.method === 'PUT') {
        const bytes = await readBody(request, maxBlobBytes);
        const digest = await crypto.subtle.digest('SHA-256', bytes);
        if (hex(digest) !== blob[1]) throw new ApiError('invalid', 'blob digest mismatch');
        await env.BLOBS.put(blob[1], bytes);
        return new Response(null, { status: 204 });
      }
      if (blob && request.method === 'GET') {
        const object = await env.BLOBS.get(blob[1]);
        if (!object) return Response.json({ error: 'not_found' }, { status: 404 });
        return new Response(object.body, {
          headers: { 'content-type': 'application/octet-stream', 'content-length': `${object.size}` },
        });
      }
      return Response.json({ error: 'not_found' }, { status: 404 });
    } catch (error) {
      if (error instanceof ApiError) {
        return Response.json({ error: error.code, message: error.message }, { status: error.status });
      }
      console.error('Beehive storage operation failed', error);
      return Response.json({ error: 'backend', message: 'storage operation failed' }, { status: 500 });
    }
  },
};

async function isAuthorized(request, secret) {
  const authorization = request.headers.get('authorization');
  if (typeof secret !== 'string' || !secret || !authorization?.startsWith('Bearer ')) return false;
  const [received, expected] = await Promise.all([
    crypto.subtle.digest('SHA-256', encoder.encode(authorization.slice(7))),
    crypto.subtle.digest('SHA-256', encoder.encode(secret)),
  ]);
  return crypto.subtle.timingSafeEqual(received, expected);
}

async function readBody(request, maxBytes) {
  if (Number(request.headers.get('content-length')) > maxBytes) {
    throw new ApiError('invalid', 'request body too large', 413);
  }
  if (!request.body) return new Uint8Array();
  const reader = request.body.getReader();
  const chunks = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > maxBytes) {
        await reader.cancel();
        throw new ApiError('invalid', 'request body too large', 413);
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const bytes = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return bytes;
}

function hex(bytes) {
  return Array.from(new Uint8Array(bytes), (byte) => byte.toString(16).padStart(2, '0')).join('');
}

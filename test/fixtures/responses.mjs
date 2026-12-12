import { createResponsesAuto } from '../../src/engine.mjs';

const url = 'https://gateway.example/v1/responses';
const model = 'arbitrary-vision-model';
const meta = { provider: 'fixture', model, sessionId: 'session-a' };
const user = text => ({ role: 'user', content: [{ type: 'input_text', text }] });
const assistant = text => ({ type: 'message', role: 'assistant', content: [{ type: 'output_text', text }] });
const initial = [user('Read these images'), { role: 'user', content: [{ type: 'input_image', image_url: 'data:image/png;base64,aW1hZ2U=' }] }];
const base = input => ({ model, input, store: false, stream: false, prompt_cache_key: 'session-a', reasoning: { effort: 'low' } });
const response = (id, output = [assistant('OK')], extra = {}) => ({ id, status: 'completed', store: true, output, ...extra });
const json = value => new Response(JSON.stringify(value), { headers: { 'content-type': 'application/json' } });
const sse = value => new Response(`data: ${JSON.stringify({ type: 'response.completed', response: value })}\n\n`, { headers: { 'content-type': 'text/event-stream' } });
async function fixture(handler, readback = value => value, options = {}) {
  const calls = [], reads = [], stored = new Map();
  const send = async (input, init) => {
    const r = new Request(input, init);
    if (r.method === 'GET') {
      reads.push(r);
      const value = stored.get(decodeURIComponent(new URL(r.url).pathname.split('/').at(-1)));
      return value ? readback(structuredClone(value), r) : Response.json({}, { status: 404 });
    }
    const body = JSON.parse(await r.text());
    calls.push({ url: r.url, body, headers: r.headers });
    const result = handler ? await handler(body, calls.length, r) : json(response('r' + calls.length));
    const content = await result.clone().text();
    try {
      const value = result.headers.get('content-type')?.includes('text/event-stream')
        ? content.split('\n').filter(line => line.startsWith('data:')).map(line => JSON.parse(line.slice(5))).find(e => e.type === 'response.completed')?.response
        : JSON.parse(content);
      if (value?.id) stored.set(value.id, value);
    } catch {}
    return result;
  };
  const engine = await createResponsesAuto({ fetchImpl: send, ...options });
  const call = async (body, scope = meta, headers = {}, address = url) => {
    const result = await engine.fetchFor({ piResponsesURL: address, ...scope })(address, { method: 'POST', headers: { 'content-type': 'application/json', authorization: 'Bearer fixture-a', ...headers }, body: JSON.stringify(body) });
    return result.headers.get('content-type')?.includes('text/event-stream') ? result.text() : result.json();
  };
  return { engine, calls, reads, call, send };
}

export { assistant, base, fixture, initial, json, meta, model, response, sse, url, user };

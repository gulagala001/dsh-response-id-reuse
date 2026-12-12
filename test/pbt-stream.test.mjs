import test from 'node:test';
import assert from 'node:assert/strict';
import { ContinuationHealth, sseEvents } from '../src/recovery.mjs';
import { createResponsesAuto } from '../src/engine.mjs';
import { nativeReplayHistory, replayInput } from '../src/replay.mjs';

const bytes = text => new TextEncoder().encode(text);
const completion = id => ({ type: 'response.completed', response: { id, store: true, status: 'completed', output: [] } });
const split = (array, at) => [array.subarray(0, at), array.subarray(at)];

// f9acdfed, aec41457. Transport chunking is independent of event boundaries.
test('every byte split and SSE line ending decodes the same logical events, with or without a final delimiter', () => {
  const first = { type: 'response.output_text.delta', delta: '中文 😀\nmore' };
  const expected = [first, completion('next'), { type: 'sse.done' }];
  for (const newline of ['\n', '\r', '\r\n']) for (const final of [false, true]) {
    const wire = bytes([': comment', 'id: 1', 'data: {"type":"response.output_text.delta",', 'data: "delta":"中文 😀\\nmore"}', '',
      'data: ' + JSON.stringify(expected[1]), '', 'data: [DONE]', ...(final ? ['', ''] : [])].join(newline));
    for (let i = 0; i <= wire.length; i++) {
      const decoder = new TextDecoder(), parser = sseEvents(), observed = [];
      for (const piece of split(wire, i)) observed.push(...parser.push(decoder.decode(piece, { stream: true })));
      observed.push(...parser.push(decoder.decode(), true));
      assert.deepEqual(observed, expected, JSON.stringify({ newline, final, i }));
      assert.equal(parser.size, 0);
    }
  }
});

test('reset discards fragments and non-event JSON without corrupting later events', () => {
  const event = completion('local');
  for (const prefix of ['data: {', 'data: 1\r', 'data: []\r\n', 'data: false\n', 'data: broken\n']) {
    const parser = sseEvents();
    parser.push(prefix);
    parser.reset();
    assert.equal(parser.size, 0);
    const stream = 'data: null\n\ndata: 42\n\ndata: "not an event"\n\ndata: ' + JSON.stringify(event);
    assert.deepEqual(parser.push(stream, true), [event]);
  }
});

// A transport trailer must never change the first terminal result. The
// observer is passive: the caller always receives the original response.
test('the first terminal event decides continuation regardless of transport chunk boundaries', async () => {
  const completed = completion('one'), failed = { type: 'response.failed' };
  for (const terminal of [completed, failed]) for (const type of ['text/event-stream', 'Text/Event-Stream; charset=UTF-8']) {
    const frames = [null, terminal, terminal === completed ? failed : completed, '[DONE]'].map(value =>
      'data: ' + (typeof value === 'string' ? value : JSON.stringify(value)) + '\n\n');
    const wire = frames.join('');
    for (const boundary of [0, frames[0].length, frames[0].length + frames[1].length, wire.length]) {
      const engine = await createResponsesAuto({ fetchImpl: async () => new Response(new ReadableStream({
        start(controller) {
          for (const chunk of split(bytes(wire), boundary)) if (chunk.length) controller.enqueue(chunk);
          controller.close();
        },
      }), { headers: { 'Content-Type': type } }) });
      try {
        const post = engine.fetchFor({ provider: 'fixture', model: 'demo', sessionId: 'one' });
        const response = await post('https://fixture.invalid/responses', { method: 'POST',
          body: JSON.stringify({ model: 'demo', stream: true, input: [{ role: 'user', content: 'synthetic' }] }) });
        assert.equal(await response.text(), wire);
        assert.equal(engine.inspect().activeChains, terminal === completed ? 1 : 0);
      } finally { await engine.close(); }
    }
  }
});

// 40961958, 6b18bd0b. Only one caller owns a recovery attempt and the
// owner cannot be changed by receipts from an expired attempt.
test('all cooldown boundaries and stale completion orders preserve the live probe', () => {
  for (const cooldownMs of [1, 5, 25, 64]) for (const wait of [2, 9, 50]) for (const order of [
    ['success', 'fail', 'release'], ['fail', 'success', 'release'], ['release', 'success', 'fail'],
  ]) {
    let time = 0;
    const h = new ContinuationHealth({ now: () => time, cooldownMs, minWaitMs: 1, maxWaitMs: wait, maxCooldownMs: 100 });
    const route = h.route('demo', {});
    h.fail(h.enter(route));
    time = cooldownMs - 1;
    assert.equal(h.enter(route), null);
    time++;
    const prior = h.enter(route);
    time += wait - 1;
    assert.equal(h.enter(route), null);
    time++;
    const active = h.enter(route);
    assert(active && active !== prior);
    for (const action of order) {
      h[action](prior);
      assert.equal(route.probe, active);
      assert.equal(h.enter(route), null);
    }
    h.fail(active);
    assert.equal(route.until, time + Math.min(2 * cooldownMs, 100));
    time = route.until;
    h.success(h.enter(route));
    assert.equal(h.inspect()[0].state, 'healthy');
    for (const latency of [0, 1, wait, 2000, Number.NaN, -3, Infinity]) {
      h.sample(route, latency);
      assert(h.budget(route) >= 1 && h.budget(route) <= wait);
    }
  }
});

// 159a6ad5, d9178996. Only exact, confirmed native history can affect
// replay. A second projection is idempotent and the original stays intact.
test('replay projection requires matching native provenance and preserves unrelated input', () => {
  for (const matching of [true, false]) for (const encrypted of [true, false]) for (const mode of ['native', 'omit-plain', undefined]) {
    const reasoning = { type: 'reasoning', id: 'id-1', summary: [{ type: 'summary_text', text: 'synthetic' }],
      ...(encrypted ? { encrypted_content: 'opaque-fixture' } : {}) };
    const blocks = [{ type: 'reasoning', thinkingSignature: JSON.stringify(reasoning) }, { type: 'text' }];
    const history = nativeReplayHistory({ model: 'm', provider: 'p', messages: [{ role: 'assistant',
      source: { model: 'm', provider: 'p', replayState: { blocks, response: { kind: 'pi-ai', version: 2, api: 'openai-responses',
        provider: 'p', model: matching ? 'm' : 'other', stopReason: 'stop', responseId: 'r' } } },
      content: [{ type: 'reasoning' }, { type: 'text' }] }] });
    const keep = [{ type: 'message', role: 'user', content: 'literal' }, { ...reasoning, id: 'unrelated' }];
    const input = [reasoning, ...keep], original = structuredClone(input);
    const result = replayInput(input, history, mode);
    assert.deepEqual(result, matching && !encrypted && mode === 'omit-plain' ? keep : input);
    assert.deepEqual(replayInput(result, history, mode), result);
    assert.deepEqual(input, original);
  }
});

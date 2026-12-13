import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import worker from '../src/index.mjs';
import { bindings, schema } from './bindings.mjs';

const message = (text) => ({ text });

function service() {
  const env = bindings();
  const url = 'https://beehive.test';
  return {
    request(path, method, body, authenticated = true) {
      return worker.fetch(new Request(url + path, {
        method, body, headers: authenticated ? { authorization: 'Bearer test-token' } : {},
      }), env);
    },
    async call(operation, args, status = 200) {
      const response = await this.request('/v1/store', 'POST', JSON.stringify({ operation, args }));
      const value = await response.json();
      assert.equal(response.status, status, JSON.stringify(value));
      return status === 200 ? value.ok : value.error;
    },
    submit(id, session = 'parent', key = id, due_at = null) {
      return this.call('submit', {
        submission: {
          task_id: id, session_id: session, source: 'test', idempotency_key: key,
          message: message('prompt'), due_at, config: { engine: 'mock' },
        },
        now: 0,
      });
    },
    claim(now) {
      return this.call('claim', { now, lease_for_ms: 10 });
    },
    complete(claim, now, disposition, extra = {}, status = 200) {
      return this.call('complete', {
        claim, now, outcome: { type: 'decision', decision: { disposition, ...extra } },
      }, status);
    },
    events(id) {
      return this.call('list_events', { id, after: 0, limit: 100 });
    },
    task(id) {
      return this.call('get_task', { id });
    },
  };
}

test('deployment migration matches the portable schema', () => {
  assert.equal(schema, readFileSync(new URL('../../crates/beehive-core/src/schema.sql', import.meta.url), 'utf8'));
});

test('bearer auth and content-addressed blob round trip', async () => {
  const api = service();
  assert.equal((await api.request('/v1/store', 'POST', '{}', false)).status, 401);
  assert.equal((await api.request('/v1/store', 'POST', '[')).status, 400);
  const key = '2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824';
  assert.equal((await api.request('/v1/blobs/' + key, 'GET')).status, 404);
  assert.equal((await api.request('/v1/blobs/' + key, 'PUT', 'invalid')).status, 400);
  assert.equal((await api.request('/v1/blobs/' + key, 'PUT', 'hello')).status, 204);
  const reply = await api.request('/v1/blobs/' + key, 'GET');
  assert.equal(reply.status, 200);
  assert.equal(await reply.text(), 'hello');
  const session = await api.call('import_session', {
    session: { id: 'imported' }, checkpoint: { key, media_type: 'text/plain', size: 5 }, now: 1,
  });
  assert.equal(session.revision, 1);
  assert.equal((await api.events('imported'))[0].kind.blob.key, key);
});

test('idempotency, session exclusion, expiration, and cancellation fence writes', async () => {
  const api = service();
  const ids = await Promise.all([api.submit('first', 'parent', 'stable'), api.submit('duplicate', 'parent', 'stable')]);
  assert.deepEqual(ids, ['first', 'first']);
  assert.equal(await api.submit('first', 'parent', 'stable'), 'first');
  assert.equal(await api.call('submit', {
    submission: {
      task_id: 'mismatched', session_id: 'ignored', source: 'test',
      idempotency_key: 'stable', message: message('prompt'),
    }, now: 0,
  }, 409), 'conflict');
  assert.equal(await api.call('get_session', { id: 'ignored' }), null);
  assert.deepEqual((await api.call('get_session', { id: 'parent' })).config, { engine: 'mock' });
  assert.equal(await api.submit('second', 'parent', 'second', 1), 'second');
  const first = await api.claim(0);
  assert.equal(first.wakeup.task_id, 'first');
  assert.equal(await api.claim(0), null);
  assert.equal((await api.task('first')).state, 'running');
  assert.equal(await api.call('renew', { claim: first, now: 1, lease_for_ms: 10 }), true);
  assert.equal(await api.claim(10), null);
  const second = await api.claim(11);
  assert.equal(second.wakeup.id, first.wakeup.id);
  assert.equal(second.wakeup.attempts, 2);
  assert.equal(await api.call('append', { claim: first, now: 11, kind: { type: 'progress', text: 'stale' } }), null);
  assert.equal(await api.complete(first, 11, { type: 'done', reply: message('ignored') }), false);
  assert.equal(await api.call('append', { claim: second, now: 11, kind: { type: 'input' } }, 400), 'invalid');
  const event = await api.call('append', { claim: second, now: 11, kind: { type: 'progress', text: 'working' } });
  assert.equal(event.sequence, 3);
  assert.equal((await api.task('first')).progress, 'working');
  assert.equal(await api.call('cancel_task', { id: 'first', now: 12 }), false);
  assert.equal(await api.call('cancel_task', { id: 'second', now: 12 }), true);
  assert.equal(await api.call('cancel_task', { id: 'second', now: 13 }), false);
  assert.equal(await api.complete(second, 13, { type: 'done' }), true);
  assert.equal((await api.task('first')).state, 'completed');
  assert.equal((await api.task('second')).state, 'cancelled');
  assert.equal(await api.claim(13), null);
});

test('atomic completion can fork, send, pause, and route child replies', async () => {
  const api = service();
  await api.submit('job');
  const parent = await api.claim(0);
  const child = { id: 'child', fork_at: 1, config: { engine: 'ignored' } };
  const create = { type: 'create', session: child };
  const send = { type: 'send', session_id: 'child', message: message('help') };
  const missing = { type: 'send', session_id: 'missing', message: message('bad destination') };
  assert.equal(await api.complete(parent, 1, { type: 'wait' }, {
    events: [{ type: 'progress', text: 'should roll back' }], actions: [create, send, missing],
  }, 400), 'invalid');
  assert.equal(await api.call('get_session', { id: 'child' }), null);
  assert.deepEqual((await api.events('parent')).map((event) => event.kind.type), ['input']);
  assert.equal(await api.complete(parent, 1, { type: 'wait' }, { actions: [create, send] }), true);
  assert.equal((await api.task('job')).state, 'waiting');
  const children = await api.call('list_children', { id: 'parent' });
  assert.deepEqual(children.map((session) => session.id), ['child']);
  assert.deepEqual(children[0].config, { engine: 'mock' });
  assert.deepEqual((await api.call('list_sessions', { after: 'child', limit: 10 })).map((session) => session.id), ['parent']);
  const history = await api.events('child');
  assert.deepEqual(history.map((event) => [event.session_id, event.sequence, event.kind.type]), [
    ['parent', 1, 'input'], ['child', 2, 'message'],
  ]);
  const nested = await api.claim(1);
  assert.equal(nested.wakeup.session_id, 'child');
  assert.equal(nested.wakeup.trigger_sequence, 2);
  assert.equal(nested.wakeup.task_id, null);
  assert.equal(await api.complete(nested, 2, { type: 'done', reply: message('child answer') }), true);
  const resumed = await api.claim(2);
  assert.equal(resumed.wakeup.session_id, 'parent');
  assert.equal(resumed.wakeup.task_id, null);
  assert.equal(await api.complete(resumed, 3, { type: 'done', reply: message('final answer') }, { reply_to: 'job' }), true);
  const task = await api.task('job');
  assert.equal(task.state, 'completed');
  assert.deepEqual(task.result, message('final answer'));
});

test('standalone wakes and transient failures become eligible at their due times', async () => {
  const api = service();
  await api.call('create_session', { session: { id: 'timer' }, now: 0 });
  const wake = await api.call('schedule_wake', { session_id: 'timer', reason: 'poll', due_at: 10, now: 0 });
  assert.equal(wake.state, 'pending');
  assert.equal(await api.claim(9), null);
  const attempt = await api.claim(10);
  assert.equal(attempt.wakeup.id, wake.id);
  assert.equal(await api.call('complete', {
    claim: attempt, now: 12, outcome: { type: 'retry', due_at: 20, error: 'temporary' },
  }), true);
  assert.equal(await api.claim(19), null);
  const retried = await api.claim(20);
  assert.equal(retried.wakeup.attempts, 2);
  assert.equal(await api.call('complete', {
    claim: retried, now: 21, outcome: { type: 'failed', error: 'permanent' },
  }), true);
  assert.deepEqual((await api.events('timer')).map((event) => event.kind.type), ['wake', 'retry', 'failed']);
});

test('waiting timer is replaced on an explicit reply and claims its waiting event', async () => {
  const api = service();
  await api.submit('waiting');
  const original = await api.claim(0);
  assert.equal(await api.complete(original, 1, { type: 'wait', until: 20 }), true);
  assert.equal((await api.task('waiting')).state, 'waiting');
  assert.equal(await api.call('cancel_task', { id: 'waiting', now: 1 }), false);
  await api.call('schedule_wake', { session_id: 'parent', reason: 'manual', due_at: 2, now: 2 });
  const manual = await api.claim(2);
  assert.equal(await api.complete(manual, 3, { type: 'wait', until: 30 }, { reply_to: 'waiting' }), true);
  assert.equal(await api.claim(20), null);
  const resume = await api.claim(30);
  assert.equal(resume.wakeup.task_id, 'waiting');
  assert.equal((await api.task('waiting')).state, 'running');
  const history = await api.events('parent');
  assert.deepEqual(history.find((event) => event.sequence === resume.wakeup.trigger_sequence).kind, {
    type: 'waiting', task_id: 'waiting', until: 30,
  });
  assert.equal(await api.complete(resume, 31, { type: 'done' }), true);
  assert.equal((await api.task('waiting')).state, 'completed');
});

test('an expired session claim takes priority over newly backdated work', async () => {
  const api = service();
  await api.submit('original', 'parent', 'original', 5);
  const original = await api.claim(5);
  await api.submit('new', 'parent', 'new', 0);
  const reclaimed = await api.claim(15);
  assert.equal(reclaimed.wakeup.id, original.wakeup.id);
  assert.equal(reclaimed.wakeup.attempts, 2);
  assert.equal(await api.complete(reclaimed, 15, { type: 'done' }), true);
  assert.equal((await api.claim(15)).wakeup.task_id, 'new');
});

test('an independent child reports failure and completion without inheriting parent history', async () => {
  const api = service();
  await api.call('create_session', { session: { id: 'parent' }, now: 0 });
  await api.call('schedule_wake', { session_id: 'parent', reason: 'later', due_at: 100, now: 0 });
  await api.call('create_session', { session: { id: 'child', parent_id: 'parent' }, now: 1 });
  assert.deepEqual(await api.events('child'), []);
  await api.call('schedule_wake', { session_id: 'child', reason: 'start', due_at: 1, now: 1 });
  const child = await api.claim(1);
  assert.equal(await api.call('complete', {
    claim: child, now: 2, outcome: { type: 'failed', error: 'failed' },
  }), true);
  const failure = await api.claim(2);
  assert.equal(failure.wakeup.session_id, 'parent');
  assert.equal(failure.wakeup.task_id, null);
  assert.deepEqual((await api.events('parent')).at(-1).kind, {
    type: 'wake', from_session_id: 'child', reason: 'child_failed',
  });
  await api.complete(failure, 2, { type: 'done' });

  await api.call('schedule_wake', { session_id: 'child', reason: 'again', due_at: 2, now: 2 });
  assert.equal(await api.complete(await api.claim(2), 3, { type: 'done' }), true);
  assert.deepEqual((await api.events('parent')).at(-1).kind, {
    type: 'wake', from_session_id: 'child', reason: 'child_completed',
  });
});

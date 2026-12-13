export class ApiError extends Error {
  constructor(code, message, status = code === 'conflict' ? 409 : 400) {
    super(message);
    this.code = code;
    this.status = status;
  }
}

class Sql {
  constructor(query, params) {
    this.query = query;
    this.params = params;
  }
}

const terminal = sql`('output', 'completed', 'failed', 'cancelled')`;
const uuid = () => crypto.randomUUID();
const always = sql`1`;

function latestTaskTransition(task) {
  return sql`(SELECT json_extract(kind, '$.type') FROM events WHERE task_id = ${task}
    AND (json_extract(kind, '$.type') IN ${terminal}
      OR json_extract(kind, '$.type') IN ('waiting', 'retry'))
    ORDER BY sequence DESC LIMIT 1)`;
}

export async function store(db, body) {
  const args = object(object(body).args);
  switch (body.operation) {
    case 'submit': return submit(db, args);
    case 'create_session': return createSession(db, args);
    case 'import_session': return createSession(db, args, true);
    case 'get_session': return sessionRow(await prepare(db, sql`
      SELECT * FROM sessions WHERE id = ${string(args.id)}
    `).first());
    case 'list_sessions': {
      const after = args.after == null ? null : string(args.after, false);
      return (await prepare(db, sql`
        SELECT * FROM sessions WHERE (${after} IS NULL OR id > ${after})
        ORDER BY id LIMIT ${integer(args.limit, 0)}
      `).all()).results.map(sessionRow);
    }
    case 'list_children': return (await prepare(db, sql`
      SELECT * FROM sessions WHERE parent_id = ${string(args.id)} ORDER BY id
    `).all()).results.map(sessionRow);
    case 'list_events': return listEvents(db, args);
    case 'get_task': return getTask(db, string(args.id));
    case 'cancel_task': return cancelTask(db, string(args.id), integer(args.now));
    case 'schedule_wake': return scheduleWake(db, args);
    case 'claim': return claim(db, args);
    case 'renew': return renew(db, args);
    case 'append': return append(db, args);
    case 'complete': return complete(db, args);
    default: throw new ApiError('invalid', 'unknown operation');
  }
}

async function submit(db, { submission, now }) {
  const { task_id, session_id, source, idempotency_key, message, config, due_at } = object(submission);
  for (const value of [task_id, session_id, source]) string(value);
  if (idempotency_key != null) string(idempotency_key, false);
  validateMessage(message);
  const timestamp = integer(now);
  const due = integer(due_at ?? timestamp);
  const key = idempotency_key ?? null;
  const keyMatch = sql`source = ${source} AND idempotency_key = ${key}`;
  const newInput = sql`NOT EXISTS (
    SELECT 1 FROM events WHERE (task_id = ${task_id} AND source IS NOT NULL) OR (${keyMatch})
  )`;
  const kind = { type: 'input', task_id, source, message };
  const input = insertEvent(session_id, timestamp, kind, {
    condition: newInput, task: task_id, source, key,
  });
  const statements = [
    sql`
      INSERT INTO sessions (id, created_at, revision, config, metadata)
      SELECT ${session_id}, ${timestamp}, 0, ${encode(config)}, 'null' WHERE ${newInput}
      ON CONFLICT (id) DO NOTHING
    `,
    ...input.statements,
    enqueue(input.id, due),
    sql`
      SELECT id, task_id, session_id, source, idempotency_key, kind, (${keyMatch}) AS key_match
      FROM events
      WHERE (task_id = ${task_id} AND source IS NOT NULL) OR (${keyMatch})
      ORDER BY key_match DESC LIMIT 1
    `,
  ];
  const row = (await batch(db, statements)).at(-1).results[0];
  if (row.id === input.id) return row.task_id;
  if (row.session_id === session_id && row.source === source && row.idempotency_key === key
      && equalMessage(JSON.parse(row.kind).message, message)) return row.task_id;
  throw new ApiError('conflict', row.key_match ? 'idempotency key already used for different input' : 'task ID already exists');
}

async function createSession(db, { session, checkpoint, now }, importing = false) {
  const timestamp = integer(now);
  const statements = createStatements(session, timestamp, always);
  if (importing) {
    validateBlob(checkpoint);
    statements.push(...insertEvent(session.id, timestamp, { type: 'checkpoint', engine: 'pi', blob: checkpoint }).statements);
  }
  statements.push(sql`SELECT * FROM sessions WHERE id = ${session.id}`);
  return sessionRow((await batch(db, statements)).at(-1).results[0]);
}

function createStatements(session, now, condition, inheritedConfig) {
  const { id, parent_id, fork_at, config, metadata } = object(session);
  string(id);
  const parent = parent_id == null ? null : string(parent_id);
  const fork = fork_at == null ? null : integer(fork_at, 0);
  const parentRevision = sql`(SELECT revision FROM sessions WHERE id = ${parent})`;
  const storedConfig = inheritedConfig ?? encode(config);
  return [
    assertValid(sql`(${condition}) AND (
      (${parent} IS NULL AND ${fork} IS NOT NULL)
      OR (${parent} IS NOT NULL AND (${parentRevision} IS NULL OR ${fork} > ${parentRevision}))
    )`),
    sql`
      INSERT INTO sessions (id, parent_id, fork_at, created_at, revision, config, metadata)
      SELECT ${id}, ${parent}, ${fork}, ${now}, COALESCE(${fork}, 0),
             ${storedConfig}, ${encode(metadata)}
      WHERE ${condition}
    `,
  ];
}

async function listEvents(db, { id, after, limit }) {
  integer(after);
  const result = await prepare(db, sql`
    WITH RECURSIVE history(id, parent_id, fork_at, ceiling) AS (
      SELECT id, parent_id, fork_at, revision FROM sessions WHERE id = ${string(id)}
      UNION ALL
      SELECT s.id, s.parent_id, s.fork_at, min(h.ceiling, h.fork_at)
      FROM history h JOIN sessions s ON s.id = h.parent_id
      WHERE h.fork_at > ${after} AND h.ceiling > ${after}
    )
    SELECT e.* FROM history h JOIN events e ON e.session_id = h.id
    WHERE e.sequence > ${after} AND e.sequence <= h.ceiling
    ORDER BY e.sequence LIMIT ${integer(limit, 0)}
  `).all();
  return result.results.map(eventRow);
}

async function getTask(db, id) {
  const row = await prepare(db, sql`
    SELECT input.*,
           ${latestTaskTransition(id)} AS transition,
           (SELECT kind FROM events WHERE task_id = ${id}
              AND json_extract(kind, '$.type') IN ${terminal}
              ORDER BY sequence DESC LIMIT 1) AS terminal_kind,
           (SELECT json_extract(kind, '$.text') FROM events WHERE task_id = ${id}
              AND json_extract(kind, '$.type') = 'progress'
              ORDER BY sequence DESC LIMIT 1) AS progress,
           (SELECT json_extract(kind, '$.error') FROM events WHERE task_id = ${id}
              AND json_extract(kind, '$.type') IN ('retry', 'failed')
              ORDER BY sequence DESC LIMIT 1) AS last_error,
           (SELECT timestamp FROM events WHERE task_id = ${id}
              ORDER BY sequence DESC LIMIT 1) AS updated_at,
           EXISTS (SELECT 1 FROM wakeups WHERE task_id = ${id} AND state = 'running') AS running
    FROM events input WHERE input.task_id = ${id} AND input.source IS NOT NULL
  `).first();
  if (!row) return null;
  const outcome = JSON.parse(row.terminal_kind);
  return {
    id,
    session_id: row.session_id,
    source: row.source,
    message: JSON.parse(row.kind).message,
    state: outcome?.type === 'output' ? 'completed' : outcome?.type
      ?? (row.running ? 'running' : row.transition === 'waiting' ? 'waiting' : 'queued'),
    result: outcome?.message ?? null,
    progress: row.progress,
    error: outcome?.type === 'output' || outcome?.type === 'completed' ? null : row.last_error,
    created_at: row.timestamp,
    updated_at: row.updated_at,
  };
}

async function cancelTask(db, id, now) {
  const session = sql`(SELECT session_id FROM events WHERE task_id = ${id} AND source IS NOT NULL)`;
  const event = insertEvent(session, now, { type: 'cancelled', task_id: id }, {
    task: id,
    condition: sql`
      COALESCE(${latestTaskTransition(id)}, 'input') IN ('input', 'retry')
      AND NOT EXISTS (SELECT 1 FROM wakeups WHERE task_id = ${id} AND state = 'running')
    `,
  });
  const results = await batch(db, [
    ...event.statements,
    cancelWakeups(id, event.exists),
    sql`SELECT ${event.exists} AS cancelled`,
  ]);
  return Boolean(results.at(-1).results[0].cancelled);
}

async function scheduleWake(db, { session_id, reason, due_at, now }) {
  string(session_id);
  const event = insertEvent(session_id, integer(now), {
    type: 'wake', reason: string(reason, false), from_session_id: null,
  });
  const id = uuid();
  const results = await batch(db, [
    assertValid(sql`NOT EXISTS (SELECT 1 FROM sessions WHERE id = ${session_id})`),
    ...event.statements,
    enqueue(event.id, integer(due_at), id),
    sql`SELECT * FROM wakeups WHERE id = ${id}`,
  ]);
  return wakeupRow(results.at(-1).results[0]);
}

async function claim(db, { now, lease_for_ms }) {
  const timestamp = integer(now);
  const expires = expiration(timestamp, lease_for_ms);
  const token = uuid();
  const row = await prepare(db, sql`
    UPDATE wakeups SET state = 'running', attempts = attempts + 1, lease_token = ${token},
                      expires_at = ${expires}
    WHERE id = (
      SELECT w.id FROM wakeups w
      WHERE ((w.state = 'pending' AND w.due_at <= ${timestamp})
          OR (w.state = 'running' AND w.expires_at <= ${timestamp}))
        AND NOT EXISTS (
          SELECT 1 FROM wakeups active WHERE active.session_id = w.session_id
            AND active.state = 'running'
            AND (active.expires_at > ${timestamp} OR w.state = 'pending')
        )
      ORDER BY w.due_at, w.trigger_sequence, w.id LIMIT 1
    )
    RETURNING *
  `).first();
  return row && { wakeup: wakeupRow(row), lease_token: row.lease_token, expires_at: row.expires_at };
}

async function renew(db, { claim: current, now, lease_for_ms }) {
  const timestamp = integer(now);
  const { guard, id } = fence(current, timestamp);
  return Boolean(await prepare(db, sql`
    UPDATE wakeups SET expires_at = max(expires_at, ${expiration(timestamp, lease_for_ms)})
    WHERE id = ${id} AND ${guard} RETURNING id
  `).first());
}

async function append(db, { claim: current, now, kind }) {
  const timestamp = integer(now);
  const { guard, id, session, task } = fence(current, timestamp);
  validateEngineEvent(kind);
  const event = insertEvent(session, timestamp, kind, { condition: guard, task, wakeup: id });
  const result = await batch(db, [...event.statements, sql`SELECT * FROM events WHERE id = ${event.id}`]);
  return eventRow(result.at(-1).results[0]);
}

async function complete(db, { claim: current, now, outcome }) {
  const timestamp = integer(now);
  const { guard, id, session, task } = fence(current, timestamp);
  const statements = [sql`SELECT ${guard} AS current`];
  const record = (kind, options = {}) => {
    const event = insertEvent(session, timestamp, kind, { task, condition: guard, wakeup: id, ...options });
    statements.push(...event.statements);
    return event;
  };
  const notifyParent = (kind) => {
    const parent = sql`(SELECT parent_id FROM sessions WHERE id = ${session})`;
    const notification = record(kind, {
      session: parent, task: null, wakeup: null, kindArgs: { from_session_id: session },
    });
    statements.push(enqueue(notification.id, timestamp));
  };
  let transition = sql`state = 'done'`;
  switch (object(outcome).type) {
    case 'retry':
      record({ type: 'retry', error: string(outcome.error, false) });
      transition = sql`state = 'pending', due_at = ${integer(outcome.due_at)}`;
      break;
    case 'failed': {
      const event = record({ type: 'failed', error: string(outcome.error, false) }, {
        kindArgs: { task_id: task },
      });
      statements.push(cancelWakeups(task, event.exists, id));
      notifyParent({ type: 'wake', reason: 'child_failed' });
      break;
    }
    case 'decision': {
      const { disposition, reply_to, events = [], actions = [] } = object(outcome.decision);
      const replyTo = reply_to == null ? task : string(reply_to);
      if (!Array.isArray(events) || !Array.isArray(actions)) throw new ApiError('invalid', 'invalid decision');
      if (reply_to != null) {
        statements.push(assertValid(sql`(${guard}) AND (
          (${task} IS NOT NULL AND ${task} <> ${replyTo}) OR NOT EXISTS (
            SELECT 1 FROM events AS input
            WHERE input.task_id = ${replyTo} AND input.source IS NOT NULL AND input.session_id = ${session}
              AND ((${task} IS NULL AND ${latestTaskTransition(replyTo)} = 'waiting')
                OR (${task} IS NOT NULL AND NOT EXISTS (
                  SELECT 1 FROM events WHERE task_id = ${replyTo} AND json_extract(kind, '$.type') IN ${terminal}
                )))
          )
        )`));
      }
      for (const event of events) {
        validateEngineEvent(event);
        record(event, { task: replyTo });
      }
      for (const action of actions) {
        switch (object(action).type) {
          case 'create': {
            const child = object(action.session);
            if (child.parent_id != null && child.parent_id !== session) {
              throw new ApiError('invalid', 'a new child must belong to the acting session');
            }
            const inheritedConfig = sql`(SELECT config FROM sessions WHERE id = ${session})`;
            statements.push(...createStatements({ ...child, parent_id: session }, timestamp, guard, inheritedConfig));
            break;
          }
          case 'send':
            validateMessage(action.message);
            // fall through, since both collaboration actions queue a wakeup
          case 'wake': {
            const target = string(action.session_id);
            statements.push(assertValid(sql`(${guard}) AND NOT EXISTS (SELECT 1 FROM sessions WHERE id = ${target})`));
            const send = action.type === 'send';
            const kind = send ? { type: 'message', message: action.message }
              : { type: 'wake', reason: string(action.reason, false) };
            const event = record(kind, { session: target, task: null, wakeup: null, kindArgs: { from_session_id: session } });
            statements.push(enqueue(event.id, send ? timestamp : integer(action.due_at)));
            break;
          }
          default: throw new ApiError('invalid', 'unknown decision action');
        }
      }
      switch (object(disposition).type) {
        case 'done': {
          const reply = disposition.reply;
          if (reply != null) validateMessage(reply);
          const output = reply == null ? { type: 'completed' } : { type: 'output', message: reply };
          const event = record(output, { task: replyTo, kindArgs: { task_id: replyTo } });
          notifyParent(reply == null
            ? { type: 'wake', reason: 'child_completed' }
            : { type: 'message', message: reply });
          statements.push(cancelWakeups(replyTo, event.exists, id));
          break;
        }
        case 'wait': {
          const until = disposition.until == null ? null : integer(disposition.until);
          const waiting = record({ type: 'waiting', until }, { task: replyTo, kindArgs: { task_id: replyTo } });
          statements.push(cancelWakeups(replyTo, waiting.exists, id));
          if (until != null) statements.push(enqueue(waiting.id, until));
          break;
        }
        case 'failed': {
          const event = record({ type: 'failed', error: string(disposition.error, false) }, {
            task: replyTo, kindArgs: { task_id: replyTo },
          });
          statements.push(cancelWakeups(replyTo, event.exists, id));
          notifyParent({ type: 'wake', reason: 'child_failed' });
          break;
        }
        default: throw new ApiError('invalid', 'unknown decision disposition');
      }
      break;
    }
    default: throw new ApiError('invalid', 'unknown outcome');
  }
  statements.push(sql`
    UPDATE wakeups SET ${transition}, lease_token = NULL, expires_at = NULL
    WHERE id = ${id} AND ${guard}
  `);
  return Boolean((await batch(db, statements))[0].results[0].current);
}

function fence(claimValue, now) {
  const { wakeup, lease_token } = object(claimValue);
  const id = string(object(wakeup).id);
  const sessionId = string(wakeup.session_id);
  const row = sql`FROM wakeups WHERE id = ${id}`;
  return {
    id,
    session: sessionId,
    task: sql`(SELECT task_id ${row})`,
    guard: sql`EXISTS (SELECT 1 ${row} AND session_id = ${sessionId}
      AND state = 'running' AND lease_token = ${string(lease_token)} AND expires_at > ${now})`,
  };
}

function insertEvent(session, now, kind, options = {}) {
  const id = uuid();
  const { session: target = session, condition = always, task = null,
    source = null, key = null, wakeup = null, kindArgs = {} } = options;
  let data = encode(kind);
  for (const [name, value] of Object.entries(kindArgs)) {
    data = sql`json_set(${data}, ${'$.' + name}, ${value})`;
  }
  const exists = sql`EXISTS (SELECT 1 FROM events WHERE id = ${id})`;
  return {
    id, exists,
    statements: [
      sql`
        INSERT INTO events (id, session_id, sequence, timestamp, kind, task_id, source, idempotency_key, wakeup_id)
        SELECT ${id}, id, revision + 1, ${now}, ${data}, ${task}, ${source}, ${key}, ${wakeup}
        FROM sessions WHERE id = ${target} AND (${condition})
      `,
      sql`UPDATE sessions SET revision = revision + 1 WHERE id = ${target} AND ${exists}`,
    ],
  };
}

function enqueue(eventId, due, id = uuid()) {
  return sql`
    INSERT INTO wakeups (id, session_id, trigger_sequence, task_id, due_at, state)
    SELECT ${id}, session_id, sequence, task_id, ${due}, 'pending' FROM events WHERE id = ${eventId}
  `;
}

function cancelWakeups(task, condition, except = '') {
  return sql`
    UPDATE wakeups SET state = 'cancelled', lease_token = NULL, expires_at = NULL
    WHERE task_id = ${task} AND id <> ${except} AND state IN ('pending', 'running') AND ${condition}
  `;
}

function sessionRow(row) {
  return row ? { ...row, config: JSON.parse(row.config), metadata: JSON.parse(row.metadata) } : null;
}

function eventRow(row) {
  if (!row) return null;
  const { id, session_id, sequence, timestamp, kind } = row;
  return { id, session_id, sequence, timestamp, kind: JSON.parse(kind) };
}

function wakeupRow(row) {
  const { id, session_id, trigger_sequence, task_id, due_at, attempts, state } = row;
  return { id, session_id, trigger_sequence, task_id, due_at, attempts, state };
}

function object(value) {
  if (value && typeof value === 'object' && !Array.isArray(value)) return value;
  throw new ApiError('invalid', 'expected an object');
}

function string(value, nonempty = true) {
  if (typeof value === 'string' && (!nonempty || value.length > 0)) return value;
  throw new ApiError('invalid', 'expected a string');
}

function integer(value, min = Number.MIN_SAFE_INTEGER) {
  if (Number.isSafeInteger(value) && value >= min) return value;
  throw new ApiError('invalid', 'expected an integer in range');
}

function expiration(now, lease) {
  return integer(now + integer(lease, 1));
}

function validateMessage(message) {
  string(object(message).text, false);
  const attachments = message.attachments ?? [];
  if (!Array.isArray(attachments)) throw new ApiError('invalid', 'invalid message attachments');
  attachments.forEach(validateBlob);
}

function validateBlob(blob) {
  if (!/^[0-9a-f]{64}$/.test(string(object(blob).key))) throw new ApiError('invalid', 'invalid blob key');
  string(blob.media_type, false);
  integer(blob.size, 0);
}

function validateEngineEvent(event) {
  switch (object(event).type) {
    case 'progress':
      string(event.text, false);
      break;
    case 'checkpoint':
      string(event.engine);
      validateBlob(event.blob);
      break;
    case 'custom':
      string(event.name);
      if (!Object.hasOwn(event, 'data')) throw new ApiError('invalid', 'custom event requires data');
      break;
    case 'message':
      string(event.from_session_id);
      validateMessage(event.message);
      break;
    case 'wake':
      string(event.reason);
      if (event.from_session_id != null) string(event.from_session_id);
      break;
    default: throw new ApiError('invalid', 'invalid engine event');
  }
}

function equalMessage(a, b) {
  const left = a.attachments ?? [];
  const right = b.attachments ?? [];
  return a.text === b.text && left.length === right.length && left.every((blob, index) => {
    const other = right[index];
    return blob.key === other.key && blob.media_type === other.media_type && blob.size === other.size;
  });
}

function encode(value) {
  return JSON.stringify(value ?? null);
}

// Fragments compose SQL predicates while keeping all request data bound.
function sql(parts, ...values) {
  let query = parts[0];
  const params = [];
  values.forEach((value, index) => {
    if (value instanceof Sql) {
      query += value.query;
      params.push(...value.params);
    } else {
      query += '?';
      params.push(value);
    }
    query += parts[index + 1];
  });
  return new Sql(query, params);
}


function prepare(db, statement) {
  return db.prepare(statement.query).bind(...statement.params);
}

// SQLite raises a transaction-aborting error for integer overflow. The
// constant only runs when a domain precondition fails inside the D1 batch.
function assertValid(invalid) {
  return sql`SELECT CASE WHEN ${invalid} THEN abs(-9223372036854775808) END`;
}

async function batch(db, statements) {
  try {
    return await db.batch(statements.map((statement) => prepare(db, statement)));
  } catch (error) {
    if (/integer overflow/i.test(error.message)) throw new ApiError('invalid', 'session or task precondition failed');
    if (/unique constraint failed: sessions.id/i.test(error.message)) throw new ApiError('conflict', 'session ID already exists');
    throw error;
  }
}

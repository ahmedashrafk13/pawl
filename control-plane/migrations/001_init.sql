-- Pawl schema.
--
-- `events` is the source of truth: an append-only history per run. Everything
-- else (`runs` scheduling columns, `steps`, `timers`, `interrupts`) is a work
-- queue derived from it and mutated in the same transaction as the append.
--
-- User data (inputs, results, model output) is stored as TEXT holding JSON, not
-- jsonb. jsonb rewrites numbers, reorders keys and rejects \u0000; replay needs
-- the bytes a worker produced to come back unchanged.

CREATE TABLE runs (
  id               text PRIMARY KEY,
  workflow         text NOT NULL,
  queue            text NOT NULL,
  status           text NOT NULL DEFAULT 'running'
                   CHECK (status IN ('running','completed','failed','cancelled','continued')),
  input            text NOT NULL,
  result           text,
  error            jsonb,
  idempotency_key  text,
  parent_run_id    text REFERENCES runs(id),
  parent_cmd_id    int,
  forked_from      text REFERENCES runs(id),
  forked_at_seq    int,
  continued_from   text REFERENCES runs(id),
  continued_to     text REFERENCES runs(id),

  -- Event-log head. Every append takes the row lock and bumps this.
  last_seq         int NOT NULL DEFAULT 0,

  -- Workflow-task scheduling. A run needs a worker when it has events that no
  -- worker has reacted to yet.
  task_state       text NOT NULL DEFAULT 'idle'
                   CHECK (task_state IN ('idle','ready','leased')),
  task_ready_at    timestamptz NOT NULL DEFAULT now(),
  task_token       text UNIQUE,
  task_worker      text,
  task_expires_at  timestamptz,
  task_seen_seq    int NOT NULL DEFAULT 0,
  task_failures    int NOT NULL DEFAULT 0,
  task_error       jsonb,

  cancel_requested boolean NOT NULL DEFAULT false,
  created_at       timestamptz NOT NULL DEFAULT now(),
  closed_at        timestamptz
);
CREATE UNIQUE INDEX runs_idempotency ON runs (workflow, idempotency_key)
  WHERE idempotency_key IS NOT NULL;
CREATE INDEX runs_ready   ON runs (queue, task_ready_at) WHERE task_state = 'ready';
CREATE INDEX runs_leased  ON runs (task_expires_at)      WHERE task_state = 'leased';
CREATE INDEX runs_recent  ON runs (created_at DESC);
CREATE INDEX runs_parent  ON runs (parent_run_id) WHERE parent_run_id IS NOT NULL;

CREATE TABLE events (
  run_id   text NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  seq      int  NOT NULL,
  type     text NOT NULL,
  cmd_id   int,
  data     jsonb NOT NULL DEFAULT '{}',
  payload  text,
  ts       timestamptz NOT NULL,
  PRIMARY KEY (run_id, seq)
);

-- The database itself refuses to record two outcomes for one command, or two
-- commands in one slot. If the engine ever had a bug here, the transaction
-- would abort instead of corrupting a history.
CREATE UNIQUE INDEX events_one_command ON events (run_id, cmd_id)
  WHERE type IN ('StepScheduled','TimerStarted','InterruptRaised','ChildStarted',
                 'CheckpointRecorded','PatchRecorded','CommandCancelled');
CREATE UNIQUE INDEX events_one_outcome ON events (run_id, cmd_id)
  WHERE type IN ('StepCompleted','StepFailed','TimerFired','InterruptResolved',
                 'ChildCompleted','ChildFailed');
CREATE UNIQUE INDEX events_one_close ON events (run_id)
  WHERE type IN ('RunCompleted','RunFailed','RunCancelled','RunContinued');
CREATE UNIQUE INDEX events_signal_dedupe ON events (run_id, (data->>'dedupe_key'))
  WHERE type = 'SignalReceived' AND data ? 'dedupe_key';

CREATE TABLE steps (
  run_id           text NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  cmd_id           int  NOT NULL,
  name             text NOT NULL,
  queue            text NOT NULL,
  input            text NOT NULL,
  -- What may happen when a worker vanishes mid-attempt. See docs/exactly-once.md
  effect           text NOT NULL
                   CHECK (effect IN ('none','idempotent','transactional','at_most_once')),
  reconcilable     boolean NOT NULL DEFAULT false,
  max_attempts     int NOT NULL,
  backoff_ms       int NOT NULL,
  backoff_factor   real NOT NULL,
  backoff_max_ms   int NOT NULL,
  lease_ms         int NOT NULL,
  timeout_ms       int NOT NULL,
  status           text NOT NULL DEFAULT 'ready'
                   CHECK (status IN ('ready','leased','unknown','completed','failed','cancelled')),
  mode             text NOT NULL DEFAULT 'execute' CHECK (mode IN ('execute','reconcile')),
  attempt          int NOT NULL DEFAULT 0,
  -- Fencing token, chosen by the worker per poll. Only the holder may report.
  lease_token      text UNIQUE,
  worker           text,
  lease_expires_at timestamptz,
  deadline_at      timestamptz,
  ready_at         timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, cmd_id)
);
CREATE INDEX steps_ready  ON steps (queue, ready_at)      WHERE status = 'ready';
CREATE INDEX steps_leased ON steps (lease_expires_at)     WHERE status = 'leased';

-- One row per delivery. Retries and lost workers never enter the event history
-- (replay does not care), but operators and the dashboard do.
CREATE TABLE step_attempts (
  run_id      text NOT NULL,
  cmd_id      int  NOT NULL,
  attempt     int  NOT NULL,
  mode        text NOT NULL,
  worker      text NOT NULL,
  lease_token text NOT NULL,
  started_at  timestamptz NOT NULL,
  ended_at    timestamptz,
  outcome     text CHECK (outcome IN ('completed','failed','lost','timed_out','cancelled')),
  error       jsonb,
  PRIMARY KEY (run_id, cmd_id, attempt),
  FOREIGN KEY (run_id, cmd_id) REFERENCES steps(run_id, cmd_id) ON DELETE CASCADE
);
CREATE INDEX step_attempts_token ON step_attempts (lease_token);

CREATE TABLE timers (
  run_id  text NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  cmd_id  int  NOT NULL,
  fire_at timestamptz NOT NULL,
  PRIMARY KEY (run_id, cmd_id)
);
CREATE INDEX timers_due ON timers (fire_at);

CREATE TABLE interrupts (
  run_id      text NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  cmd_id      int  NOT NULL,
  -- 'workflow': asked by agent code. 'unknown_outcome': raised by the engine
  -- when an at-most-once tool was lost mid-flight and nobody can prove whether
  -- it ran.
  kind        text NOT NULL CHECK (kind IN ('workflow','unknown_outcome')),
  attempt     int  NOT NULL DEFAULT 0,
  payload     text NOT NULL,
  status      text NOT NULL DEFAULT 'pending'
              CHECK (status IN ('pending','resolved','cancelled')),
  resolution  text,
  resolved_by text,
  created_at  timestamptz NOT NULL DEFAULT now(),
  resolved_at timestamptz,
  PRIMARY KEY (run_id, cmd_id, kind, attempt)
);
CREATE INDEX interrupts_pending ON interrupts (created_at) WHERE status = 'pending';

-- Transactional outbox for run-to-run messages. A transaction locks at most one
-- run row; anything aimed at another run goes through here, which rules out
-- deadlocks between parents and children by construction.
CREATE TABLE outbox (
  id         bigserial PRIMARY KEY,
  run_id     text NOT NULL,
  kind       text NOT NULL CHECK (kind IN ('child_closed','cancel')),
  cmd_id     int,
  data       jsonb NOT NULL DEFAULT '{}',
  payload    text,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE workers (
  id         text PRIMARY KEY,
  queue      text NOT NULL,
  workflows  text[] NOT NULL,
  steps      text[] NOT NULL,
  started_at timestamptz NOT NULL DEFAULT now(),
  last_seen  timestamptz NOT NULL DEFAULT now()
);

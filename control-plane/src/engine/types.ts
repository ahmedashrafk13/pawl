import { z } from 'zod';

export class EngineError extends Error {
  readonly status: number;
  readonly code: string;
  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

/** User data. Always JSON text, never parsed by the engine. */
export const MAX_PAYLOAD_BYTES = 1024 * 1024;
export const Payload = z.string().refine((s) => Buffer.byteLength(s) <= MAX_PAYLOAD_BYTES, 'payload larger than 1 MiB');

const Name = z.string().min(1).max(200);
// PostgreSQL cannot store NUL in text or jsonb, and stack traces do contain it.
const SafeText = (max: number) => z.string().transform((s) => s.replaceAll('\0', '\uFFFD').slice(0, max));

export const StepErrorInfo = z.object({
  type: SafeText(200),
  message: SafeText(8_000),
  retryable: z.boolean().default(true),
});
export type StepErrorInfo = z.infer<typeof StepErrorInfo>;

export const Effect = z.enum(['none', 'idempotent', 'transactional', 'at_most_once']);

const cmd_id = z.number().int().positive();

export const Command = z.discriminatedUnion('type', [
  z.object({
    type: z.literal('step'), cmd_id, name: Name, queue: Name.nullish(), input: Payload,
    effect: Effect, reconcilable: z.boolean().default(false),
    max_attempts: z.number().int().min(1).max(1000),
    backoff_ms: z.number().int().min(0), backoff_factor: z.number().min(1).max(10),
    backoff_max_ms: z.number().int().min(0),
    lease_ms: z.number().int().min(200), timeout_ms: z.number().int().min(200),
  }),
  z.object({ type: z.literal('timer'), cmd_id, fire_at: z.number().finite() }),
  z.object({ type: z.literal('interrupt'), cmd_id, payload: Payload }),
  z.object({ type: z.literal('child'), cmd_id, workflow: Name, queue: Name.nullish(), input: Payload }),
  z.object({ type: z.literal('checkpoint'), cmd_id, label: Name, payload: Payload }),
  z.object({ type: z.literal('patch'), cmd_id, patch_id: Name }),
  z.object({ type: z.literal('cancel'), cmd_id, target: cmd_id }),
  z.object({ type: z.literal('complete'), payload: Payload }),
  z.object({ type: z.literal('fail'), error: StepErrorInfo }),
  z.object({ type: z.literal('cancelled') }),
  z.object({
    type: z.literal('continue'), input: Payload,
    signals: z.array(z.object({ name: Name, payload: Payload })).default([]),
  }),
]);
export type Command = z.infer<typeof Command>;
export type StepCommand = Extract<Command, { type: 'step' }>;

/** Events a workflow emitted. Replay checks code against these. */
export const COMMAND_EVENTS = [
  'StepScheduled', 'TimerStarted', 'InterruptRaised', 'ChildStarted',
  'CheckpointRecorded', 'PatchRecorded', 'CommandCancelled',
] as const;

/** Events that end a run. */
export const CLOSE_EVENTS = ['RunCompleted', 'RunFailed', 'RunCancelled', 'RunContinued'] as const;

export type EventType =
  | (typeof COMMAND_EVENTS)[number]
  | (typeof CLOSE_EVENTS)[number]
  | 'RunStarted' | 'StepCompleted' | 'StepFailed' | 'TimerFired' | 'InterruptResolved'
  | 'ChildCompleted' | 'ChildFailed' | 'SignalReceived' | 'CancelRequested';

export type EventRow = {
  run_id: string;
  seq: number;
  type: EventType;
  cmd_id: number | null;
  data: Record<string, unknown>;
  payload: string | null;
  ts: Date;
};

export type RunStatus = 'running' | 'completed' | 'failed' | 'cancelled' | 'continued';

export type RunRow = {
  id: string; workflow: string; queue: string; status: RunStatus;
  input: string; result: string | null; error: StepErrorInfo | null;
  idempotency_key: string | null;
  parent_run_id: string | null; parent_cmd_id: number | null;
  forked_from: string | null; forked_at_seq: number | null;
  continued_from: string | null; continued_to: string | null;
  last_seq: number;
  task_state: 'idle' | 'ready' | 'leased'; task_ready_at: Date; task_token: string | null;
  task_worker: string | null; task_expires_at: Date | null; task_seen_seq: number;
  task_failures: number; task_error: StepErrorInfo | null;
  cancel_requested: boolean; created_at: Date; closed_at: Date | null;
};

export type StepRow = {
  run_id: string; cmd_id: number; name: string; queue: string; input: string;
  effect: z.infer<typeof Effect>; reconcilable: boolean;
  max_attempts: number; backoff_ms: number; backoff_factor: number; backoff_max_ms: number;
  lease_ms: number; timeout_ms: number;
  status: 'ready' | 'leased' | 'unknown' | 'completed' | 'failed' | 'cancelled';
  mode: 'execute' | 'reconcile'; attempt: number;
  lease_token: string | null; worker: string | null;
  lease_expires_at: Date | null; deadline_at: Date | null; ready_at: Date;
};

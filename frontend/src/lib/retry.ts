/**
 * Retries of a request that is safe to repeat: every attempt carries the same Idempotency-Key.
 * Exponential backoff with full jitter, never shorter than Retry-After, limited both in attempts
 * and in total time (Web lab 2, О2.4).
 */
import { ApiError } from "./client.ts";

export type RetryPolicy = {
  maxAttempts: number;
  /** No new attempt is started if its pause would end after this many milliseconds. */
  budgetMs: number;
  baseMs: number;
  capMs: number;
  random: () => number;
  now: () => number;
  sleep: (ms: number) => Promise<void>;
};

export const DEFAULT_POLICY: RetryPolicy = {
  maxAttempts: 5,
  budgetMs: 20_000,
  baseMs: 400,
  capMs: 4_000,
  random: Math.random,
  now: () => Date.now(),
  sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
};

/** The attempts ran out, and at least one of them may have been carried out by the server. */
export class OutcomeUnknownError extends Error {
  readonly attempts: number;
  readonly last: ApiError;

  constructor(attempts: number, last: ApiError) {
    super("The result of the operation is unknown");
    this.attempts = attempts;
    this.last = last;
  }
}

/** Nothing was done: the server refused to look at the request. */
const refusedUnseen = (error: ApiError) => error.status === 429;

/** No answer, or an answer that does not say whether the operation happened. */
const uncertain = (error: ApiError) =>
  error.status === 0 || error.status >= 500 || error.slug === "idempotency-key-in-progress";

const retryable = (error: ApiError) =>
  error.status === 0 ||
  [429, 502, 503, 504].includes(error.status) ||
  error.slug === "idempotency-key-in-progress";

export function delayMs(attempt: number, retryAfterS: number | null, policy: RetryPolicy): number {
  const backoff = policy.random() * Math.min(policy.capMs, policy.baseMs * 2 ** (attempt - 1));
  return Math.round((retryAfterS ?? 0) * 1000 + backoff);
}

export async function withRetry<T>(
  attempt: () => Promise<T>,
  onRetry: (nextAttempt: number, pauseMs: number) => void = () => {},
  policy: RetryPolicy = DEFAULT_POLICY,
): Promise<T> {
  const started = policy.now();
  let mayHaveHappened = false;
  for (let number = 1; ; number++) {
    try {
      return await attempt();
    } catch (error) {
      if (!(error instanceof ApiError)) throw error;
      mayHaveHappened ||= uncertain(error);
      if (!retryable(error)) {
        // a definite answer (409, 422, ...) settles it, whatever happened to earlier attempts
        if (error.status >= 500) throw new OutcomeUnknownError(number, error);
        throw error;
      }
      const pause = delayMs(number, error.retryAfter, policy);
      if (number >= policy.maxAttempts || policy.now() - started + pause > policy.budgetMs) {
        if (mayHaveHappened || !refusedUnseen(error)) throw new OutcomeUnknownError(number, error);
        throw error;
      }
      onRetry(number + 1, pause);
      await policy.sleep(pause);
    }
  }
}

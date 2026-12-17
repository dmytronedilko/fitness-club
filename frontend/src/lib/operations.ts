/**
 * Waiting for a long operation (Web lab 4, О4.5): the client asks for the state and waits for exactly as long as
 * `Retry-After` of the last answer says, never less than a second and never more than ten, until the state is
 * final or the time given to the whole wait is over. One lost answer does not end the wait.
 */
import { ApiError, type Observed, type Operation } from "./client.ts";

export type WaitPolicy = {
  /** Used when the answer has no Retry-After. */
  defaultWaitS: number;
  minWaitS: number;
  maxWaitS: number;
  /** After this many milliseconds the wait ends with `OperationStillRunning`. */
  budgetMs: number;
  /** How many answers in a row may be lost (network, 5xx) before the wait gives up. */
  maxLostAnswers: number;
  now: () => number;
  sleep: (ms: number) => Promise<void>;
};

export const DEFAULT_WAIT: WaitPolicy = {
  defaultWaitS: 2,
  minWaitS: 1,
  maxWaitS: 10,
  budgetMs: 60_000,
  maxLostAnswers: 3,
  now: () => Date.now(),
  sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
};

export const isFinal = (operation: Operation) => operation.state === "succeeded" || operation.state === "failed";

/** The operation was still not final when the time for waiting ended; it goes on at the server. */
export class OperationStillRunning extends Error {
  readonly operation: Operation;

  constructor(operation: Operation) {
    super("The operation is not finished yet");
    this.operation = operation;
  }
}

export function pauseMs(retryAfter: number | null, policy: WaitPolicy): number {
  const seconds = retryAfter ?? policy.defaultWaitS;
  return Math.min(policy.maxWaitS, Math.max(policy.minWaitS, seconds)) * 1000;
}

export async function waitForOperation(
  first: Observed,
  ask: (id: string) => Promise<Observed>,
  onState: (operation: Operation) => void = () => {},
  policy: WaitPolicy = DEFAULT_WAIT,
): Promise<Operation> {
  const started = policy.now();
  let seen = first;
  let lost = 0;
  onState(seen.operation);
  while (!isFinal(seen.operation)) {
    if (policy.now() - started >= policy.budgetMs) throw new OperationStillRunning(seen.operation);
    await policy.sleep(pauseMs(seen.retryAfter, policy));
    try {
      seen = await ask(seen.operation.id);
      lost = 0;
      onState(seen.operation);
    } catch (error) {
      // a 404 or a 401 is an answer, not a lost one
      if (!(error instanceof ApiError) || (error.status > 0 && error.status < 500)) throw error;
      if (++lost > policy.maxLostAnswers) throw error;
    }
  }
  return seen.operation;
}

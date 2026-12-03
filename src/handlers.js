export class UnknownHandlerError extends Error {
  constructor(type) {
    super(`no handler registered for job type ${JSON.stringify(type)}`);
    this.name = 'UnknownHandlerError';
  }
}

/**
 * Handlers receive a normalized job. `attempt` is the 1-based attempt number
 * for this execution. Throwing any error triggers the retry policy.
 */
export const builtinHandlers = {
  async echo(job) {
    return { echoed: job.payload, jobId: job.id };
  },

  async fail_once(job) {
    if (job.attempt === 1) {
      throw new Error('fail_once: first attempt fails by design');
    }
    return { recovered: true, attempt: job.attempt };
  },

  async always_fail(job) {
    throw new Error(`always_fail: intentional failure on attempt ${job.attempt}`);
  },
};

export function resolveHandler(type, handlers = builtinHandlers) {
  const handler = handlers[type];
  if (typeof handler !== 'function') throw new UnknownHandlerError(type);
  return handler;
}

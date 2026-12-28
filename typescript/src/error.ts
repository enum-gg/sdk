/** Every failure this package reports about the API. Check `code`; `message` is for people. */
export class EnumError extends Error {
  override readonly name = 'EnumError';
  /** The HTTP status, or 0 when there was no answer. */
  readonly status: number;
  /** For example "invalid_key", "no_answer", "rate_limited". */
  readonly code: string;
  /** Seconds to wait, when the API said so. */
  readonly retryAfter: number | null;

  constructor(status: number, code: string, message: string, options: { cause?: unknown; retryAfter?: number | null } = {}) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.status = status;
    this.code = code;
    this.retryAfter = options.retryAfter ?? null;
  }
}

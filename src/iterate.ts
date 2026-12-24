const bufferedItems = 64;

/**
 * Turns a producer that pushes items into an async generator of `read(item)`. The producer waits while the buffer is
 * full, and is aborted when the loop ends early or `read` throws.
 */
export async function* iterate<T, Result>(
  produce: (push: (item: T) => void | Promise<void>, signal: AbortSignal) => Promise<unknown>,
  read: (item: T) => Result,
  signal?: AbortSignal,
): AsyncGenerator<Result, void, undefined> {
  const stop = new AbortController();
  const items: T[] = [];
  let outcome: { readonly error: unknown } | 'done' | undefined;
  let wakeReader = (): void => undefined;
  let wakeProducer = (): void => undefined;
  const push = (item: T): void | Promise<void> => {
    items.push(item);
    wakeReader();
    if (items.length < bufferedItems) return undefined;
    return new Promise<void>((resolve) => { wakeProducer = resolve; });
  };
  const producing = produce(push, signal === undefined ? stop.signal : AbortSignal.any([signal, stop.signal])).then(
    () => { outcome = 'done'; },
    (error: unknown) => { outcome = { error }; },
  ).finally(() => wakeReader());
  try {
    for (;;) {
      while (items.length > 0) {
        const ready = items.splice(0);
        wakeProducer();
        for (const item of ready) yield read(item);
      }
      if (outcome === 'done') return;
      if (outcome !== undefined) throw outcome.error;
      await new Promise<void>((resolve) => { wakeReader = resolve; });
    }
  } finally {
    if (outcome === undefined) stop.abort();
    wakeProducer();
    await producing;
  }
}

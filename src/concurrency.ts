/** Run async work over items with a bounded concurrency pool (no batch head-of-line blocking). */
export async function mapBounded<T>(
  items: readonly T[],
  limit: number,
  work: (item: T) => Promise<void>,
): Promise<void> {
  if (!items.length) return;
  let index = 0;
  let failed = false;
  let firstError: unknown;
  const workers = Array.from(
    { length: Math.min(Math.max(1, limit), items.length) },
    async () => {
      while (!failed && index < items.length) {
        const current = items[index++];
        try {
          await work(current);
        } catch (error) {
          if (!failed) {
            failed = true;
            firstError = error;
          }
          return;
        }
      }
    },
  );
  await Promise.all(workers);
  if (failed) throw firstError;
}

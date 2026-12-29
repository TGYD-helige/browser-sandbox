/** Run async work over items with a bounded concurrency pool (no batch head-of-line blocking). */
export async function mapBounded<T>(
  items: readonly T[],
  limit: number,
  work: (item: T) => Promise<void>,
): Promise<void> {
  if (!items.length) return;
  let index = 0;
  const workers = Array.from(
    { length: Math.min(Math.max(1, limit), items.length) },
    async () => {
      while (index < items.length) {
        const current = items[index++];
        await work(current);
      }
    },
  );
  await Promise.all(workers);
}

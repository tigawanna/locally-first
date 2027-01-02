import { V7Generator } from "uuidv7";

import type { SqlExecutor } from "./database";

export type CreateId = () => string;

/**
 * Creates ids that sort by time. The randomness comes from SQLite, which asks
 * the operating system for it. React Native has no `crypto`, and the seed of its
 * `Math.random` is small enough for two devices to share one.
 */
export async function createIdSource(database: SqlExecutor): Promise<CreateId> {
  const [seed] = await database.execute<{ hex: string }>(`SELECT hex(randomblob(16)) AS hex`);
  const words = seed!.hex.match(/.{8}/g)!.map((word) => Number.parseInt(word, 16));
  let [a, b, c, counter] = words as [number, number, number, number];

  /** The `sfc32` generator, with 128 bits of state. */
  function nextUint32(): number {
    const result = (((a + b) | 0) + counter) | 0;
    counter = (counter + 1) | 0;
    a = b ^ (b >>> 9);
    b = (c + (c << 3)) | 0;
    c = (((c << 21) | (c >>> 11)) + result) | 0;
    return result >>> 0;
  }
  // The first numbers still resemble the seed.
  for (let round = 0; round < 12; round++) nextUint32();

  const generator = new V7Generator({ nextUint32 });
  return () => generator.generate().toString();
}

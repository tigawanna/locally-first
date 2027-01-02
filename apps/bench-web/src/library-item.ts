/** A row of the size a media or notes app stores: about 600 bytes of JSON. */
export type LibraryItem = {
  id: string;
  title: string;
  overview: string;
  status: "planned" | "active" | "done";
  rating: number;
  favorite: boolean;
  tags: string[];
  externalIds: { catalog: string; archive: number };
  createdAt: number;
  updatedAt: number;
};

const overviewText =
  "A long-running story told in short chapters, following a small crew as they move between ports, " +
  "repair what they can, and keep a record of everyone they meet along the way. It gathers pace in " +
  "the middle third, and the ending leaves two of the main threads open on purpose. ";
const statuses = ["planned", "active", "done"] as const;
const firstCreatedAt = 1_760_000_000_000;

/** Deterministic row, so every run and every library version stores the same bytes. */
export function makeLibraryItem(index: number): LibraryItem {
  return {
    id: `item-${String(index).padStart(7, "0")}`,
    title: `Library item number ${index}`,
    overview: overviewText,
    status: statuses[index % statuses.length]!,
    rating: (index * 7) % 11,
    favorite: index % 9 === 0,
    tags: [`tag-${index % 12}`, `tag-${index % 31}`, "shared"],
    externalIds: { catalog: `cat-${index}`, archive: index * 3 },
    createdAt: firstCreatedAt + index * 60_000,
    updatedAt: firstCreatedAt + index * 60_000,
  };
}

export function makeLibraryItems(start: number, count: number): LibraryItem[] {
  return Array.from({ length: count }, (_, position) => makeLibraryItem(start + position));
}

/** `createdAt` of the oldest row among the newest `count` of a library of `rows`. */
export function createdAtOfNewest(rows: number, count: number): number {
  return firstCreatedAt + Math.max(0, rows - count) * 60_000;
}

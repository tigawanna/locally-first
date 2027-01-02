import { gte, useLiveQuery } from "@tanstack/react-db";
import { useLayoutEffect } from "react";

import type { BenchmarkDatabase } from "./database.ts";

export const visibleRowCount = 50;

/** The newest rows, the way a home screen shows them. Reports every committed render. */
export function ItemList(props: {
  database: BenchmarkDatabase;
  /** Oldest `createdAt` to ask for. Leave out to ask with `limit` alone. */
  createdSince?: number;
  onRowsCommitted: (rowCount: number) => void;
}) {
  const { database, createdSince, onRowsCommitted } = props;
  const { data: newestItems } = useLiveQuery((query) => {
    let items = query.from({ item: database.collections.items });
    if (createdSince !== undefined) {
      items = items.where(({ item }) => gte(item.createdAt, createdSince));
    }
    return items.orderBy(({ item }) => item.createdAt, "desc").limit(visibleRowCount);
  });

  // Runs once React has put the rows in the DOM, before the browser paints.
  useLayoutEffect(() => {
    onRowsCommitted(newestItems.length);
  });

  return (
    <ul>
      {newestItems.map((item) => (
        <li key={item.id} data-item-id={item.id}>
          <strong>{item.title}</strong> <span>{item.rating}</span> <p>{item.overview}</p>
        </li>
      ))}
    </ul>
  );
}

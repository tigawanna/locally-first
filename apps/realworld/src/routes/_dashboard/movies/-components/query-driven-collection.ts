import {
  addFakeWatchlistFn,
  fakeWatchlistSchema,
  getFakeWatchlistFn,
  removeFakeWatchlistFn,
  type FakeWatchlistItem,
} from "@/fake-data/fake-atchlist";
import { getFakeMovieByIdFn, getPaginatedFakeMoviesFn } from "@/fake-data/fake-moviees";
import { resolveSortOrder } from "@/lib/tanstack/db/pagination";
import { getQueryClient } from "@/lib/tanstack/query/queryclient";
import { parseWhereWithHandlers } from "@/lib/tanstack/db/query-context-parsers";
import { BasicIndex, createCollection, parseLoadSubsetOptions } from "@tanstack/db";
import { queryCollectionOptions } from "@tanstack/query-db-collection";

import {
  createBrowserWASQLitePersistence,
  openBrowserWASQLiteOPFSDatabase,
  persistedCollectionOptions,
} from "@tanstack/browser-db-sqlite-persistence";

export const PAGINATED_MOVIES_COLLECTION_QUERY_KEY = "query-driven-movies";
export const MOVIE_DETAILS_COLLECTION_QUERY_KEY = "query-driven-movie-details";
export const WATCHLIST_COLLECTION_QUERY_KEY = "query-driven-watchlist";

const MOVIE_SORT_KEYS = [
  "title",
  "overview",
  "vote_average",
  "release_date",
  "popularity",
] as const;

type MoviesWhereClause = {
  page?: { _eq: number };
  q?: { _eq?: string; _ilike?: string };
};

function parseSearchQ(where: MoviesWhereClause | null | undefined) {
  const raw = where?.q?._eq ?? where?.q?._ilike;
  if (!raw) return undefined;
  const stripped = raw.replace(/^%|%$/g, "").trim();
  return stripped || undefined;
}

export const queryDrivenMoviesCollection = createCollection(
  queryCollectionOptions({
    queryKey: [PAGINATED_MOVIES_COLLECTION_QUERY_KEY],
    queryFn: async (ctx) => {
      const where = parseWhereWithHandlers<MoviesWhereClause>(ctx.meta?.loadSubsetOptions?.where);
      const { sorts } = parseLoadSubsetOptions(ctx.meta?.loadSubsetOptions);
      const page = where?.page?._eq ?? 1;
      const q = parseSearchQ(where);
      const primarySort = sorts[0];
      const { sortBy, sortOrder: sortDirection } = resolveSortOrder({
        sortBy: primarySort ? String(primarySort.field.at(-1)) : undefined,
        sortOrder: primarySort?.direction,
        allowedKeys: MOVIE_SORT_KEYS,
        defaultSortBy: "vote_average",
        defaultSortOrder: "desc",
      });
      const response = await getPaginatedFakeMoviesFn({
        data: { page, perPage: 10, q, sortBy, sortDirection, includeTotal: true },
      });
      return response;
    },
    select: (data) => data.items,
    queryClient: getQueryClient(),
    getKey: (item) => item.id,
    autoIndex: "eager",
    defaultIndexType: BasicIndex,
    syncMode: "on-demand",
    staleTime: 1000 * 60 * 60,
  }),
);

type MovieDetailsWhereClause = {
  id?: { _eq: number };
};

/**
 * Movies loaded one at a time by an `eq(movie.id, ...)` filter.
 *
 * Kept apart from `queryDrivenMoviesCollection` because its rows are stamped with the list `page`
 * and `q` they came from. A movie loaded by id has neither, so it would replace the stamped row
 * and drop out of the list page that shows it.
 */
export const queryDrivenMovieDetailsCollection = createCollection(
  queryCollectionOptions({
    queryKey: [MOVIE_DETAILS_COLLECTION_QUERY_KEY],
    queryFn: async (ctx) => {
      const where = parseWhereWithHandlers<MovieDetailsWhereClause>(
        ctx.meta?.loadSubsetOptions?.where,
      );
      const movieId = where?.id?._eq;
      if (movieId === undefined) {
        throw new Error("queryDrivenMovieDetailsCollection needs an eq filter on the movie id");
      }
      const movie = await getFakeMovieByIdFn({ data: { id: movieId } });
      return movie ? [movie] : [];
    },
    queryClient: getQueryClient(),
    getKey: (item) => item.id,
    autoIndex: "eager",
    defaultIndexType: BasicIndex,
    syncMode: "on-demand",
    staleTime: 1000 * 60 * 60,
  }),
);

// export const queryDrivenWatchlistCollection = createCollection(
//   queryCollectionOptions({
//     queryKey: [WATCHLIST_COLLECTION_QUERY_KEY],
//     queryFn: async () => getFakeWatchlistFn(),
//     queryClient: getQueryClient(),
//     schema: fakeWatchlistSchema,
//     getKey: (item) => item.id,
//     autoIndex: "eager",
//     defaultIndexType: BasicIndex,
//     staleTime: 1000 * 60 * 60,
//     onInsert: async ({ transaction }) => {
//       await Promise.all(
//         transaction.mutations.map((mutation) =>
//           addFakeWatchlistFn({
//             data: {
//               id: mutation.modified.id,
//               movieId: mutation.modified.movieId,
//               createdAt: mutation.modified.createdAt,
//             } satisfies FakeWatchlistItem,
//           }),
//         ),
//       );
//     },
//     onDelete: async ({ transaction }) => {
//       await Promise.all(
//         transaction.mutations.map((mutation) =>
//           removeFakeWatchlistFn({ data: { id: String(mutation.key) } }),
//         ),
//       );
//     },
//   }),
// );

const database = await openBrowserWASQLiteOPFSDatabase({
  databaseName: "my-app.sqlite",
});

const persistence = createBrowserWASQLitePersistence({
  database,
});

const watchlistQueryOptions = queryCollectionOptions({
  queryKey: [WATCHLIST_COLLECTION_QUERY_KEY],
  queryFn: async () => getFakeWatchlistFn(),
  queryClient: getQueryClient(),
  schema: fakeWatchlistSchema,
  getKey: (item) => item.id,
  autoIndex: "eager",
  defaultIndexType: BasicIndex,
  staleTime: 1000 * 60 * 60,
  // Query collections do not refetch after a write; without it the optimistic row is rolled back.
  onInsert: async ({ transaction, collection }) => {
    await Promise.all(
      transaction.mutations.map((mutation) =>
        addFakeWatchlistFn({
          data: {
            id: mutation.modified.id,
            movieId: mutation.modified.movieId,
            createdAt: mutation.modified.createdAt,
            title: mutation.modified.title,
            poster_path: mutation.modified.poster_path,
            overview: mutation.modified.overview,
            vote_average: mutation.modified.vote_average,
            release_date: mutation.modified.release_date,
          } satisfies FakeWatchlistItem,
        }),
      ),
    );
    await collection.utils.refetch();
  },
  onDelete: async ({ transaction, collection }) => {
    await Promise.all(
      transaction.mutations.map((mutation) =>
        removeFakeWatchlistFn({ data: { id: String(mutation.key) } }),
      ),
    );
    await collection.utils.refetch();
  },
});

export const queryDrivenWatchlistCollection = createCollection({
  ...persistedCollectionOptions({
    persistence,
    schemaVersion: 2,
    ...watchlistQueryOptions,
  }),
  schema: fakeWatchlistSchema,
});

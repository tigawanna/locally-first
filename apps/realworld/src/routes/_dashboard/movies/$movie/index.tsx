import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import {
  Empty,
  EmptyContent,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@/components/ui/empty";
import { tmdbImageUrl } from "@/fake-data/tmdb";
import { eq, useLiveQuery } from "@tanstack/react-db";
import { createFileRoute, Link, notFound } from "@tanstack/react-router";
import { Film, Loader, Star } from "lucide-react";
import {
  queryDrivenMovieDetailsCollection,
  queryDrivenWatchlistCollection,
} from "../-components/query-driven-collection";

export const Route = createFileRoute("/_dashboard/movies/$movie/")({
  beforeLoad: ({ params }) => {
    if (!Number.isSafeInteger(Number(params.movie))) throw notFound();
  },
  component: RouteComponent,
  notFoundComponent: MovieNotFound,
  ssr: false,
});

function RouteComponent() {
  const { movie: movieId } = Route.useParams();
  const { data, isLoading, isLoadingError } = useLiveQuery((q) =>
    q
      .from({ movie: queryDrivenMovieDetailsCollection })
      .leftJoin({ watchlist: queryDrivenWatchlistCollection }, ({ movie, watchlist }) =>
        eq(movie.id, watchlist.movieId),
      )
      .where(({ movie }) => eq(movie.id, Number(movieId)))
      .select(({ movie, watchlist }) => ({
        id: movie.id,
        title: movie.title,
        overview: movie.overview,
        poster_path: movie.poster_path,
        vote_average: movie.vote_average,
        release_date: movie.release_date,
        watchlistId: watchlist.id,
        onWatchlist: watchlist.id ? true : false,
      }))
      .findOne(),
  );
  if (isLoading)
    return (
      <div className="h-screen flex w-full flex-col items-center justify-center ">
        <Loader className="w-10 h-10 animate-spin" />
      </div>
    );

  // A failed request also leaves `data` empty; the router's error page handles it.
  if (isLoadingError) throw new Error(`Could not load movie ${movieId}`);
  if (!data) return <MovieNotFound />;

  const poster = tmdbImageUrl(data.poster_path, "w342");

  return (
    <div className="min-h-screen flex h-full w-full flex-col items-center p-6">
      <Card className="max-w-xl w-full overflow-hidden py-0">
        {poster ? (
          <img src={poster} alt="" className="aspect-[2/3] max-h-80 w-full object-cover" />
        ) : null}
        <CardHeader>
          <CardTitle className="text-2xl font-bold text-wrap">{data.title}</CardTitle>
          <p className="text-muted-foreground flex items-center gap-2 text-sm">
            <Star className="size-3.5 fill-amber-400 text-amber-400" aria-hidden />
            {data.vote_average.toFixed(1)}
            <span>·</span>
            <span>{data.release_date}</span>
          </p>
        </CardHeader>
        <CardContent className="pb-6">
          <p className="text-sm text-muted-foreground text-pretty">{data.overview}</p>
        </CardContent>
      </Card>
    </div>
  );
}

function MovieNotFound() {
  const { movie: movieId } = Route.useParams();
  return (
    <Empty className="min-h-screen">
      <EmptyHeader>
        <EmptyMedia variant="icon">
          <Film aria-hidden />
        </EmptyMedia>
        <EmptyTitle>Movie not found</EmptyTitle>
        <EmptyDescription>There is no movie with the id “{movieId}”.</EmptyDescription>
      </EmptyHeader>
      <EmptyContent>
        <Link to="/movies" className="btn btn-primary btn-sm">
          Browse movies
        </Link>
      </EmptyContent>
    </Empty>
  );
}

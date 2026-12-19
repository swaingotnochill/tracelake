import { createRootRoute, createRoute, createRouter, parseSearchWith } from "@tanstack/react-router";
import { Shell } from "./components/Shell";
import { parseCompareSearch, parseResultsSearch, parseSearchValue, parseTraceSearch } from "./lib/search";
import { HomePage, NotFoundPage, RouteError } from "./pages/Fallbacks";
import { ComparePage } from "./pages/ComparePage";
import { SearchPage } from "./pages/SearchPage";
import { TracePage } from "./pages/TracePage";
import { TablesPage } from "./pages/TablesPage";

// Every page is under /ui (where the server serves the app). Namespace pages
// sit below /t/ so that a tenant can be called anything, even "assets".
const rootRoute = createRootRoute({ component: Shell, notFoundComponent: NotFoundPage });

const homeRoute = createRoute({ getParentRoute: () => rootRoute, path: "/", component: HomePage });

const namespaceRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/t/$tenant/$namespace",
  validateSearch: parseResultsSearch,
  component: SearchPage,
});

const traceRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/t/$tenant/$namespace/trace/$traceId",
  validateSearch: parseTraceSearch,
  component: TracePage,
});

// Two traces side by side: ?a=<trace id>&b=<trace id>.
const compareRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/t/$tenant/$namespace/compare",
  validateSearch: parseCompareSearch,
  component: ComparePage,
});

const tablesRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/t/$tenant/$namespace/tables",
  validateSearch: (search: Record<string, unknown>): { table?: string } => {
    const table = typeof search.table === "string" && search.table.length > 0 ? search.table : undefined;
    return table ? { table } : {};
  },
  component: TablesPage,
});

const routeTree = rootRoute.addChildren([homeRoute, namespaceRoute, traceRoute, compareRoute, tablesRoute]);

export const router = createRouter({
  routeTree,
  basepath: "/ui",
  // Links carry only the parameters the pages define.
  search: { strict: true },
  parseSearch: parseSearchWith(parseSearchValue),
  defaultErrorComponent: RouteError,
  defaultNotFoundComponent: NotFoundPage,
});

declare module "@tanstack/react-router" {
  interface Register {
    router: typeof router;
  }
}

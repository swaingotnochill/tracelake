import { QueryCache, QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider } from "@tanstack/react-router";
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { getToken, isApiError } from "./api/client";
import { ErrorBoundary } from "./components/ErrorBoundary";
import { authStore } from "./lib/authStore";
import { rememberInitialAddress } from "./lib/initialAddress";
import { router } from "./router";
import { applyTheme, getInitialTheme } from "./lib/theme";
import "@fontsource-variable/geist";
import "./styles.css";

applyTheme(getInitialTheme());
rememberInitialAddress();

const queryClient = new QueryClient({
  queryCache: new QueryCache({
    // Any 401 opens the token dialog, whichever request hit it.
    onError: (error) => {
      if (isApiError(error) && error.kind === "unauthorized") authStore.demand(getToken() !== null);
    },
  }),
  defaultOptions: {
    // Failures are shown at once with a Retry button instead of being retried silently.
    queries: { retry: false, refetchOnWindowFocus: false, staleTime: 5_000 },
  },
});

const root = document.getElementById("root");
if (root) {
  createRoot(root).render(
    <StrictMode>
      <ErrorBoundary>
        <QueryClientProvider client={queryClient}>
          <RouterProvider router={router} />
        </QueryClientProvider>
      </ErrorBoundary>
    </StrictMode>,
  );
}

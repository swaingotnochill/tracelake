import { type QueryClient, infiniteQueryOptions, queryOptions } from "@tanstack/react-query";
import type { SearchRequest } from "../lib/filters";
import { request } from "./client";
import { isDeletedTrace, isNamespaceList, isNamespaceSchema, isRecord, isRecordList, isSearchPage, isTableList, isTableSchema, isTrace, isWhoami } from "./shapes";
import type { SearchPage } from "./types";

const NAMESPACE_REFRESH_MS = 10_000;

const segment = (value: string) => encodeURIComponent(value);

/** Tenants and namespaces for the sidebar; refreshed every few seconds. */
export const namespacesQuery = () =>
  queryOptions({
    queryKey: ["namespaces"],
    queryFn: ({ signal }) => request("/v1/namespaces", { signal, accept: isNamespaceList }),
    refetchInterval: NAMESPACE_REFRESH_MS,
    staleTime: NAMESPACE_REFRESH_MS / 2,
  });

export interface SearchAnswer {
  page: SearchPage;
  /**
   * The namespace's last write time as the server reported it just before
   * the first page was searched (null when it could not be read, and on later
   * pages). A later value in the sidebar means spans were written that these
   * results may not include.
   */
  lastWriteBefore: string | null;
}

/** Reads the namespace list afresh (the sidebar gets the new list too) and picks one namespace's last write time. */
async function lastWriteOf(client: QueryClient, tenant: string, namespace: string): Promise<string | null> {
  try {
    const list = await client.fetchQuery({ ...namespacesQuery(), staleTime: 0 });
    return list.namespaces.find((entry) => entry.tenant_id === tenant && entry.namespace === namespace)?.last_write_time ?? null;
  } catch {
    // The search itself will report what is wrong with the server, if anything.
    return null;
  }
}

/**
 * Trace search, one page per request: the first without a cursor, each next
 * one with the previous page's next_cursor. While new filters load, the
 * previous results of the same namespace stay on screen; another
 * namespace's results never do.
 */
export const searchQuery = (body: SearchRequest) =>
  infiniteQueryOptions({
    queryKey: ["search", body.tenant_id, body.namespace, body],
    queryFn: async ({ signal, client, pageParam }): Promise<SearchAnswer> => {
      const lastWriteBefore = pageParam === null ? await lastWriteOf(client, body.tenant_id, body.namespace) : null;
      const page = await request("/v1/traces/search", {
        method: "POST",
        body: pageParam === null ? body : { ...body, cursor: pageParam },
        signal,
        accept: isSearchPage,
      });
      return { page, lastWriteBefore };
    },
    initialPageParam: null as string | null,
    getNextPageParam: (last: SearchAnswer) => last.page.next_cursor ?? undefined,
    placeholderData: (previous, previousQuery) =>
      previousQuery?.queryKey[1] === body.tenant_id && previousQuery.queryKey[2] === body.namespace ? previous : undefined,
  });

export const traceQuery = (tenant: string, namespace: string, traceId: string) =>
  queryOptions({
    queryKey: ["trace", tenant, namespace, traceId],
    queryFn: ({ signal }) =>
      request(`/v1/traces/${segment(tenant)}/${segment(namespace)}/${segment(traceId)}`, { signal, accept: isTrace }),
    staleTime: 30_000,
  });

const SCHEMA_STALE_MS = 10 * 60_000;

/**
 * The namespace's schema: its attribute paths with their types, and every
 * model, tag, span type and score name in it, for the filter dropdowns. Kept
 * for ten minutes.
 */
export const schemaQuery = (tenant: string, namespace: string) =>
  queryOptions({
    queryKey: ["schema", tenant, namespace],
    queryFn: ({ signal }) => request(`/v1/namespaces/${segment(tenant)}/${segment(namespace)}/schema`, { signal, accept: isNamespaceSchema }),
    staleTime: SCHEMA_STALE_MS,
    gcTime: SCHEMA_STALE_MS,
    retry: false,
  });

// Debugging (trace page):

/** What the token in use may do; asked again whenever the token changes (the token dialog invalidates every query). */
export const whoamiQuery = () =>
  queryOptions({
    queryKey: ["whoami"],
    queryFn: ({ signal }) => request("/v1/whoami", { signal, accept: isWhoami }),
    staleTime: 60_000,
  });

/** Deletes one trace for everyone. The server answers 403 to a token that may only read or belongs to another tenant. */
export const deleteTrace = (tenant: string, namespace: string, traceId: string) =>
  request(`/v1/traces/${segment(tenant)}/${segment(namespace)}/${segment(traceId)}`, { method: "DELETE", accept: isDeletedTrace });

/**
 * Forgets everything cached about a deleted trace: the trace itself, and every
 * search of its namespace, so no list shows it again. The sidebar's counts are
 * read afresh.
 */
export function forgetTrace(client: QueryClient, tenant: string, namespace: string, traceId: string): void {
  client.removeQueries({ queryKey: ["search", tenant, namespace] });
  client.removeQueries({ queryKey: ["trace", tenant, namespace, traceId] });
  void client.invalidateQueries({ queryKey: ["namespaces"] });
}

const tablePath = (tenant: string, namespace: string, table: string) =>
  `/v1/tables/${segment(tenant)}/${segment(namespace)}/${segment(table)}`;

/** Registered tables of one namespace. */
export const tablesQuery = (tenant: string, namespace: string) =>
  queryOptions({
    queryKey: ["tables", tenant, namespace],
    queryFn: ({ signal }) => request(`/v1/tables/${segment(tenant)}/${segment(namespace)}`, { signal, accept: isTableList }),
    staleTime: 30_000,
  });

export const tableSchemaQuery = (tenant: string, namespace: string, table: string) =>
  queryOptions({
    queryKey: ["table-schema", tenant, namespace, table],
    queryFn: ({ signal }) => request(`${tablePath(tenant, namespace, table)}/schema`, { signal, accept: isTableSchema }),
    staleTime: SCHEMA_STALE_MS,
    gcTime: SCHEMA_STALE_MS,
  });

export const tableRecordsQuery = (tenant: string, namespace: string, table: string, projection: string[], limit: number) =>
  queryOptions({
    queryKey: ["table-records", tenant, namespace, table, projection, limit],
    queryFn: ({ signal }) =>
      request(`${tablePath(tenant, namespace, table)}/query`, {
        method: "POST",
        body: { projection, limit },
        signal,
        accept: isRecordList,
      }),
  });

export const tableRecordQuery = (tenant: string, namespace: string, table: string, recordId: string) =>
  queryOptions({
    queryKey: ["table-record", tenant, namespace, table, recordId],
    queryFn: ({ signal }) => request(`${tablePath(tenant, namespace, table)}/records/${segment(recordId)}`, { signal, accept: isRecord }),
  });

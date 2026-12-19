import { Link } from "@tanstack/react-router";
import { Database, Table2 } from "lucide-react";

interface Props {
  tenant: string;
  namespace: string;
  active: "traces" | "tables";
}

/** Links between a namespace's trace search and its typed tables. */
export function NamespaceTabs({ tenant, namespace, active }: Props) {
  return (
    <nav className="page-tabs" aria-label="Namespace views" data-testid="namespace-tabs">
      <Link
        to="/t/$tenant/$namespace"
        params={{ tenant, namespace }}
        search={{}}
        className={active === "traces" ? "page-tab active" : "page-tab"}
        aria-current={active === "traces" ? "page" : undefined}
        data-testid="tab-traces"
      >
        <Database size={13} /> Traces
      </Link>
      <Link
        to="/t/$tenant/$namespace/tables"
        params={{ tenant, namespace }}
        search={{}}
        className={active === "tables" ? "page-tab active" : "page-tab"}
        aria-current={active === "tables" ? "page" : undefined}
        data-testid="tab-tables"
      >
        <Table2 size={13} /> Tables
      </Link>
    </nav>
  );
}

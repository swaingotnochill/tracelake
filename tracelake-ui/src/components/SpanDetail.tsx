import { X } from "lucide-react";
import type { ReactNode } from "react";
import type { DetailTab } from "../lib/search";
import { cost, duration, exactCount, timestamp } from "../lib/format";
import { type SpanNode, spanTypeName } from "../lib/tree";
import { SpanTypeIcon, StatusBadge } from "./icons";
import { AttributeTable } from "./AttributeTable";
import { JsonView } from "./JsonView";

const TABS: { id: DetailTab; label: string }[] = [
  { id: "overview", label: "Overview" },
  { id: "input", label: "Input" },
  { id: "output", label: "Output" },
  { id: "attributes", label: "Attributes" },
  { id: "raw", label: "Raw" },
];

interface Props {
  node: SpanNode;
  tab: DetailTab;
  onTab: (tab: DetailTab) => void;
  onSelect: (spanId: string) => void;
  onClose: () => void;
  /** Whether the parent id refers to a span that is in this trace. */
  parentKnown: boolean;
  /** Large payloads are drawn whole instead of only their beginning. */
  full: boolean;
  onFull: () => void;
  /** Text that narrows the attributes table. */
  attributeFilter: string;
  onAttributeFilter: (text: string | undefined) => void;
  /** JSON nodes of the input, output and raw data that were opened or closed by hand. */
  jsonToggled: ReadonlySet<string>;
  onJsonToggle: (key: string) => void;
}

function Fact({ label, children, testId }: { label: string; children: ReactNode; testId?: string }) {
  return (
    <>
      <dt>{label}</dt>
      <dd data-testid={testId}>{children}</dd>
    </>
  );
}

/** Everything about the selected span. */
export function SpanDetail({ node, tab, onTab, onSelect, onClose, parentKnown, full, onFull, attributeFilter, onAttributeFilter, jsonToggled, onJsonToggle }: Props) {
  const { span } = node;
  const payload = { showAll: full, onShowAll: onFull, toggled: jsonToggled, onToggle: onJsonToggle };
  return (
    <aside className="detail" aria-label="Selected span" data-testid="span-detail" data-span-id={span.span_id}>
      <div className="detail-header">
        <SpanTypeIcon type={span.span_type} />
        <h2 title={span.name || "This span has no name"} className={span.name === "" ? "muted" : undefined} data-testid="detail-name">
          {span.name || "(no name)"}
        </h2>
        <StatusBadge status={span.status} />
        <button type="button" className="icon-button" onClick={onClose} aria-label="Close the span details" title="Close" data-testid="detail-close">
          <X size={16} />
        </button>
      </div>
      <div className="tabs" role="tablist">
        {TABS.map(({ id, label }) => (
          <button key={id} type="button" role="tab" aria-selected={tab === id} className={tab === id ? "tab active" : "tab"} onClick={() => onTab(id)} data-testid={`tab-${id}`}>
            {label}
          </button>
        ))}
      </div>
      <div className="detail-body" role="tabpanel" data-testid={`panel-${tab}`}>
        {tab === "overview" ? <Overview node={node} onSelect={onSelect} parentKnown={parentKnown} payload={payload} /> : null}
        {tab === "input" ? <JsonView value={span.input} label="input" {...payload} /> : null}
        {tab === "output" ? <JsonView value={span.output} label="output" {...payload} /> : null}
        {tab === "attributes" ? <AttributeTable attributes={span.attributes ?? null} filter={attributeFilter} onFilter={onAttributeFilter} /> : null}
        {tab === "raw" ? <JsonView value={span} label="data" {...payload} /> : null}
      </div>
    </aside>
  );
}

interface Payload {
  showAll: boolean;
  onShowAll: () => void;
  toggled: ReadonlySet<string>;
  onToggle: (key: string) => void;
}

function Overview({ node, onSelect, parentKnown, payload }: Pick<Props, "node" | "onSelect" | "parentKnown"> & { payload: Payload }) {
  const { span } = node;
  const elapsed = node.endMs === null ? null : node.endMs - node.startMs;
  return (
    <>
      {span.error ? (
        <div className="error-box" data-testid="detail-error">
          <strong>Error</strong>
          <pre>{span.error}</pre>
        </div>
      ) : null}
      <dl className="facts">
        <Fact label="Status" testId="detail-status">
          <span className={`status-${span.status}`}>{span.status}</span>
        </Fact>
        <Fact label="Type">{typeof span.span_type === "string" ? span.span_type : `custom: ${spanTypeName(span.span_type)}`}</Fact>
        <Fact label="Span ID" testId="detail-span-id">
          <code>{span.span_id}</code>
        </Fact>
        <Fact label="Parent" testId="detail-parent">
          {span.parent_span_id === null ? (
            "none (root span)"
          ) : parentKnown ? (
            <button type="button" className="link-button" onClick={() => onSelect(span.parent_span_id as string)}>
              <code>{span.parent_span_id}</code>
            </button>
          ) : (
            <>
              <code>{span.parent_span_id}</code> <span className="warning-text">not received: it is not in this trace</span>
            </>
          )}
        </Fact>
        <Fact label="Start">
          <span title={span.start_time}>{timestamp(span.start_time)}</span>
        </Fact>
        <Fact label="End">{span.end_time ? <span title={span.end_time}>{timestamp(span.end_time)}</span> : "not finished"}</Fact>
        <Fact label="Duration" testId="detail-duration">
          {duration(elapsed)}
        </Fact>
        <Fact label="Model" testId="detail-model">
          {span.model ?? "–"}
          {span.provider ? <span className="muted"> ({span.provider})</span> : null}
        </Fact>
        <Fact label="Tokens" testId="detail-tokens">
          {span.tokens ? (
            <>
              {exactCount(span.tokens.total)} total <span className="muted">({exactCount(span.tokens.prompt)} prompt + {exactCount(span.tokens.completion)} completion)</span>
            </>
          ) : (
            "–"
          )}
        </Fact>
        <Fact label="Cost" testId="detail-cost">
          {cost(span.cost_usd)}
          {typeof span.cost_usd === "number" ? <span className="muted"> ({span.cost_usd} USD)</span> : null}
        </Fact>
        <Fact label="Trace" testId="detail-trace">
          <code>{span.trace_id}</code>
          <span className="muted">
            {" "}
            in {span.tenant_id} / {span.namespace}
          </span>
        </Fact>
        <Fact label="Tags">
          {span.tags && span.tags.length > 0 ? (
            <span className="chips">
              {span.tags.map((tag) => (
                <span key={tag} className="chip">
                  {tag}
                </span>
              ))}
            </span>
          ) : (
            "–"
          )}
        </Fact>
        <Fact label="Scores" testId="detail-scores">
          {span.scores && span.scores.length > 0 ? (
            <span className="chips">
              {span.scores.map((score) => (
                <span key={score.name} className="chip">
                  {score.name}: {score.value}
                </span>
              ))}
            </span>
          ) : (
            "–"
          )}
        </Fact>
      </dl>
      <h3>Input</h3>
      <JsonView value={span.input} label="input" {...payload} />
      <h3>Output</h3>
      <JsonView value={span.output} label="output" {...payload} />
    </>
  );
}

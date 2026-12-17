import { Bot, Box, CircleAlert, CircleCheck, Cpu, FlaskConical, Puzzle, Search, Sparkles, Timer, Workflow, Wrench } from "lucide-react";
import type { SpanStatus, SpanType } from "../api/types";
import { spanTypeName } from "../lib/tree";

const ICON_SIZE = 14;

/** One icon per span type, so the tree can be read at a glance. */
export function SpanTypeIcon({ type }: { type: SpanType }) {
  const name = spanTypeName(type);
  const label = typeof type === "string" ? type : `custom: ${name}`;
  const icon = (() => {
    switch (type) {
      case "llm":
        return <Sparkles size={ICON_SIZE} />;
      case "tool":
        return <Wrench size={ICON_SIZE} />;
      case "retriever":
        return <Search size={ICON_SIZE} />;
      case "agent":
        return <Bot size={ICON_SIZE} />;
      case "chain":
        return <Workflow size={ICON_SIZE} />;
      case "eval":
        return <FlaskConical size={ICON_SIZE} />;
      case "system":
        return <Cpu size={ICON_SIZE} />;
      default:
        return typeof type === "string" ? <Box size={ICON_SIZE} /> : <Puzzle size={ICON_SIZE} />;
    }
  })();
  return (
    <span className={`type-icon type-${typeof type === "string" ? type : "custom"}`} title={label} aria-label={label} data-type={name}>
      {icon}
    </span>
  );
}

export function StatusIcon({ status }: { status: SpanStatus }) {
  if (status === "ok") return <CircleCheck size={ICON_SIZE} aria-label="ok" />;
  if (status === "timeout") return <Timer size={ICON_SIZE} aria-label="timeout" />;
  return <CircleAlert size={ICON_SIZE} aria-label="error" />;
}

export function StatusBadge({ status }: { status: SpanStatus }) {
  return (
    <span className={`status-badge status-${status}`} data-status={status}>
      <StatusIcon status={status} /> {status}
    </span>
  );
}

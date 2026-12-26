type BadgeVariant =
  | "ready"
  | "not_ready"
  | "alive"
  | "active"
  | "inactive"
  | "unready"
  | "unavailable"
  | "ok"
  | "invalid"
  | "neutral";

const VARIANT_STYLES: Record<
  BadgeVariant,
  { wrap: string; dot: string; label: string }
> = {
  ready: {
    wrap: "border-emerald-500/25 bg-emerald-500/10 text-emerald-300",
    dot: "bg-emerald-400",
    label: "Ready",
  },
  active: {
    wrap: "border-emerald-500/25 bg-emerald-500/10 text-emerald-300",
    dot: "bg-emerald-400",
    label: "Active",
  },
  alive: {
    wrap: "border-emerald-500/25 bg-emerald-500/10 text-emerald-300",
    dot: "bg-emerald-400",
    label: "Alive",
  },
  ok: {
    wrap: "border-emerald-500/25 bg-emerald-500/10 text-emerald-300",
    dot: "bg-emerald-400",
    label: "OK",
  },
  unready: {
    wrap: "border-amber-500/25 bg-amber-500/10 text-amber-300",
    dot: "bg-amber-400",
    label: "Unready",
  },
  not_ready: {
    wrap: "border-rose-500/25 bg-rose-500/10 text-rose-300",
    dot: "bg-rose-400",
    label: "Not Ready",
  },
  inactive: {
    wrap: "border-amber-500/25 bg-amber-500/10 text-amber-300",
    dot: "bg-amber-400",
    label: "Inactive",
  },
  unavailable: {
    wrap: "border-rose-500/25 bg-rose-500/10 text-rose-300",
    dot: "bg-rose-400",
    label: "Unavailable",
  },
  invalid: {
    wrap: "border-rose-500/25 bg-rose-500/10 text-rose-300",
    dot: "bg-rose-400",
    label: "Invalid",
  },
  neutral: {
    wrap: "border-slate-700 bg-slate-800/60 text-slate-300",
    dot: "bg-slate-400",
    label: "Unknown",
  },
};

interface StatusBadgeProps {
  variant: BadgeVariant;
  label?: string;
}

export function StatusBadge({ variant, label }: StatusBadgeProps) {
  const style = VARIANT_STYLES[variant] ?? VARIANT_STYLES.neutral;
  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-medium tracking-wide ${style.wrap}`}
    >
      <span className={`h-1.5 w-1.5 rounded-full ${style.dot}`} aria-hidden="true" />
      {label ?? style.label}
    </span>
  );
}

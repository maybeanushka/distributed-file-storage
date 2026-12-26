import type { LucideIcon } from "lucide-react";

interface MetricCardProps {
  label: string;
  value: string;
  sublabel?: string;
  icon: LucideIcon;
  loading?: boolean;
  tone?: "default" | "blue" | "emerald" | "amber" | "rose";
}

const ICON_TONE: Record<NonNullable<MetricCardProps["tone"]>, string> = {
  default: "border-slate-800 bg-slate-900/90 text-slate-300",
  blue: "border-blue-500/25 bg-blue-500/10 text-blue-400",
  emerald: "border-emerald-500/25 bg-emerald-500/10 text-emerald-400",
  amber: "border-amber-500/25 bg-amber-500/10 text-amber-400",
  rose: "border-rose-500/25 bg-rose-500/10 text-rose-400",
};

export function MetricCard({
  label,
  value,
  sublabel,
  icon: Icon,
  loading = false,
  tone = "blue",
}: MetricCardProps) {
  return (
    <div className="rounded-lg border border-[#1c2a42] bg-[#0c1424] p-4 transition-colors hover:border-[#283c5e]">
      <div className="flex items-start justify-between gap-3">
        <p className="text-xs font-medium uppercase tracking-wider text-slate-400">
          {label}
        </p>
        <div
          className={`flex h-7 w-7 shrink-0 items-center justify-center rounded-md border ${ICON_TONE[tone]}`}
        >
          <Icon className="h-3.5 w-3.5" aria-hidden="true" />
        </div>
      </div>

      {loading ? (
        <div className="mt-3 space-y-2">
          <div className="h-7 w-24 animate-pulse rounded bg-slate-800/80" />
          <div className="h-3.5 w-32 animate-pulse rounded bg-slate-800/60" />
        </div>
      ) : (
        <div className="mt-2.5">
          <p className="font-mono text-2xl font-semibold tracking-tight text-slate-100 tabular-nums">
            {value}
          </p>
          {sublabel && (
            <p className="mt-1 text-xs leading-relaxed text-slate-400">
              {sublabel}
            </p>
          )}
        </div>
      )}
    </div>
  );
}

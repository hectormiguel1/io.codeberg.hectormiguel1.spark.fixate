#!/usr/bin/env python3
"""
Streamlined perf-data analysis for the Fixate native engine.

Removes the per-agent `perf` wrangling (pager hang, DSO-hash matching, multi-event
parsing) so analysis effort goes into reading CODE, not fighting tooling. Emits one
structured markdown report: per-event self-time (filtered to the native .so),
call-graph top callers, perf-stat efficiency metrics (IPC / miss-rates / frontend
stall), and instruction-level annotate hotspots for chosen symbols.

The report tells you WHERE the cost is (symbol + hot instruction/address). It does NOT
tell you WHY — that is what reading the Odin source is for. Every finding must cite
the actual code (file:line + snippet); this tool only points you at it.

Usage:
  perf_analyze.py <perf.data> [--stat <statfile>] [--annotate sym1,sym2,...]
                  [--top N] [--dso SUBSTR] [--events ev1,ev2,...]

Examples:
  python3 scripts/perf_analyze.py /tmp/nested-base.data --stat /tmp/nested-base-stat.txt \
      --annotate 'writer::write_nested_array_flat,parser::parse_normal_record' --top 15
"""
import argparse
import os
import re
import subprocess
import sys

ENV = {**os.environ, "PAGER": "cat"}  # the gotcha: perf hangs/empties through a pager


def run(cmd):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, env=ENV,
                              timeout=300).stdout
    except Exception as e:  # noqa
        return f"<<perf failed: {e}>>"


def detect_dso(data, hint):
    """Return the recorded DSO name matching `hint` (e.g. 'libfixate_core')."""
    out = run(["perf", "buildid-list", "-i", data])
    for ln in out.splitlines():
        if hint in ln:
            # buildid-list line: "<buildid> <path>"; take the basename token
            tok = ln.split()[-1]
            return os.path.basename(tok)
    return None


def parse_report(data, top, dso_substr):
    """Per-event flat self-time, filtered to the native DSO. Returns {event: [(pct, sym)]}."""
    out = run(["perf", "report", "-i", data, "--stdio", "--no-children",
               "-g", "none", "--percent-limit", "0.1"])
    sections, cur, ev = {}, [], None
    ev_re = re.compile(r"of event '([^']+)'")
    for ln in out.splitlines():
        m = ev_re.search(ln)
        if m:
            if ev is not None:
                sections[ev] = cur
            ev, cur = m.group(1), []
            continue
        if ev is None or ("[.]" not in ln and "[k]" not in ln):
            continue
        if dso_substr not in ln:
            continue
        pm = re.match(r"\s*(\d+\.\d+)%", ln)
        if not pm:
            continue
        sym = re.split(r"\[[.k]\]", ln, maxsplit=1)[-1].strip()
        if len(cur) < top:
            cur.append((float(pm.group(1)), sym))
    if ev is not None:
        sections[ev] = cur
    return sections


def parse_callgraph(data, dso_substr, depth=18):
    out = run(["perf", "report", "-i", data, "--stdio", "-g", "graph,0.5,caller",
               "--percent-limit", "1"])
    keep, n = [], 0
    started = False
    for ln in out.splitlines():
        if "of event 'cycles" in ln:
            started = True
            continue
        if started and "of event" in ln:  # next event -> stop (cycles only)
            break
        if started and ln.strip() and not ln.startswith("#"):
            keep.append(ln.rstrip())
            n += 1
            if n >= depth:
                break
    return keep


STAT_FIELDS = ["cycles", "instructions", "cache-references", "cache-misses",
               "branch-instructions", "branch-misses", "l1-dcache-loads",
               "l1-dcache-load-misses", "dtlb-load-misses", "stalled-cycles-frontend"]


def parse_stat(statfile):
    txt = open(statfile).read()
    vals = {}
    for f in STAT_FIELDS:
        m = re.search(r"([\d,]+)\s+" + re.escape(f) + r"(?::u)?\b", txt)
        if m:
            vals[f] = int(m.group(1).replace(",", ""))
    elapsed = re.search(r"([\d.]+)\s+seconds time elapsed", txt)
    m = {}
    g = vals.get
    if g("instructions") and g("cycles"):
        m["IPC"] = g("instructions") / g("cycles")
        m["frontend_stall_%"] = 100 * g("stalled-cycles-frontend", 0) / g("cycles")
    if g("cache-misses") and g("cache-references"):
        m["cache_miss_%"] = 100 * g("cache-misses") / g("cache-references")
    if g("branch-misses") and g("branch-instructions"):
        m["branch_mispredict_%"] = 100 * g("branch-misses") / g("branch-instructions")
    if g("l1-dcache-load-misses") and g("l1-dcache-loads"):
        m["l1_dcache_miss_%"] = 100 * g("l1-dcache-load-misses") / g("l1-dcache-loads")
    if elapsed:
        m["wall_s"] = float(elapsed.group(1))
    return vals, m


def annotate(data, sym, top):
    # NOTE: avoid `--percent-type global` — rejected by some perf builds. Default
    # per-symbol percentages are fine for ranking the hot instructions.
    out = run(["perf", "annotate", "-i", data, "--stdio", "--no-source", sym])
    rows = []
    for ln in out.splitlines():
        # annotate sample lines: "   12.34 :   401abc:   mov ..."
        m = re.match(r"\s*(\d+\.\d+)\s*:\s*([0-9a-f]+):\s*(.*)", ln)
        if m:
            rows.append((float(m.group(1)), m.group(2), m.group(3).strip()))
    rows.sort(reverse=True)
    return rows[:top]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("data")
    ap.add_argument("--stat")
    ap.add_argument("--annotate", default="")
    ap.add_argument("--top", type=int, default=15)
    ap.add_argument("--dso", default="libfixate_core")
    ap.add_argument("--callgraph", action="store_true",
                    help="include caller-view call-graph (SLOW on multi-GB captures)")
    ap.add_argument("--auto-annotate", type=int, default=0, metavar="N",
                    help="auto-annotate the top-N cycles self-time symbols")
    ap.add_argument("--compare", metavar="BASE.data",
                    help="diff cycles self-time vs an earlier capture (BASE - this)")
    ap.add_argument("--compare-stat", metavar="BASE-stat.txt",
                    help="diff the aggregate metrics vs an earlier stat file")
    args = ap.parse_args()

    print(f"# perf analysis: {args.data}\n")
    dso = detect_dso(args.data, args.dso)
    print(f"native DSO: `{dso or '(' + args.dso + ' not found in buildid-list)'}`\n")

    if args.stat:
        vals, m = parse_stat(args.stat)
        print("## Aggregate (perf stat)\n")
        for k in ("IPC", "l1_dcache_miss_%", "cache_miss_%", "branch_mispredict_%",
                  "frontend_stall_%", "wall_s"):
            if k in m:
                print(f"- **{k}**: {m[k]:.3f}")
        print()

    cur_events = parse_report(args.data, max(args.top, 40), args.dso)
    print("## Self-time per event (native DSO only)\n")
    for ev, rows in cur_events.items():
        print(f"### {ev}")
        for pct, sym in rows[:args.top]:
            print(f"  {pct:6.2f}%  {sym}")
        print()

    if args.compare:
        base = {s: p for p, s in parse_report(args.compare, 200, args.dso).get("cycles:u", [])}
        cur = {s: p for p, s in cur_events.get("cycles:u", [])}
        deltas = sorted(((cur.get(s, 0.0) - base.get(s, 0.0), s)
                         for s in set(base) | set(cur)), key=lambda x: abs(x[0]), reverse=True)
        print(f"## Cycles self-time delta vs {args.compare} (negative = improved)\n")
        for d, s in deltas[:20]:
            if abs(d) >= 0.2:
                print(f"  {d:+6.2f}pp  {s}  ({base.get(s,0):.2f} -> {cur.get(s,0):.2f})")
        if args.compare_stat and args.stat:
            _, mb = parse_stat(args.compare_stat)
            _, mc = parse_stat(args.stat)
            print("\n### metric delta")
            for k in ("IPC", "l1_dcache_miss_%", "frontend_stall_%", "wall_s"):
                if k in mb and k in mc:
                    print(f"  {k}: {mb[k]:.3f} -> {mc[k]:.3f}  ({mc[k]-mb[k]:+.3f})")
        print()

    if args.callgraph:
        print("## Call-graph (cycles, caller view)\n```")
        for ln in parse_callgraph(args.data, args.dso):
            print(ln)
        print("```\n")

    syms = [s for s in args.annotate.split(",") if s.strip()]
    if args.auto_annotate:
        syms += [s for _, s in cur_events.get("cycles:u", [])[:args.auto_annotate]
                 if s not in syms and "::" in s]  # native symbols only
    if syms:
        print("## Instruction-level hotspots (annotate)\n")
        for sym in syms:
            print(f"### {sym}")
            rows = annotate(args.data, sym.strip(), 12)
            if not rows:
                print("  (no samples / symbol not found)")
            for pct, addr, insn in rows:
                print(f"  {pct:6.2f}%  {addr}:  {insn}")
            print()
    print("\n> Reminder: this shows WHERE. Open the cited Odin source for WHY — "
          "every finding must quote file:line + the actual code.")


if __name__ == "__main__":
    sys.exit(main())

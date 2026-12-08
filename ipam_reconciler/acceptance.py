"""Command-line acceptance runner for the IPAM conflict-resolution work."""

from __future__ import annotations

import argparse
import json
import time
from typing import Any, Dict, List, Optional

from .benchmark import run_p95_benchmark
from .chaos import run_chaos, run_concurrent_retry_check
from .file_ipam import run_multiprocess_check


def run_acceptance(
    seeds: Optional[List[int]] = None,
    chaos_duration_s: float = 120.0,
    quick: bool = False,
) -> Dict[str, Any]:
    started = time.perf_counter()
    seeds = seeds or ([72424] if quick else [72424, 1, 20261209])
    if quick:
        chaos_duration_s = min(chaos_duration_s, 70.0)
        mp_processes = 4
        mp_per_process = 4
        benchmark_requests = 1000
        benchmark_workers = 1
        concurrent_keys = 8
        concurrent_threads = 4
    else:
        mp_processes = 8
        mp_per_process = 8
        benchmark_requests = 1000
        benchmark_workers = 1
        concurrent_keys = 24
        concurrent_threads = 8

    chaos_reports = [
        run_chaos(seed=seed, duration_s=chaos_duration_s) for seed in seeds
    ]
    concurrent = run_concurrent_retry_check(
        keys=concurrent_keys,
        threads_per_key=concurrent_threads,
    )
    multiprocess = run_multiprocess_check(
        processes=mp_processes,
        per_process=mp_per_process,
    )
    performance = run_p95_benchmark(
        requests=benchmark_requests,
        workers=benchmark_workers,
    )

    chaos_ok = all(report["ok"] for report in chaos_reports)
    overall = {
        "ok": chaos_ok
        and concurrent["ok"]
        and multiprocess["ok"]
        and performance["ok"],
        "elapsed_wall_s": round(time.perf_counter() - started, 3),
        "criteria": {
            "chaos_all_seeds": chaos_ok,
            "concurrent_retries": concurrent["ok"],
            "multiprocess_file_locks": multiprocess["ok"],
            "p95_overhead_within_20pct": performance["ok"],
        },
        "chaos": [
            {
                "seed": report["config"]["seed"],
                "ok": report["ok"],
                "violations": report["violations"],
                "criteria": report["criteria"],
                "utilization": report["utilization"],
                "recovery_times_s": report["recovery_times_s"],
                "metrics": report["metrics"],
                "delete_handler": report["delete_handler"],
                "memory": report["memory"],
            }
            for report in chaos_reports
        ],
        "concurrent_retries": concurrent,
        "multiprocess": multiprocess,
        "performance": performance,
    }
    return overall


def render_summary(report: Dict[str, Any]) -> str:
    lines = ["# IPAM 强一致与混沌验收", ""]
    lines.append("总体结果：%s（耗时 %.1fs）" % ("PASS" if report["ok"] else "FAIL", report["elapsed_wall_s"]))
    lines.append("")
    lines.append("## 混沌时间线")
    for chaos in report["chaos"]:
        util = chaos["utilization"]
        recovery = ", ".join("%.2fs" % item for item in chaos["recovery_times_s"]) or "n/a"
        lines.append(
            "- seed=%s ok=%s 冲突/泄漏违规=%d 最低利用率=%.2f%% 平均=%.2f%% 恢复收敛=%s"
            % (
                chaos["seed"],
                chaos["ok"],
                len(chaos["violations"]),
                util["min"] * 100.0,
                util["avg"] * 100.0,
                recovery,
            )
        )
        if chaos["violations"]:
            for violation in chaos["violations"][:10]:
                lines.append("  - violation: %s" % violation)
    concurrent = report["concurrent_retries"]
    lines.append("")
    lines.append(
        "## 并发重试：%s（%d 个任务 / %d 个业务键 / %d 个唯一分配集）"
        % (
            "PASS" if concurrent["ok"] else "FAIL",
            concurrent["tasks"],
            concurrent["keys"],
            concurrent["unique_allocation_sets"],
        )
    )
    multiprocess = report["multiprocess"]
    lines.append(
        "## 多进程文件锁：%s（%d 进程，%d 共享重试调用，%d/%d 分配集）"
        % (
            "PASS" if multiprocess["ok"] else "FAIL",
            multiprocess["processes"],
            multiprocess["shared_retry_calls"],
            multiprocess["actual_sets"],
            multiprocess["expected_sets"],
        )
    )
    performance = report["performance"]
    lines.append("")
    lines.append("## P95 性能")
    lines.append(
        "- 基线 P95=%.3f ms；故障/对账噪声 P95=%.3f ms；比值=%.2f（上限 %.2f）：%s"
        % (
            performance["baseline"]["p95_ms"],
            performance["fault_with_background_reconcile"]["p95_ms"],
            performance["p95_ratio"],
            performance["limit_ratio"],
            "PASS" if performance["ok"] else "FAIL",
        )
    )
    lines.append("")
    lines.append("详细 JSON 可用 `--json` 输出或写入 `--output` 文件。")
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Run IPAM chaos and performance acceptance")
    parser.add_argument("--seeds", default=None, help="comma-separated chaos seeds")
    parser.add_argument("--duration", type=float, default=120.0, help="virtual chaos duration seconds")
    parser.add_argument("--quick", action="store_true", help="smaller fast acceptance profile")
    parser.add_argument("--json", action="store_true", help="print full JSON report")
    parser.add_argument("--output", help="write full JSON report to this path")
    args = parser.parse_args(argv)

    seeds = (
        [int(item.strip()) for item in args.seeds.split(",") if item.strip()]
        if args.seeds
        else None
    )
    report = run_acceptance(seeds=seeds, chaos_duration_s=args.duration, quick=args.quick)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            json.dump(report, handle, ensure_ascii=False, indent=2, sort_keys=True)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(render_summary(report))
        if args.output:
            print("\n完整报告已写入：%s" % args.output)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

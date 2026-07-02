
import argparse
import asyncio
import csv
import imaplib
import time
from dataclasses import dataclass
from typing import Optional, List
from concurrent.futures import ThreadPoolExecutor
from collections import Counter


@dataclass
class Result:
    ts: float
    username: str
    ok: bool
    stage: str            # connect/login/select/noop/status/logout/done/other
    latency_ms: float     # セッション全体（hold含む）
    error: str = ""
    exc_type: str = ""
    noop_count: int = 0
    status_count: int = 0


def build_users(prefix: str, start: int, end: int, width: int) -> List[str]:
    return [f"{prefix}{n:0{width}d}" for n in range(start, end + 1)]


def _set_timeout(imap, timeout_sec: int):
    try:
        if hasattr(imap, "sock") and imap.sock:
            imap.sock.settimeout(timeout_sec)
    except Exception:
        pass


def _safe_shutdown(imap):
    try:
        if imap is None:
            return
        if hasattr(imap, "shutdown"):
            imap.shutdown()
        else:
            try:
                imap.logout()
            except Exception:
                pass
    except Exception:
        pass


def _sanitize_err(e: Exception, max_len: int = 240) -> str:
    s = str(e).replace("\r", " ").replace("\n", " ")
    return s[:max_len]


def imap_hold_session(
    host: str,
    port: int,
    username: str,
    password: str,
    timeout_sec: int,
    hold_sec: int,
    noop_interval: int,
    status_interval: int,
    status_items: str,
    select_inbox: bool,
) -> tuple[bool, str, str, str, int, int]:
    """
    PLAINTEXT IMAP:
      connect -> login -> (select optional) -> hold (noop/status) -> logout
    Returns:
      (ok, stage, error, exc_type, noop_count, status_count)
    """
    imap: Optional[imaplib.IMAP4] = None
    noop_count = 0
    status_count = 0

    try:
        # --- connect ---
        try:
            try:
                imap = imaplib.IMAP4(host, port, timeout=timeout_sec)
            except TypeError:
                imap = imaplib.IMAP4(host, port)
                _set_timeout(imap, timeout_sec)
        except Exception as e:
            return False, "connect", _sanitize_err(e), type(e).__name__, noop_count, status_count

        # --- login ---
        try:
            imap.login(username, password)
        except Exception as e:
            return False, "login", _sanitize_err(e), type(e).__name__, noop_count, status_count

        # --- select (optional) ---
        if select_inbox:
            try:
                st, _ = imap.select("INBOX", readonly=True)
                if st != "OK":
                    return False, "select", f"select status={st}", "IMAP_STATUS", noop_count, status_count
            except Exception as e:
                return False, "select", _sanitize_err(e), type(e).__name__, noop_count, status_count

        # --- hold loop ---
        if hold_sec > 0:
            end_at = time.time() + hold_sec
            now = time.time()
            next_noop = now + noop_interval if noop_interval > 0 else float("inf")
            next_status = now + status_interval if status_interval > 0 else float("inf")

            while True:
                now = time.time()
                if now >= end_at:
                    break

                next_event = min(next_noop, next_status, end_at)
                sleep_sec = max(0.0, next_event - now)
                if sleep_sec > 0:
                    time.sleep(sleep_sec)

                now = time.time()

                # NOOP
                if now >= next_noop and noop_interval > 0:
                    try:
                        st, _ = imap.noop()
                        if st != "OK":
                            return False, "noop", f"noop status={st}", "IMAP_STATUS", noop_count, status_count
                        noop_count += 1
                        next_noop = now + noop_interval
                    except Exception as e:
                        return False, "noop", _sanitize_err(e), type(e).__name__, noop_count, status_count

                # STATUS
                if now >= next_status and status_interval > 0:
                    try:
                        st, _ = imap.status("INBOX", status_items)
                        if st != "OK":
                            return False, "status", f"status status={st}", "IMAP_STATUS", noop_count, status_count
                        status_count += 1
                        next_status = now + status_interval
                    except Exception as e:
                        return False, "status", _sanitize_err(e), type(e).__name__, noop_count, status_count

        # --- logout ---
        try:
            imap.logout()
        except Exception as e:
            return False, "logout", _sanitize_err(e), type(e).__name__, noop_count, status_count

        return True, "done", "", "", noop_count, status_count

    except Exception as e:
        return False, "other", repr(e), type(e).__name__, noop_count, status_count
    finally:
        _safe_shutdown(imap)


def compute_ramp_delay(task_index: int, total_tasks: int, ramp_up_sec: int) -> float:
    if ramp_up_sec <= 0 or total_tasks <= 1:
        return 0.0
    return (task_index / (total_tasks - 1)) * ramp_up_sec


async def run_one(sem, executor, args, username: str, ramp_delay_sec: float) -> Result:
    if ramp_delay_sec > 0:
        await asyncio.sleep(ramp_delay_sec)

    async with sem:
        start = time.perf_counter()
        loop = asyncio.get_running_loop()
        ok, stage, err, exc_type, noop_count, status_count = await loop.run_in_executor(
            executor,
            imap_hold_session,
            args.host, args.port,
            username, args.password,
            args.timeout_sec,
            args.hold_sec,
            args.noop_interval,
            args.status_interval,
            args.status_items,
            args.select_inbox
        )
        latency_ms = (time.perf_counter() - start) * 1000.0
        return Result(
            ts=time.time(),
            username=username,
            ok=ok,
            stage=stage,
            latency_ms=latency_ms,
            error=err,
            exc_type=exc_type,
            noop_count=noop_count,
            status_count=status_count
        )


async def main_async(args):
    users = build_users(args.user_prefix, args.user_from, args.user_to, args.user_width)
    total = len(users)

    sem = asyncio.Semaphore(args.max_inflight)
    executor = ThreadPoolExecutor(max_workers=args.max_inflight)

    print(f"Server={args.host}:{args.port} (PLAINTEXT)")
    print(f"Users={total} ({users[0]} .. {users[-1]}) password=COMMON")
    print(f"MaxInflight={args.max_inflight} RampUpSec={args.ramp_up_sec} TimeoutSec={args.timeout_sec}")
    print(f"HoldSec={args.hold_sec} NoopInterval={args.noop_interval} StatusInterval={args.status_interval} StatusItems={args.status_items}")
    print(f"SelectINBOX={args.select_inbox}")
    print("Starting...")

    start_all = time.perf_counter()
    tasks = []
    for idx, u in enumerate(users):
        delay = compute_ramp_delay(idx, total, args.ramp_up_sec)
        tasks.append(asyncio.create_task(run_one(sem, executor, args, u, delay)))

    results: List[Result] = []
    ok_count = 0

    for i, coro in enumerate(asyncio.as_completed(tasks), start=1):
        r = await coro
        results.append(r)
        if r.ok:
            ok_count += 1

        if i % max(1, total // 20) == 0 or i == total:
            elapsed = time.perf_counter() - start_all
            print(f"Progress {i}/{total} OK={ok_count} Elapsed={elapsed:.1f}s")

    elapsed_all = time.perf_counter() - start_all

    # ---- 集計 ----
    lat = sorted([r.latency_ms for r in results])

    def pct(p: int) -> float:
        if not lat:
            return 0.0
        k = int((p / 100) * (len(lat) - 1))
        return lat[k]

    fail_by_stage = Counter()
    err_counter = Counter()
    exc_counter = Counter()

    for r in results:
        if not r.ok:
            fail_by_stage[r.stage] += 1
            exc_counter[r.exc_type or ""] += 1
            if r.error:
                key = r.error[:120]
                err_counter[key] += 1

    ok = ok_count
    ng = total - ok
    success_rate = ok / total if total else 0.0
    failure_rate = ng / total if total else 0.0

    print("\n=== Summary ===")
    print(f"Total={total} OK={ok} NG={ng} Time={elapsed_all:.1f}s")
    if lat:
        print(f"Latency(ms): p50={pct(50):.1f} p90={pct(90):.1f} p99={pct(99):.1f} max={lat[-1]:.1f}")
    print("Failures by stage:", dict(fail_by_stage))
    print("Top exception types:", exc_counter.most_common(5))
    print("Top errors:", err_counter.most_common(5))

    # ---- result.csv ----
    if args.output:
        with open(args.output, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["ts", "username", "ok", "stage", "exc_type", "latency_ms", "noop_count", "status_count", "error"])
            for r in results:
                w.writerow([
                    f"{r.ts:.3f}", r.username, int(r.ok), r.stage, r.exc_type,
                    f"{r.latency_ms:.3f}", r.noop_count, r.status_count, r.error
                ])
        print(f"Saved: {args.output}")

    # ---- summary.csv ----
    if args.summary_output:
        ts_start = min(r.ts for r in results) if results else time.time()
        ts_end = max(r.ts for r in results) if results else time.time()

        failures_stage_str = ";".join([f"{k}={v}" for k, v in sorted(fail_by_stage.items())])
        top_err_str = ";".join([f"{msg}={cnt}" for msg, cnt in err_counter.most_common(args.top_errors)])
        top_exc_str = ";".join([f"{msg}={cnt}" for msg, cnt in exc_counter.most_common(args.top_errors)])

        with open(args.summary_output, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow([
                "ts_start", "ts_end",
                "host", "port",
                "total", "ok", "ng",
                "success_rate", "failure_rate",
                "p50_ms", "p90_ms", "p99_ms", "max_ms",
                "failures_by_stage",
                "top_exception_types",
                "top_errors"
            ])
            w.writerow([
                f"{ts_start:.3f}", f"{ts_end:.3f}",
                args.host, args.port,
                total, ok, ng,
                f"{success_rate:.6f}", f"{failure_rate:.6f}",
                f"{pct(50):.3f}" if lat else "",
                f"{pct(90):.3f}" if lat else "",
                f"{pct(99):.3f}" if lat else "",
                f"{lat[-1]:.3f}" if lat else "",
                failures_stage_str,
                top_exc_str,
                top_err_str
            ])
        print(f"Saved: {args.summary_output}")

    executor.shutdown(wait=True)


def parse_args():
    ap = argparse.ArgumentParser(description="IMAP PLAINTEXT HOLD test (stage breakdown + summary CSV)")

    ap.add_argument("--host", default="192.168.1.108")
    ap.add_argument("--port", type=int, default=143)
    ap.add_argument("--password", default="pass")

    ap.add_argument("--user-prefix", default="user")
    ap.add_argument("--user-from", type=int, default=1)
    ap.add_argument("--user-to", type=int, default=999)
    ap.add_argument("--user-width", type=int, default=3)

    ap.add_argument("--max-inflight", type=int, default=999)
    ap.add_argument("--ramp-up-sec", type=int, default=0)
    ap.add_argument("--timeout-sec", type=int, default=20)

    ap.add_argument("--hold-sec", type=int, default=600)
    ap.add_argument("--noop-interval", type=int, default=30)
    ap.add_argument("--status-interval", type=int, default=60)
    ap.add_argument("--status-items", default="(MESSAGES UNSEEN)")
    ap.add_argument("--select-inbox", action="store_true")

    ap.add_argument("--output", default="result.csv")
    ap.add_argument("--summary-output", default="summary.csv")
    ap.add_argument("--top-errors", type=int, default=10)

    return ap.parse_args()


if __name__ == "__main__":
    args = parse_args()
    asyncio.run(main_async(args))

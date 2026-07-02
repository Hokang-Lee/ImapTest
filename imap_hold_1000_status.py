
import argparse
import asyncio
import csv
import imaplib
import ssl
import time
from dataclasses import dataclass
from typing import List, Tuple, Optional
from concurrent.futures import ThreadPoolExecutor


@dataclass
class Result:
    ts: float
    username: str
    ok: bool
    stage: str
    latency_ms: float
    error: str = ""


def load_users_csv(path: str) -> List[Tuple[str, str]]:
    users = []
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        for row in reader:
            if not row:
                continue
            if row[0].strip().startswith("#"):
                continue
            if len(row) < 2:
                raise ValueError(f"users.csv の行が不正です（username,password）: {row}")
            users.append((row[0].strip(), row[1].strip()))
    if not users:
        raise ValueError("users.csv にユーザがありません。")
    return users


def _set_timeout(imap, timeout_sec: int):
    try:
        if hasattr(imap, "sock") and imap.sock:
            imap.sock.settimeout(timeout_sec)
    except Exception:
        pass


def imap_hold_session(
    host: str,
    port: int,
    use_ssl: bool,
    use_starttls: bool,
    username: str,
    password: str,
    timeout_sec: int,
    hold_sec: int,
    noop_interval: int,
    status_interval: int,
    status_items: str,
    select_inbox: bool,
) -> Tuple[bool, str, str]:
    """
    1ユーザ(=1クライアント)のセッション維持シナリオ（ブロッキング）
      接続→ログイン→(SELECT INBOX optional)→(hold: NOOP + STATUS)→ログアウト
    """
    imap: Optional[imaplib.IMAP4] = None
    try:
        # connect
        if use_ssl:
            context = ssl.create_default_context()
            try:
                imap = imaplib.IMAP4_SSL(host, port, ssl_context=context, timeout=timeout_sec)
            except TypeError:
                imap = imaplib.IMAP4_SSL(host, port, ssl_context=context)
                _set_timeout(imap, timeout_sec)
        else:
            try:
                imap = imaplib.IMAP4(host, port, timeout=timeout_sec)
            except TypeError:
                imap = imaplib.IMAP4(host, port)
                _set_timeout(imap, timeout_sec)

            if use_starttls:
                imap.starttls(ssl_context=ssl.create_default_context())
                _set_timeout(imap, timeout_sec)

        # login
        imap.login(username, password)

        # select INBOX (READ-ONLY) - optional
        if select_inbox:
            status, _ = imap.select("INBOX", readonly=True)
            if status != "OK":
                return False, "select", f"select status={status}"

        # hold with mixed periodic commands
        if hold_sec > 0:
            end_at = time.time() + hold_sec

            # schedule next times
            now = time.time()
            next_noop = now + noop_interval if noop_interval > 0 else float("inf")
            next_status = now + status_interval if status_interval > 0 else float("inf")

            while True:
                now = time.time()
                if now >= end_at:
                    break

                # next event time
                next_event = min(next_noop, next_status, end_at)
                sleep_sec = max(0.0, next_event - now)
                if sleep_sec > 0:
                    time.sleep(sleep_sec)

                now = time.time()

                # NOOP
                if now >= next_noop and noop_interval > 0:
                    st, _ = imap.noop()
                    if st != "OK":
                        return False, "noop", f"noop status={st}"
                    next_noop = now + noop_interval

                # STATUS
                if now >= next_status and status_interval > 0:
                    # STATUS INBOX (MESSAGES UNSEEN) など
                    st, _ = imap.status("INBOX", status_items)
                    if st != "OK":
                        return False, "status", f"status status={st}"
                    next_status = now + status_interval

        # logout
        imap.logout()
        return True, "done", ""

    except imaplib.IMAP4.error as e:
        return False, "imap", str(e)
    except ssl.SSLError as e:
        return False, "ssl", str(e)
    except Exception as e:
        return False, "other", repr(e)
    finally:
        try:
            if imap is not None:
                imap.shutdown()
        except Exception:
            pass


def compute_ramp_delay(task_index: int, total_tasks: int, ramp_up_sec: int) -> float:
    if ramp_up_sec <= 0 or total_tasks <= 1:
        return 0.0
    return (task_index / (total_tasks - 1)) * ramp_up_sec


async def run_one(
    sem: asyncio.Semaphore,
    executor: ThreadPoolExecutor,
    args,
    username: str,
    password: str,
    ramp_delay_sec: float,
) -> Result:
    if ramp_delay_sec > 0:
        await asyncio.sleep(ramp_delay_sec)

    async with sem:
        start = time.perf_counter()
        loop = asyncio.get_running_loop()
        ok, stage, err = await loop.run_in_executor(
            executor,
            imap_hold_session,
            args.host, args.port, args.ssl, args.starttls,
            username, password,
            args.timeout_sec,
            args.hold_sec,
            args.noop_interval,
            args.status_interval,
            args.status_items,
            args.select_inbox,
        )
        latency_ms = (time.perf_counter() - start) * 1000.0
        return Result(ts=time.time(), username=username, ok=ok, stage=stage, latency_ms=latency_ms, error=err)


async def main_async(args):
    users = load_users_csv(args.users)
    total_tasks = len(users)  # 1000ユーザ×1クライアント

    sem = asyncio.Semaphore(args.max_inflight)

    # 重要：ブロッキングIMAPのため、同時接続数に合わせてスレッド数を確保
    # ただし1000スレッドは重いので、マシンが苦しい場合は max-inflight を下げる/分散を推奨
    executor = ThreadPoolExecutor(max_workers=args.max_inflight)

    print(f"Host={args.host} Port={args.port} SSL={args.ssl} STARTTLS={args.starttls}")
    print(f"Users={len(users)} TotalTasks={total_tasks}")
    print(f"MaxInflight={args.max_inflight} RampUpSec={args.ramp_up_sec} TimeoutSec={args.timeout_sec}")
    print(f"HoldSec={args.hold_sec} NoopInterval={args.noop_interval} StatusInterval={args.status_interval} StatusItems={args.status_items}")
    print(f"SelectINBOX={args.select_inbox}")
    print("Starting...")

    start_all = time.perf_counter()

    tasks = []
    for idx, (u, p) in enumerate(users):
        delay = compute_ramp_delay(idx, total_tasks, args.ramp_up_sec)
        tasks.append(asyncio.create_task(run_one(sem, executor, args, u, p, delay)))

    results: List[Result] = []
    ok_count = 0

    for i, coro in enumerate(asyncio.as_completed(tasks), start=1):
        r = await coro
        results.append(r)
        if r.ok:
            ok_count += 1

        if i % max(1, total_tasks // 20) == 0 or i == total_tasks:
            elapsed = time.perf_counter() - start_all
            print(f"Progress {i}/{total_tasks} OK={ok_count} Elapsed={elapsed:.1f}s")

    elapsed_all = time.perf_counter() - start_all

    # summary
    latencies = [r.latency_ms for r in results]
    lat_sorted = sorted(latencies)

    def pct(p: int) -> float:
        if not lat_sorted:
            return 0.0
        k = int((p / 100.0) * (len(lat_sorted) - 1))
        return lat_sorted[k]

    fail_by_stage = {}
    for r in results:
        if not r.ok:
            fail_by_stage[r.stage] = fail_by_stage.get(r.stage, 0) + 1

    print("\n=== Summary ===")
    print(f"Total={total_tasks} OK={ok_count} NG={total_tasks - ok_count} Time={elapsed_all:.1f}s")
    if lat_sorted:
        print(f"Latency(ms): p50={pct(50):.1f} p90={pct(90):.1f} p99={pct(99):.1f} max={lat_sorted[-1]:.1f}")
    if fail_by_stage:
        print("Failures by stage:", fail_by_stage)

    if args.output:
        with open(args.output, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["ts", "username", "ok", "stage", "latency_ms", "error"])
            for r in results:
                w.writerow([r.ts, r.username, int(r.ok), r.stage, f"{r.latency_ms:.3f}", r.error])
        print(f"Saved: {args.output}")

    executor.shutdown(wait=True)


def parse_args():
    ap = argparse.ArgumentParser(description="IMAP 1000-users concurrent HOLD test (NOOP + STATUS mixed)")
    ap.add_argument("--host", required=True)
    ap.add_argument("--port", type=int, default=993)
    ap.add_argument("--ssl", action="store_true", help="IMAP over SSL (typically 993)")
    ap.add_argument("--starttls", action="store_true", help="Use STARTTLS (typically 143). Ignored if --ssl is set.")
    ap.add_argument("--users", required=True, help="CSV file: username,password per line (1000 lines expected)")
    ap.add_argument("--max-inflight", type=int, default=1000, help="Max concurrent connections")
    ap.add_argument("--ramp-up-sec", type=int, default=0, help="Spread start over N seconds (0 = burst)")
    ap.add_argument("--timeout-sec", type=int, default=20)

    ap.add_argument("--hold-sec", type=int, default=600, help="Keep connection open for N seconds")
    ap.add_argument("--noop-interval", type=int, default=30, help="Send NOOP every N seconds while holding (<=0 disables)")
    ap.add_argument("--status-interval", type=int, default=60, help="Send STATUS every N seconds while holding (<=0 disables)")
    ap.add_argument("--status-items", default="(MESSAGES UNSEEN)", help='STATUS items, e.g. "(MESSAGES UNSEEN)"')

    ap.add_argument("--select-inbox", action="store_true", help="SELECT INBOX (READ-ONLY) after login")
    ap.add_argument("--output", default="result.csv")
    return ap.parse_args()


if __name__ == "__main__":
    args = parse_args()
    asyncio.run(main_async(args))

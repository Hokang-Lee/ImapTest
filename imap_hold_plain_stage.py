import argparse
import asyncio
import csv
import imaplib
import signal
import time
import threading
from dataclasses import dataclass
from typing import Optional, List
from concurrent.futures import ThreadPoolExecutor
from collections import Counter

# グローバル停止フラグ（Ctrl+C / SIGTERM や、全体終了時の強制ログアウトで使用）
STOP_EVENT = threading.Event()

@dataclass
class Result:
    ts: float
    username: str
    ok: bool
    stage: str  # connect/login/select/noop/status/logout/done/skipped/other
    latency_ms: float  # セッション全体（hold含む。ただしランプアップ遅延は含めない）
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
    """可能な限りソケットを閉じる。logout できなくても close/shutdown で切断する。"""
    try:
        if imap is None:
            return
        # imaplib.IMAP4 には shutdown() が存在しない環境もあるので分岐
        if hasattr(imap, "shutdown"):
            try:
                imap.shutdown()
                return
            except Exception:
                pass
        try:
            imap.logout()
        except Exception:
            pass
        # 最後の手段：ソケットを直接 close
        try:
            if hasattr(imap, "sock") and imap.sock:
                try:
                    imap.sock.close()
                except Exception:
                    pass
        except Exception:
            pass
    except Exception:
        pass


def _sanitize_err(e: Exception, max_len: int = 240) -> str:
    s = str(e).replace("", " ").replace("", " ")
    return s[:max_len]


def _sleep_with_stop(total_sec: float, granularity: float = 0.5):
    """STOP_EVENT を見ながらスリープ（停止要求への反応性を上げる）。"""
    if total_sec <= 0:
        return
    end = time.time() + total_sec
    while True:
        if STOP_EVENT.is_set():
            return
        now = time.time()
        if now >= end:
            return
        time.sleep(min(granularity, end - now))


async def _async_sleep_with_stop(total_sec: float, granularity: float = 0.5):
    """async 版 STOP_EVENT 監視スリープ（ランプアップ遅延で使用）。"""
    if total_sec <= 0:
        return
    end = time.time() + total_sec
    while True:
        if STOP_EVENT.is_set():
            return
        now = time.time()
        if now >= end:
            return
        await asyncio.sleep(min(granularity, end - now))


async def _acquire_sem_with_stop(sem: asyncio.Semaphore, end_at_abs: Optional[float]) -> bool:
    """停止要求 or 終了時刻到来で待ちをやめるための Semaphore acquire。"""
    while True:
        if STOP_EVENT.is_set():
            return False
        if end_at_abs is not None and time.time() >= end_at_abs:
            return False
        try:
            await asyncio.wait_for(sem.acquire(), timeout=0.5)
            return True
        except asyncio.TimeoutError:
            continue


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
    end_at_abs: Optional[float] = None,  # 絶対時刻での終了（全セッション同時ログアウト）
) -> tuple[bool, str, str, str, int, int]:
    """
    PLAINTEXT IMAP:
    connect -> login -> (select optional) -> hold(noop/status) -> logout

    ★仕様（強制ログアウト）
    - end_at_abs が指定されている場合、hold_sec ではなく「全体の終了時刻(end_at_abs)」で切る。
    - テスト終了時刻到来 / STOP_EVENT set の場合、可能な限り logout し、それでも無理なら close で切断する。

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

        # ここで停止要求が来ていたら即切断へ
        if STOP_EVENT.is_set() or (end_at_abs is not None and time.time() >= end_at_abs):
            try:
                imap.logout()
            except Exception:
                pass
            return False, "logout", "stopped_before_login", "STOPPED", noop_count, status_count

        # --- login ---
        try:
            imap.login(username, password)
        except Exception as e:
            return False, "login", _sanitize_err(e), type(e).__name__, noop_count, status_count

        # login 後も停止要求をチェック
        if STOP_EVENT.is_set() or (end_at_abs is not None and time.time() >= end_at_abs):
            try:
                imap.logout()
            except Exception:
                pass
            return False, "logout", "stopped_after_login", "STOPPED", noop_count, status_count

        # --- select (optional) ---
        if select_inbox:
            try:
                st, _ = imap.select("INBOX", readonly=True)
                if st != "OK":
                    return False, "select", f"select status={st}", "IMAP_STATUS", noop_count, status_count
            except Exception as e:
                return False, "select", _sanitize_err(e), type(e).__name__, noop_count, status_count

        # --- hold loop ---
        # end_at を決定（global: end_at_abs、per-session: now + hold_sec）
        if end_at_abs is not None:
            end_at = end_at_abs
        else:
            end_at = time.time() + max(0, hold_sec)

        # end_at がすでに過去なら、即 logout
        if end_at > time.time() and hold_sec != 0:
            now = time.time()
            next_noop = now + noop_interval if noop_interval > 0 else float("inf")
            next_status = now + status_interval if status_interval > 0 else float("inf")

            while True:
                if STOP_EVENT.is_set():
                    break
                now = time.time()
                if now >= end_at:
                    break

                next_event = min(next_noop, next_status, end_at)
                sleep_sec = max(0.0, next_event - now)
                if sleep_sec > 0:
                    _sleep_with_stop(sleep_sec)

                if STOP_EVENT.is_set():
                    break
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


async def run_one(sem, executor, args, username: str, ramp_delay_sec: float, end_at_abs: Optional[float]) -> Result:
    # テスト終了時刻を過ぎていたら、このユーザーは開始しない（新規ログインを防ぐ）
    if end_at_abs is not None and time.time() >= end_at_abs:
        return Result(ts=time.time(), username=username, ok=False, stage="skipped", latency_ms=0.0,
                      error="global_end_reached_before_start", exc_type="SKIPPED")

    # ランプアップ遅延（ここは latency に含めない）
    if ramp_delay_sec > 0:
        # 終了時刻までに収まらない遅延は、終了時刻で打ち切る
        if end_at_abs is not None:
            remaining = max(0.0, end_at_abs - time.time())
            await _async_sleep_with_stop(min(ramp_delay_sec, remaining))
        else:
            await _async_sleep_with_stop(ramp_delay_sec)

    # 遅延中/直後に終了時刻到来 or 停止要求なら開始しない
    if STOP_EVENT.is_set() or (end_at_abs is not None and time.time() >= end_at_abs):
        return Result(ts=time.time(), username=username, ok=False, stage="skipped", latency_ms=0.0,
                      error="stopped_before_session", exc_type="STOPPED")

    acquired = await _acquire_sem_with_stop(sem, end_at_abs)
    if not acquired:
        return Result(ts=time.time(), username=username, ok=False, stage="skipped", latency_ms=0.0,
                      error="stopped_while_waiting_semaphore", exc_type="STOPPED")

    try:
        start = time.perf_counter()
        loop = asyncio.get_running_loop()
        ok, stage, err, exc_type, noop_count, status_count = await loop.run_in_executor(
            executor,
            imap_hold_session,
            args.host,
            args.port,
            username,
            args.password,
            args.timeout_sec,
            args.hold_sec,
            args.noop_interval,
            args.status_interval,
            args.status_items,
            args.select_inbox,
            end_at_abs,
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
            status_count=status_count,
        )
    finally:
        sem.release()


async def main_async(args):
    users = build_users(args.user_prefix, args.user_from, args.user_to, args.user_width)
    total = len(users)

    # 全体の開始・終了時刻（hold_mode=global の場合に使用）
    ts_start = time.time()
    ts_end_abs = ts_start + max(0, args.ramp_up_sec) + max(0, args.hold_sec)

    sem = asyncio.Semaphore(args.max_inflight)
    executor = ThreadPoolExecutor(max_workers=args.max_inflight)

    print(f"Server={args.host}:{args.port} (PLAINTEXT)")
    print(f"Users={total} ({users[0]} .. {users[-1]}) password=COMMON")
    print(f"MaxInflight={args.max_inflight} RampUpSec={args.ramp_up_sec} TimeoutSec={args.timeout_sec}")
    print(f"HoldSec={args.hold_sec} NoopInterval={args.noop_interval} StatusInterval={args.status_interval} StatusItems={args.status_items}")
    print(f"SelectINBOX={args.select_inbox}")
    print(f"HoldMode={args.hold_mode} (global_end={time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(ts_end_abs))})")
    print("Starting...")

    async def end_timer():
        # global モード時のみ、終了時刻で STOP_EVENT を必ず立てる（強制ログアウトトリガ）
        if args.hold_mode != "global":
            return
        while True:
            if STOP_EVENT.is_set():
                return
            now = time.time()
            if now >= ts_end_abs:
                STOP_EVENT.set()
                return
            await asyncio.sleep(min(0.5, ts_end_abs - now))

    timer_task = asyncio.create_task(end_timer())

    start_all = time.perf_counter()
    tasks = []
    for idx, u in enumerate(users):
        delay = compute_ramp_delay(idx, total, args.ramp_up_sec)
        end_abs = ts_end_abs if args.hold_mode == "global" else None
        tasks.append(asyncio.create_task(run_one(sem, executor, args, u, delay, end_abs)))

    results: List[Result] = []
    ok_count = 0

    try:
        for i, t in enumerate(asyncio.as_completed(tasks), start=1):
            try:
                r = await t
            except asyncio.CancelledError:
                # 強制終了時のキャンセルは NG として数える
                r = Result(ts=time.time(), username="", ok=False, stage="skipped", latency_ms=0.0,
                           error="task_cancelled", exc_type="CANCELLED")
            results.append(r)
            if r.ok:
                ok_count += 1

            if i % max(1, total // 20) == 0 or i == total:
                elapsed = time.perf_counter() - start_all
                print(f"Progress {i}/{total} OK={ok_count} Elapsed={elapsed:.1f}s")

            # global 終了時刻を過ぎたら、未完了タスクは cancel して新規ログインを止める
            if args.hold_mode == "global" and time.time() >= ts_end_abs:
                STOP_EVENT.set()
                for task in tasks:
                    if not task.done():
                        task.cancel()

    except (asyncio.CancelledError, KeyboardInterrupt):
        # 途中終了でも全セッションを切る（できる範囲で）
        STOP_EVENT.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        raise
    finally:
        # 終了時に STOP_EVENT を立てて、hold中のセッションも速やかに logout へ向かうようにする。
        STOP_EVENT.set()
        timer_task.cancel()
        try:
            await timer_task
        except Exception:
            pass

        elapsed_all = time.perf_counter() - start_all

        # ---- 集計 ----
        lat = sorted([r.latency_ms for r in results if r.latency_ms is not None])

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
                    err_counter[r.error[:120]] += 1

        ok = ok_count
        ng = total - ok
        success_rate = ok / total if total else 0.0
        failure_rate = ng / total if total else 0.0

        print("=== Summary ===")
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
            ts_start_r = min((r.ts for r in results), default=time.time())
            ts_end_r = max((r.ts for r in results), default=time.time())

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
                    "top_errors",
                ])
                w.writerow([
                    f"{ts_start_r:.3f}", f"{ts_end_r:.3f}",
                    args.host, args.port,
                    total, ok, ng,
                    f"{success_rate:.6f}", f"{failure_rate:.6f}",
                    f"{pct(50):.3f}" if lat else "",
                    f"{pct(90):.3f}" if lat else "",
                    f"{pct(99):.3f}" if lat else "",
                    f"{lat[-1]:.3f}" if lat else "",
                    failures_stage_str,
                    top_exc_str,
                    top_err_str,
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

    # hold の終わらせ方
    ap.add_argument(
        "--hold-mode",
        choices=["global", "per-session"],
        default="global",
        help="global: テスト全体の終了時刻で全セッションを一斉にログアウト / per-session: 各セッション開始からhold-sec経過でログアウト",
    )
    return ap.parse_args()


def _install_signal_handlers():
    def _handler(signum, frame):
        STOP_EVENT.set()

    try:
        signal.signal(signal.SIGINT, _handler)
        signal.signal(signal.SIGTERM, _handler)
    except Exception:
        pass


if __name__ == "__main__":
    _install_signal_handlers()
    args = parse_args()
    try:
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        STOP_EVENT.set()
        print("Interrupted. STOP_EVENT set. (best-effort logout/close)")

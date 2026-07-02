import argparse
import asyncio
import csv
import imaplib
import signal
import socket
import time
import threading
from dataclasses import dataclass
from typing import Optional, List
from concurrent.futures import ThreadPoolExecutor
from collections import Counter

# グローバル停止フラグ（Ctrl+C / SIGTERM / global 終了で使用）
STOP_EVENT = threading.Event()

# IMAP コマンドのタイムアウト（秒）
LOGOUT_TIMEOUT_SEC = 3
CLOSE_TIMEOUT_SEC = 3


@dataclass
class Result:
    ts: float
    username: str
    ok: bool
    stage: str  # connect/login/select/noop/status/close/logout/done/skipped/other
    latency_ms: float  # セッション全体（hold含む。ただしランプアップ遅延は含めない）
    error: str = ""
    exc_type: str = ""
    noop_count: int = 0
    status_count: int = 0


def build_users(prefix: str, start: int, end: int, width: int) -> List[str]:
    return [f"{prefix}{n:0{width}d}" for n in range(start, end + 1)]


def _set_timeout(imap, timeout_sec: float):
    """IMAP の下位ソケットに timeout を設定（可能な範囲で）。"""
    try:
        if hasattr(imap, "sock") and imap.sock:
            imap.sock.settimeout(timeout_sec)
    except Exception:
        pass


def _sanitize_err(e: Exception, max_len: int = 240) -> str:
    s = str(e).replace("\r", " ").replace("\n", " ")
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


def _imap_command_with_timeout(imap, command: str, timeout_sec: float) -> tuple[bool, str]:
    """IMAP コマンド（close/logout）を timeout 付きで実行。

    - 終了系コマンドは IMAP CLOSE / LOGOUT を使用。
    - 指定時間内に応答が返らない場合のみ、TCP ソケット close で強制切断する。

    Returns:
        (ok, err_msg)
    """
    if imap is None:
        return True, ""

    old_to = None
    try:
        if hasattr(imap, "sock") and imap.sock:
            try:
                old_to = imap.sock.gettimeout()
            except Exception:
                old_to = None
            try:
                imap.sock.settimeout(timeout_sec)
            except Exception:
                pass

        if command == "close":
            imap.close()  # IMAP CLOSE
        elif command == "logout":
            imap.logout()  # IMAP LOGOUT
        else:
            raise ValueError(f"unknown command: {command}")

        return True, ""

    except (socket.timeout, TimeoutError) as e:
        # 応答が返らない: TCP close（IMAP CLOSE ではなくソケット強制切断）
        try:
            if hasattr(imap, "sock") and imap.sock:
                imap.sock.close()
        except Exception:
            pass
        return False, f"{command}_timeout({timeout_sec}s): {e}"

    except Exception as e:
        return False, f"{command}_error: {e}"

    finally:
        try:
            if old_to is not None and hasattr(imap, "sock") and imap.sock:
                imap.sock.settimeout(old_to)
        except Exception:
            pass


def _close_with_timeout(imap) -> tuple[bool, str]:
    return _imap_command_with_timeout(imap, "close", CLOSE_TIMEOUT_SEC)


def _logout_with_timeout(imap) -> tuple[bool, str]:
    return _imap_command_with_timeout(imap, "logout", LOGOUT_TIMEOUT_SEC)


def _safe_shutdown(imap, selected: bool):
    """終了処理（best-effort）。"""
    if imap is None:
        return
    try:
        if selected:
            _close_with_timeout(imap)
    except Exception:
        pass
    try:
        _logout_with_timeout(imap)
    except Exception:
        pass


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
    end_at_abs: Optional[float] = None,
) -> tuple[bool, str, str, str, int, int]:
    """IMAP PLAINTEXT HOLD

    connect -> login -> select INBOX (default) -> hold -> CLOSE -> LOGOUT

    ※ユーザ個別終了: login 成功時刻 + hold_sec（global 終了があれば早い方）
    """

    imap: Optional[imaplib.IMAP4] = None
    selected = False
    noop_count = 0
    status_count = 0

    try:
        # connect
        try:
            try:
                imap = imaplib.IMAP4(host, port, timeout=timeout_sec)
            except TypeError:
                imap = imaplib.IMAP4(host, port)
            _set_timeout(imap, timeout_sec)
        except Exception as e:
            return False, "connect", _sanitize_err(e), type(e).__name__, noop_count, status_count

        # login
        try:
            imap.login(username, password)
            login_ts = time.time()
        except Exception as e:
            return False, "login", _sanitize_err(e), type(e).__name__, noop_count, status_count

        # select (default ON)
        if select_inbox:
            try:
                st, _ = imap.select("INBOX", readonly=True)
                if st != "OK":
                    return False, "select", f"select status={st}", "IMAP_STATUS", noop_count, status_count
                selected = True
            except Exception as e:
                return False, "select", _sanitize_err(e), type(e).__name__, noop_count, status_count

        # hold end time: login+hold and global end
        per_user_end = login_ts + max(0, hold_sec)
        end_at = min(per_user_end, end_at_abs) if end_at_abs is not None else per_user_end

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

                if now >= next_noop and noop_interval > 0:
                    try:
                        st, _ = imap.noop()
                        if st != "OK":
                            return False, "noop", f"noop status={st}", "IMAP_STATUS", noop_count, status_count
                        noop_count += 1
                        next_noop = now + noop_interval
                    except Exception as e:
                        return False, "noop", _sanitize_err(e), type(e).__name__, noop_count, status_count

                if now >= next_status and status_interval > 0:
                    try:
                        st, _ = imap.status("INBOX", status_items)
                        if st != "OK":
                            return False, "status", f"status status={st}", "IMAP_STATUS", noop_count, status_count
                        status_count += 1
                        next_status = now + status_interval
                    except Exception as e:
                        return False, "status", _sanitize_err(e), type(e).__name__, noop_count, status_count

        # CLOSE
        if selected:
            ok_c, err_c = _close_with_timeout(imap)
            if not ok_c:
                _logout_with_timeout(imap)
                return False, "close", _sanitize_err(Exception(err_c)), "CLOSE_TIMEOUT", noop_count, status_count

        # LOGOUT
        ok_l, err_l = _logout_with_timeout(imap)
        if not ok_l:
            return False, "logout", _sanitize_err(Exception(err_l)), "LOGOUT_TIMEOUT", noop_count, status_count

        return True, "done", "", "", noop_count, status_count

    except Exception as e:
        return False, "other", repr(e), type(e).__name__, noop_count, status_count

    finally:
        _safe_shutdown(imap, selected)


def compute_ramp_delay(task_index: int, total_tasks: int, ramp_up_sec: int) -> float:
    if ramp_up_sec <= 0 or total_tasks <= 1:
        return 0.0
    return (task_index / (total_tasks - 1)) * ramp_up_sec


async def run_one(sem, executor, args, username: str, ramp_delay_sec: float, end_at_abs: Optional[float]) -> Result:
    # ramp
    if ramp_delay_sec > 0:
        await _async_sleep_with_stop(ramp_delay_sec)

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
        return Result(ts=time.time(), username=username, ok=ok, stage=stage, latency_ms=latency_ms,
                      error=err, exc_type=exc_type, noop_count=noop_count, status_count=status_count)
    finally:
        sem.release()


async def main_async(args):
    users = build_users(args.user_prefix, args.user_from, args.user_to, args.user_width)
    total = len(users)

    ts_start = time.time()
    ts_end_abs = ts_start + max(0, args.ramp_up_sec) + max(0, args.hold_sec)

    sem = asyncio.Semaphore(args.max_inflight)
    executor = ThreadPoolExecutor(max_workers=args.max_inflight)

    print(f"Server={args.host}:{args.port} (PLAINTEXT)")
    print(f"Users={total} ({users[0]} .. {users[-1]}) password=COMMON")
    print(f"SelectINBOX={args.select_inbox} (default=ON)")
    print(f"CloseTimeoutSec={CLOSE_TIMEOUT_SEC} LogoutTimeoutSec={LOGOUT_TIMEOUT_SEC}")

    # ---- ここが修正点 (B): end_timer 内で CancelledError を握り潰す ----
    async def end_timer():
        try:
            if args.hold_mode != "global":
                return
            while not STOP_EVENT.is_set():
                if time.time() >= ts_end_abs:
                    STOP_EVENT.set()
                    return
                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            # 想定通りのキャンセル（正常終了）
            return

    timer_task = asyncio.create_task(end_timer())

    tasks = []
    for idx, u in enumerate(users):
        delay = compute_ramp_delay(idx, total, args.ramp_up_sec)
        end_abs = ts_end_abs if args.hold_mode == "global" else None
        tasks.append(asyncio.create_task(run_one(sem, executor, args, u, delay, end_abs)))

    results: List[Result] = []
    ok_count = 0

    try:
        for t in asyncio.as_completed(tasks):
            r = await t
            results.append(r)
            if r.ok:
                ok_count += 1

    finally:
        STOP_EVENT.set()
        timer_task.cancel()

        # ---- ここが修正点 (A): await timer_task の CancelledError を握り潰す ----
        try:
            await timer_task
        except asyncio.CancelledError:
            pass

        fail_by_stage = Counter()
        for r in results:
            if not r.ok:
                fail_by_stage[r.stage] += 1

        print("\n=== Summary ===")
        print(f"Total={total} OK={ok_count} NG={total-ok_count}")
        print("Failures by stage:", dict(fail_by_stage))

        if args.output:
            with open(args.output, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(["ts", "username", "ok", "stage", "exc_type", "latency_ms", "noop_count", "status_count", "error"])
                for r in results:
                    w.writerow([f"{r.ts:.3f}", r.username, int(r.ok), r.stage, r.exc_type,
                                f"{r.latency_ms:.3f}", r.noop_count, r.status_count, r.error])

        executor.shutdown(wait=True)


def parse_args():
    ap = argparse.ArgumentParser(description="IMAP CLOSE forced by default (fixed CancelledError)")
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

    # デフォルトで select を有効化（CLOSE を送るため）
    ap.add_argument("--select-inbox", dest="select_inbox", action="store_true", default=True,
                    help="INBOX を選択して CLOSE を送る（デフォルト: 有効）")
    ap.add_argument("--no-select-inbox", dest="select_inbox", action="store_false",
                    help="INBOX を選択しない（CLOSE を送らない）")

    ap.add_argument("--output", default="result.csv")
    ap.add_argument("--hold-mode", choices=["global", "per-session"], default="global")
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
    asyncio.run(main_async(args))

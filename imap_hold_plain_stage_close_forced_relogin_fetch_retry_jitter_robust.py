
import argparse
import asyncio
import csv
import imaplib
import signal
import socket
import time
import threading
import random
from dataclasses import dataclass
from typing import Optional, List
from concurrent.futures import ThreadPoolExecutor
from collections import Counter

# Ctrl+C / SIGTERM / global 終了で停止させる
STOP_EVENT = threading.Event()

# IMAP コマンドのタイムアウト（秒）
LOGOUT_TIMEOUT_SEC = 3
CLOSE_TIMEOUT_SEC = 3


@dataclass
class Result:
    ts: float
    username: str
    ok: bool
    stage: str  # connect/login/select/noop/status/fetch/close/logout/relogin_*/done/skipped/other
    latency_ms: float
    error: str = ""
    exc_type: str = ""
    noop_count: int = 0
    status_count: int = 0
    fetch_count: int = 0
    fetch_msg_count: int = 0


def build_users(prefix: str, start: int, end: int, width: int) -> List[str]:
    return [f"{prefix}{n:0{width}d}" for n in range(start, end + 1)]


def _set_timeout(imap, timeout_sec: float):
    try:
        if hasattr(imap, "sock") and imap.sock:
            imap.sock.settimeout(timeout_sec)
    except Exception:
        pass


def _sanitize_err(e: Exception, max_len: int = 240) -> str:
    s = str(e).replace("\r", " ").replace("\n", " ")
    return s[:max_len]


def _sleep_with_stop(total_sec: float, granularity: float = 0.5):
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


def _imap_command_with_timeout(imap, command: str, timeout_sec: float) -> tuple[bool, str]:
    """close/logout をソケットタイムアウト付きで実行。指定秒数で返らない場合のみ TCP close。"""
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
            imap.close()
        elif command == "logout":
            imap.logout()
        else:
            raise ValueError(f"unknown command: {command}")

        return True, ""

    except (socket.timeout, TimeoutError) as e:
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
    """終了処理（best-effort）。例外は握り潰す。"""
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


# ----- CONNECT (retry + backoff + jitter) -----

def _connect_with_retry(host: str, port: int, timeout_sec: int, retries: int, backoff_ms: int):
    """IMAP4 connect with retry (exponential backoff + jitter ±20%)."""
    last_exc = None
    for attempt in range(retries + 1):
        try:
            try:
                imap = imaplib.IMAP4(host, port, timeout=timeout_sec)
            except TypeError:
                imap = imaplib.IMAP4(host, port)
            _set_timeout(imap, timeout_sec)
            return imap
        except Exception as e:
            last_exc = e
            if attempt >= retries:
                break
            base_delay = backoff_ms * (2 ** attempt) / 1000.0
            jitter = base_delay * (random.uniform(-0.2, 0.2))
            delay = max(0.05, base_delay + jitter)
            _sleep_with_stop(delay)
    raise last_exc


# ----- FETCH helpers -----

def _uid_search(imap, criteria: str) -> list[str]:
    """UID SEARCH with criteria (e.g., UNSEEN, ALL, SMALLER 1048576)."""
    try:
        st, data = imap.uid('SEARCH', None, criteria)
        if st != 'OK' or not data:
            return []
        ids = data[0].decode(errors='ignore').strip().split()
        return [i for i in ids if i]
    except Exception:
        return []


def _uid_fetch(imap, uids: list[str], items: str, chunk: int = 50) -> tuple[int, int]:
    """Fetch items for list of UIDs in chunks. Returns (fetch_calls, messages_fetched)."""
    if not uids:
        return 0, 0
    calls = 0
    msgs = 0
    for i in range(0, len(uids), chunk):
        subset = ','.join(uids[i:i+chunk])
        st, data = imap.uid('FETCH', subset, items)
        calls += 1
        if st == 'OK' and data:
            msgs += sum(1 for part in data if isinstance(part, tuple))
    return calls, msgs


def _one_login_close_logout(
    host: str,
    port: int,
    username: str,
    password: str,
    timeout_sec: int,
    select_inbox: bool,
    fetch_mode: str,
    fetch_criteria: str,
    fetch_items: str,
    fetch_max: int,
    fetch_use_uid: bool,
    args_connect_retry: int,
    args_connect_backoff_ms: int,
) -> tuple[bool, str, str, str, int, int]:
    """1回のログイン→(select)→(FETCH once)→CLOSE→LOGOUT。holdはしない。"""
    imap: Optional[imaplib.IMAP4] = None
    selected = False
    f_calls = 0
    f_msgs = 0
    try:
        try:
            imap = _connect_with_retry(host, port, timeout_sec, args_connect_retry, args_connect_backoff_ms)
        except Exception as e:
            return False, "relogin_connect", _sanitize_err(e), type(e).__name__, f_calls, f_msgs

        try:
            imap.login(username, password)
        except Exception as e:
            return False, "relogin_login", _sanitize_err(e), type(e).__name__, f_calls, f_msgs

        if select_inbox:
            try:
                st, _ = imap.select("INBOX", readonly=True)
                if st != "OK":
                    return False, "relogin_select", f"select status={st}", "IMAP_STATUS", f_calls, f_msgs
                selected = True
            except Exception as e:
                return False, "relogin_select", _sanitize_err(e), type(e).__name__, f_calls, f_msgs

        # FETCH once if enabled
        if fetch_mode in ("once", "interval") and select_inbox and fetch_use_uid:
            try:
                uids = _uid_search(imap, fetch_criteria)
                if uids:
                    uids = uids[-fetch_max:] if fetch_max > 0 else uids
                    c, m = _uid_fetch(imap, uids, fetch_items)
                    f_calls += c
                    f_msgs += m
            except Exception:
                pass

        if selected:
            ok_c, err_c = _close_with_timeout(imap)
            if not ok_c:
                _logout_with_timeout(imap)
                return False, "relogin_close", _sanitize_err(Exception(err_c)), "CLOSE_TIMEOUT", f_calls, f_msgs

        ok_l, err_l = _logout_with_timeout(imap)
        if not ok_l:
            return False, "relogin_logout", _sanitize_err(Exception(err_l)), "LOGOUT_TIMEOUT", f_calls, f_msgs

        return True, "relogin_done", "", "", f_calls, f_msgs

    finally:
        _safe_shutdown(imap, selected)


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
    relogin_close: bool,
    fetch_mode: str,
    fetch_criteria: str,
    fetch_items: str,
    fetch_max: int,
    fetch_use_uid: bool,
    fetch_interval: int,
    args_connect_retry: int,
    args_connect_backoff_ms: int,
    args_relogin_jitter_ms: int,
    end_at_abs: Optional[float] = None,
) -> tuple[bool, str, str, str, int, int, int, int]:
    """1ユーザ分のセッション。

    1) connect -> login -> (select) -> hold(noop/status[/fetch])
    2) CLOSE -> LOGOUT
    3) (relogin_close=True) もう一度 connect -> login -> (select) -> [fetch once] -> CLOSE -> LOGOUT
    """

    imap: Optional[imaplib.IMAP4] = None
    selected = False
    noop_count = 0
    status_count = 0
    fetch_calls = 0
    fetch_msgs = 0

    try:
        # connect
        try:
            imap = _connect_with_retry(host, port, timeout_sec, args_connect_retry, args_connect_backoff_ms)
        except Exception as e:
            return False, "connect", _sanitize_err(e), type(e).__name__, noop_count, status_count, fetch_calls, fetch_msgs

        # login
        try:
            imap.login(username, password)
            login_ts = time.time()
        except Exception as e:
            return False, "login", _sanitize_err(e), type(e).__name__, noop_count, status_count, fetch_calls, fetch_msgs

        # select
        if select_inbox:
            try:
                st, _ = imap.select("INBOX", readonly=True)
                if st != "OK":
                    return False, "select", f"select status={st}", "IMAP_STATUS", noop_count, status_count, fetch_calls, fetch_msgs
                selected = True
                # FETCH once after select
                if fetch_mode in ('once','interval') and fetch_use_uid:
                    try:
                        _uids = _uid_search(imap, fetch_criteria)
                        if _uids:
                            _uids = _uids[-fetch_max:] if fetch_max > 0 else _uids
                            c, m = _uid_fetch(imap, _uids, fetch_items)
                            fetch_calls += c
                            fetch_msgs += m
                    except Exception:
                        pass
            except Exception as e:
                return False, "select", _sanitize_err(e), type(e).__name__, noop_count, status_count, fetch_calls, fetch_msgs

        # end time
        per_user_end = login_ts + max(0, hold_sec)
        end_at = min(per_user_end, end_at_abs) if end_at_abs is not None else per_user_end

        # hold loop
        if end_at > time.time() and hold_sec != 0:
            now = time.time()
            next_noop = now + noop_interval if noop_interval > 0 else float("inf")
            next_status = now + status_interval if status_interval > 0 else float("inf")
            next_fetch = now + fetch_interval if (fetch_mode == 'interval' and fetch_interval > 0) else float('inf')

            while True:
                if STOP_EVENT.is_set():
                    break
                now = time.time()
                if now >= end_at:
                    break

                next_event = min(next_noop, next_status, next_fetch, end_at)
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
                            return False, "noop", f"noop status={st}", "IMAP_STATUS", noop_count, status_count, fetch_calls, fetch_msgs
                        noop_count += 1
                        next_noop = now + noop_interval
                    except Exception as e:
                        return False, "noop", _sanitize_err(e), type(e).__name__, noop_count, status_count, fetch_calls, fetch_msgs

                # STATUS
                if now >= next_status and status_interval > 0:
                    try:
                        st, _ = imap.status("INBOX", status_items)
                        if st != "OK":
                            return False, "status", f"status status={st}", "IMAP_STATUS", noop_count, status_count, fetch_calls, fetch_msgs
                        status_count += 1
                        next_status = now + status_interval
                    except Exception as e:
                        return False, "status", _sanitize_err(e), type(e).__name__, noop_count, status_count, fetch_calls, fetch_msgs

                # FETCH
                if now >= next_fetch and fetch_mode == 'interval' and fetch_use_uid and fetch_interval > 0:
                    try:
                        uids = _uid_search(imap, fetch_criteria)
                        if uids:
                            uids = uids[-fetch_max:] if fetch_max > 0 else uids
                            c, m = _uid_fetch(imap, uids, fetch_items)
                            fetch_calls += c
                            fetch_msgs += m
                    except Exception:
                        pass
                    next_fetch = now + fetch_interval

        # CLOSE
        if selected:
            ok_c, err_c = _close_with_timeout(imap)
            if not ok_c:
                _logout_with_timeout(imap)
                return False, "close", _sanitize_err(Exception(err_c)), "CLOSE_TIMEOUT", noop_count, status_count, fetch_calls, fetch_msgs

        # LOGOUT
        ok_l, err_l = _logout_with_timeout(imap)
        if not ok_l:
            return False, "logout", _sanitize_err(Exception(err_l)), "LOGOUT_TIMEOUT", noop_count, status_count, fetch_calls, fetch_msgs

        # relogin
        imap = None
        if relogin_close and (not STOP_EVENT.is_set()):
            # jitter before relogin (spread reopen bursts)
            if args_relogin_jitter_ms and args_relogin_jitter_ms > 0:
                _sleep_with_stop(max(0.0, (args_relogin_jitter_ms/1000.0) * random.uniform(0.5, 1.5)))
            ok2, stage2, err2, exc2, c2, m2 = _one_login_close_logout(
                host, port, username, password, timeout_sec, select_inbox,
                fetch_mode, fetch_criteria, fetch_items, fetch_max, fetch_use_uid,
                args_connect_retry, args_connect_backoff_ms
            )
            fetch_calls += c2
            fetch_msgs += m2
            if not ok2:
                return False, stage2, err2, exc2, noop_count, status_count, fetch_calls, fetch_msgs

        return True, "done", "", "", noop_count, status_count, fetch_calls, fetch_msgs

    except Exception as e:
        return False, "other", repr(e), type(e).__name__, noop_count, status_count, fetch_calls, fetch_msgs

    finally:
        _safe_shutdown(imap, selected)


async def _async_sleep_with_stop(total_sec: float, granularity: float = 0.5):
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


async def run_one(sem, executor, args, username: str, ramp_delay_sec: float, end_at_abs: Optional[float]) -> Result:
    # [] サフィックスを除いた実際のIMAPログイン名
    imap_username = username[:username.rfind("[")] if "[" in username else username

    if ramp_delay_sec > 0:
        await _async_sleep_with_stop(ramp_delay_sec)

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
        try:
            ok, stage, err, exc_type, noop_count, status_count, fetch_calls, fetch_msgs = await loop.run_in_executor(
                executor,
                imap_hold_session,
                args.host, args.port, imap_username, args.password,
                args.timeout_sec, args.hold_sec,
                args.noop_interval, args.status_interval, args.status_items,
                args.select_inbox, args.relogin_close,
                args.fetch_mode, args.fetch_criteria, args.fetch_items, args.fetch_max, args.fetch_use_uid, args.fetch_interval,
                args.connect_retry, args.connect_retry_backoff_ms, args.relogin_jitter_ms,
                end_at_abs,
            )
        except Exception as e:
            latency_ms = (time.perf_counter() - start) * 1000.0
            return Result(ts=time.time(), username=username, ok=False, stage="other", latency_ms=latency_ms,
                          error=_sanitize_err(e), exc_type=type(e).__name__, noop_count=0, status_count=0,
                          fetch_count=0, fetch_msg_count=0)

        latency_ms = (time.perf_counter() - start) * 1000.0
        return Result(
            ts=time.time(), username=username, ok=ok, stage=stage, latency_ms=latency_ms,
            error=err, exc_type=exc_type, noop_count=noop_count, status_count=status_count,
            fetch_count=fetch_calls, fetch_msg_count=fetch_msgs,
        )
    finally:
        sem.release()


async def main_async(args):
    base_users = build_users(args.user_prefix, args.user_from, args.user_to, args.user_width)
    spu = max(1, args.sessions_per_user)

    # 1ユーザあたり spu 個のセッションを生成（username に [セッション番号] を付与）
    if spu == 1:
        users = base_users
    else:
        users = [f"{u}[{s+1}]" for u in base_users for s in range(spu)]

    # IMAP ログイン時のユーザ名は [] を除いた元のユーザ名を使う（run_one 内で処理）
    total = len(users)

    ts_start = time.time()
    ts_end_abs = ts_start + max(0, args.ramp_up_sec) + max(0, args.hold_sec)

    sem = asyncio.Semaphore(args.max_inflight)
    executor = ThreadPoolExecutor(max_workers=args.max_inflight)

    print(f"Server={args.host}:{args.port} (PLAINTEXT)")
    print(f"Users={len(base_users)} ({base_users[0]} .. {base_users[-1]}) password=COMMON")
    print(f"SessionsPerUser={spu} TotalSessions={total}")
    print(f"MaxInflight={args.max_inflight} RampUpSec={args.ramp_up_sec} TimeoutSec={args.timeout_sec}")
    print(f"HoldSec={args.hold_sec} NoopInterval={args.noop_interval} StatusInterval={args.status_interval} StatusItems={args.status_items}")
    print(f"SelectINBOX={args.select_inbox} (default=ON) ReloginClose={args.relogin_close} (default=ON)")
    print(f"FetchMode={args.fetch_mode} Criteria={args.fetch_criteria} Items={args.fetch_items} Max={args.fetch_max} Interval={args.fetch_interval}s UseUID={args.fetch_use_uid}")
    print(f"CloseTimeoutSec={CLOSE_TIMEOUT_SEC} LogoutTimeoutSec={LOGOUT_TIMEOUT_SEC}")
    print(f"HoldMode={args.hold_mode} (global_end={time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(ts_end_abs))})")
    print(f"ConnectRetry={args.connect_retry} Backoff={args.connect_retry_backoff_ms}ms ReloginJitter={args.relogin_jitter_ms}ms")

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
            return

    timer_task = asyncio.create_task(end_timer())

    tasks = []
    start_all = time.perf_counter()

    for idx, u in enumerate(users):
        delay = compute_ramp_delay(idx, total, args.ramp_up_sec)
        end_abs = ts_end_abs if args.hold_mode == "global" else None
        tasks.append(asyncio.create_task(run_one(sem, executor, args, u, delay, end_abs)))

    results: List[Optional[Result]] = []
    ok_count = 0

    try:
        for i, t in enumerate(asyncio.as_completed(tasks), start=1):
            try:
                r = await t
            except asyncio.CancelledError:
                r = Result(ts=time.time(), username="", ok=False, stage="skipped", latency_ms=0.0,
                           error="task_cancelled", exc_type="CANCELLED")
            except Exception as e:
                r = Result(ts=time.time(), username="", ok=False, stage="other", latency_ms=0.0,
                           error=_sanitize_err(e), exc_type=type(e).__name__)

            # guard None (shouldn't happen, but robust)
            if r is None:
                r = Result(ts=time.time(), username="", ok=False, stage="other", latency_ms=0.0,
                           error="task_returned_none", exc_type="NONE")

            results.append(r)
            if r.ok:
                ok_count += 1

            if i % max(1, total // 20) == 0 or i == total:
                elapsed = time.perf_counter() - start_all
                print(f"Progress {i}/{total} OK={ok_count} Elapsed={elapsed:.1f}s")

            if args.hold_mode == "global" and time.time() >= ts_end_abs:
                STOP_EVENT.set()
                for task in tasks:
                    if not task.done():
                        task.cancel()

    finally:
        STOP_EVENT.set()
        timer_task.cancel()
        try:
            await timer_task
        except asyncio.CancelledError:
            pass

        elapsed_all = time.perf_counter() - start_all

        # ---- 集計 ----
        lat = sorted([r.latency_ms for r in results if r and r.latency_ms is not None])

        def pct(p: int) -> float:
            if not lat:
                return 0.0
            k = int((p / 100) * (len(lat) - 1))
            return lat[k]

        fail_by_stage = Counter()
        err_counter = Counter()
        exc_counter = Counter()

        total_fetch_calls = 0
        total_fetch_msgs = 0

        for r in results:
            if not r:
                continue
            if not r.ok:
                fail_by_stage[r.stage] += 1
                exc_counter[r.exc_type or ""] += 1
                if r.error:
                    err_counter[r.error[:120]] += 1
            total_fetch_calls += r.fetch_count
            total_fetch_msgs += r.fetch_msg_count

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
        print(f"Fetch: calls={total_fetch_calls} messages={total_fetch_msgs}")

        if args.output:
            with open(args.output, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(["ts", "username", "ok", "stage", "exc_type", "latency_ms", "noop_count", "status_count", "fetch_count", "fetch_msg_count", "error"])
                for r in results:
                    if not r:
                        continue
                    w.writerow([
                        f"{r.ts:.3f}", r.username, int(r.ok), r.stage, r.exc_type,
                        f"{r.latency_ms:.3f}", r.noop_count, r.status_count, r.fetch_count, r.fetch_msg_count, r.error
                    ])
            print(f"Saved: {args.output}")

        if args.summary_output:
            failures_stage_str = ";".join([f"{k}={v}" for k, v in sorted(fail_by_stage.items())])
            top_err_str = ";".join([f"{msg}={cnt}" for msg, cnt in err_counter.most_common(args.top_errors)])
            top_exc_str = ";".join([f"{msg}={cnt}" for msg, cnt in exc_counter.most_common(args.top_errors)])

            with open(args.summary_output, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow([
                    "ts_start", "ts_end", "host", "port",
                    "total", "ok", "ng", "success_rate", "failure_rate",
                    "p50_ms", "p90_ms", "p99_ms", "max_ms",
                    "failures_by_stage", "top_exception_types", "top_errors",
                    "fetch_calls", "fetch_messages",
                ])
                w.writerow([
                    f"{ts_start:.3f}", f"{time.time():.3f}", args.host, args.port,
                    total, ok, ng, f"{success_rate:.6f}", f"{failure_rate:.6f}",
                    f"{pct(50):.3f}" if lat else "",
                    f"{pct(90):.3f}" if lat else "",
                    f"{pct(99):.3f}" if lat else "",
                    f"{lat[-1]:.3f}" if lat else "",
                    failures_stage_str, top_exc_str, top_err_str,
                    total_fetch_calls, total_fetch_msgs,
                ])
            print(f"Saved: {args.summary_output}")

        executor.shutdown(wait=True)


def compute_ramp_delay(task_index: int, total_tasks: int, ramp_up_sec: int) -> float:
    if ramp_up_sec <= 0 or total_tasks <= 1:
        return 0.0
    return (task_index / (total_tasks - 1)) * ramp_up_sec


def parse_args():
    ap = argparse.ArgumentParser(description="IMAP PLAINTEXT HOLD: CLOSE+LOGOUT + relogin + FETCH + connect-retry + jitter (robust)")
    ap.add_argument("--host", default="192.168.1.108")
    ap.add_argument("--port", type=int, default=143)
    ap.add_argument("--password", default="pass")
    ap.add_argument("--user-prefix", default="user")
    ap.add_argument("--user-from", type=int, default=1)
    ap.add_argument("--user-to", type=int, default=999)
    ap.add_argument("--user-width", type=int, default=3)
    ap.add_argument("--max-inflight", type=int, default=200)
    ap.add_argument("--ramp-up-sec", type=int, default=0)
    ap.add_argument("--timeout-sec", type=int, default=20)
    ap.add_argument("--hold-sec", type=int, default=600)
    ap.add_argument("--noop-interval", type=int, default=30)
    ap.add_argument("--status-interval", type=int, default=60)
    ap.add_argument("--status-items", default="(MESSAGES UNSEEN)")

    # INBOX 選択（CLOSEのために既定ON）
    ap.add_argument("--select-inbox", dest="select_inbox", action="store_true", default=True)
    ap.add_argument("--no-select-inbox", dest="select_inbox", action="store_false")

    # 再ログインして close/logout（既定ON）
    ap.add_argument("--relogin-close", dest="relogin_close", action="store_true", default=True)
    ap.add_argument("--no-relogin-close", dest="relogin_close", action="store_false")

    # FETCH オプション
    ap.add_argument('--fetch-mode', choices=['none','once','interval'], default='none')
    ap.add_argument('--fetch-criteria', default='UNSEEN')
    ap.add_argument('--fetch-items', default='(FLAGS UID RFC822.SIZE)')
    ap.add_argument('--fetch-max', type=int, default=10)
    ap.add_argument('--fetch-use-uid', action='store_true', default=True)
    ap.add_argument('--no-fetch-use-uid', dest='fetch_use_uid', action='store_false')
    ap.add_argument('--fetch-interval', type=int, default=120)

    # 接続リトライ & リログインジッタ
    ap.add_argument('--connect-retry', type=int, default=3)
    ap.add_argument('--connect-retry-backoff-ms', type=int, default=200)
    ap.add_argument('--relogin-jitter-ms', type=int, default=300)

    ap.add_argument("--hold-mode", choices=["global", "per-session"], default="global")

    ap.add_argument("--output", default="result.csv")
    ap.add_argument("--summary-output", default="summary.csv")
    ap.add_argument("--top-errors", type=int, default=10)
    ap.add_argument("--sessions-per-user", type=int, default=1,
                    help="1ユーザあたりの同時セッション数（Outlook相当は2〜3、デフォルト: 1）")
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
    def compute_ramp_delay(task_index: int, total_tasks: int, ramp_up_sec: int) -> float:
        if ramp_up_sec <= 0 or total_tasks <= 1:
            return 0.0
        return (task_index / (total_tasks - 1)) * ramp_up_sec

    _install_signal_handlers()
    args = parse_args()
    asyncio.run(main_async(args))

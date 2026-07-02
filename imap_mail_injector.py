#!/usr/bin/env python3
"""
imap_mail_injector.py  —  新着メールシミュレーター（Outlook高負荷再現用）

概要:
  user001〜user999 からランダムに宛先を選び、10秒ごとに1通SMTPで送信する。
  imap_hold_...robust.py と同時実行することで、Outlook相当の新着FETCH負荷を再現する。

使用例:
  # 基本（デフォルト設定）
  python imap_mail_injector.py

  # SMTPサーバ・間隔を明示指定
  python imap_mail_injector.py --host 192.168.1.108 --port 25 --interval 10

  # 送信数を制限して終了
  python imap_mail_injector.py --count 100

  # ドライラン（実際には送信しない）
  python imap_mail_injector.py --dry-run

同時実行例（PowerShell 2ウィンドウ）:
  # ウィンドウ1: IMAP負荷テスト
  python imap_hold_...robust.py --host 192.168.1.108 --port 143 `
      --max-inflight 100 --ramp-up-sec 120 --hold-sec 300 --hold-mode per-session `
      --noop-interval 30 --status-interval 90 --relogin-jitter-ms 2000 `
      --fetch-mode interval --fetch-interval 60 `
      --fetch-items "(BODY[] FLAGS UID RFC822.SIZE)" --fetch-max 10

  # ウィンドウ2: 新着メール注入
  python imap_mail_injector.py
"""

import smtplib
import argparse
import random
import time
import sys
import signal
from datetime import datetime
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

# ─── デフォルト設定 ────────────────────────────────────────────────
DEFAULT_HOST        = "192.168.1.108"
DEFAULT_PORT        = 25
DEFAULT_FROM        = "administrator@testhvb.jp"
DEFAULT_USER_PREFIX = "user"
DEFAULT_USER_START  = 1
DEFAULT_USER_END    = 999
DEFAULT_DOMAIN      = "testhvb.jp"
DEFAULT_INTERVAL    = 10      # 秒（999ユーザ全体で10秒に1通）
DEFAULT_TIMEOUT     = 10      # SMTP接続タイムアウト（秒）
DEFAULT_COUNT       = 0       # 0=無制限


# ─── ユーティリティ ────────────────────────────────────────────────
def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def make_address(prefix, n, domain):
    return f"{prefix}{n:03d}@{domain}"


def make_message(from_addr, to_addr, seq):
    """テストメール本文を生成する"""
    msg = MIMEMultipart()
    msg["From"]    = from_addr
    msg["To"]      = to_addr
    msg["Subject"] = f"[LoadTest] テストメール #{seq:06d}"

    body = (
        f"これは IMAP 負荷テスト用のテストメールです。\n"
        f"\n"
        f"送信番号 : {seq:06d}\n"
        f"送信時刻 : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
        f"宛先     : {to_addr}\n"
        f"送信元   : {from_addr}\n"
        f"\n"
        f"このメールは自動送信されています。返信不要です。\n"
        f"\n"
        f"{'=' * 40}\n"
        f"E-Post IMAP負荷テストツール\n"
    )
    msg.attach(MIMEText(body, "plain", "utf-8"))
    return msg


# ─── SMTP送信（1通）──────────────────────────────────────────────
def send_one(host, port, from_addr, to_addr, msg, timeout, dry_run):
    if dry_run:
        log(f"  [DRY-RUN] {from_addr} → {to_addr}")
        return True

    try:
        with smtplib.SMTP(host, port, timeout=timeout) as smtp:
            smtp.sendmail(from_addr, [to_addr], msg.as_string())
        return True
    except Exception as e:
        log(f"  ERROR → {to_addr}: {e}")
        return False


# ─── メイン送信ループ ──────────────────────────────────────────────
def run(args):
    log("=== IMAP新着メールシミュレーター 開始 ===")
    log(f"SMTPサーバ : {args.host}:{args.port}")
    log(f"送信元     : {args.from_addr}")
    log(f"宛先範囲   : {make_address(args.user_prefix, args.user_start, args.domain)}"
        f" 〜 {make_address(args.user_prefix, args.user_end, args.domain)}")
    log(f"送信間隔   : {args.interval} 秒")
    log(f"送信上限   : {'無制限' if args.count == 0 else args.count}")
    if args.dry_run:
        log("モード     : DRY-RUN（実際には送信しません）")
    log("")

    users    = list(range(args.user_start, args.user_end + 1))
    seq      = 0
    ok       = 0
    errors   = 0
    stopping = False

    def on_signal(signum, frame):
        nonlocal stopping
        stopping = True
        log("\n割り込み受信 — 次の送信後に終了します...")

    signal.signal(signal.SIGINT,  on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    while not stopping:
        if args.count > 0 and seq >= args.count:
            log(f"指定送信数（{args.count}通）に達したため終了")
            break

        seq += 1
        n         = random.choice(users)
        to_addr   = make_address(args.user_prefix, n, args.domain)
        msg       = make_message(args.from_addr, to_addr, seq)

        result = send_one(args.host, args.port, args.from_addr,
                          to_addr, msg, args.timeout, args.dry_run)
        if result:
            ok += 1
            log(f"  送信 #{seq:06d} → {to_addr}  (累計 OK={ok} NG={errors})")
        else:
            errors += 1

        # 次の送信まで待機（シグナル受信時は即終了）
        if not stopping:
            time.sleep(args.interval)

    log("")
    log(f"=== 終了: 送信={seq} OK={ok} NG={errors} ===")


# ─── エントリポイント ──────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(
        description="新着メールシミュレーター（Outlook高負荷再現用）"
    )
    parser.add_argument("--host",        default=DEFAULT_HOST,
                        help=f"SMTPサーバIPアドレス（デフォルト: {DEFAULT_HOST}）")
    parser.add_argument("--port",        type=int, default=DEFAULT_PORT,
                        help=f"SMTPポート番号（デフォルト: {DEFAULT_PORT}）")
    parser.add_argument("--from-addr",   default=DEFAULT_FROM,
                        help=f"送信元アドレス（デフォルト: {DEFAULT_FROM}）")
    parser.add_argument("--domain",      default=DEFAULT_DOMAIN,
                        help=f"宛先ドメイン（デフォルト: {DEFAULT_DOMAIN}）")
    parser.add_argument("--user-prefix", default=DEFAULT_USER_PREFIX)
    parser.add_argument("--user-start",  type=int, default=DEFAULT_USER_START)
    parser.add_argument("--user-end",    type=int, default=DEFAULT_USER_END)
    parser.add_argument("--interval",    type=float, default=DEFAULT_INTERVAL,
                        help=f"送信間隔（秒、デフォルト: {DEFAULT_INTERVAL}）")
    parser.add_argument("--timeout",     type=int, default=DEFAULT_TIMEOUT,
                        help=f"SMTP接続タイムアウト（秒、デフォルト: {DEFAULT_TIMEOUT}）")
    parser.add_argument("--count",       type=int, default=DEFAULT_COUNT,
                        help="送信上限数（0=無制限、デフォルト: 0）")
    parser.add_argument("--dry-run",     action="store_true",
                        help="実際には送信せずログのみ出力")

    args = parser.parse_args()
    run(args)


if __name__ == "__main__":
    main()

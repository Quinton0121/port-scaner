#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
LAN Port & Service Scanner - 區域網路連接埠與服務掃描工具
支援 macOS 高效非同步掃描、自動網段偵測、服務識別與彩色報表輸出
"""

import argparse
import asyncio
import json
import os
import sys
import time
from typing import Dict, List

from core.engine import discover_alive_hosts, scan_single_host
from core.network import detect_local_subnet, get_local_ip, parse_targets
from core.service import COMMON_PORTS, parse_port_range


# ANSI 顏色代碼定義
class Colors:
    HEADER = "\033[95m"
    BLUE = "\033[94m"
    CYAN = "\033[96m"
    GREEN = "\033[92m"
    YELLOW = "\033[93m"
    RED = "\033[91m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    RESET = "\033[0m"


def print_banner(use_color: bool = True):
    """印出工具橫幅資訊"""
    c_cyan = Colors.CYAN if use_color else ""
    c_bold = Colors.BOLD if use_color else ""
    c_reset = Colors.RESET if use_color else ""
    c_dim = Colors.DIM if use_color else ""

    banner = f"""{c_cyan}{c_bold}
 ╔══════════════════════════════════════════════════════════════╗
 ║         LAN Port & Service Scanner (區域網路服務掃描器)        ║
 ║         基於 asyncio 高效非同步探測 • 支援服務與 Banner 識別    ║
 ╚══════════════════════════════════════════════════════════════╝{c_reset}
{c_dim}* 專為 macOS 環境調優，無需 root/sudo 權限即可快速發現局域網設備與服務{c_reset}
"""
    print(banner)


def render_progress_bar(completed: int, total: int, prefix: str = "", length: int = 30) -> str:
    """產生文字型進度條"""
    if total == 0:
        return ""
    percent = (completed / total) * 100
    filled = int(length * completed // total)
    bar = "█" * filled + "░" * (length - filled)
    return f"\r{prefix} |{bar}| {completed}/{total} ({percent:.1f}%)"


async def main_async(args: argparse.Namespace):
    use_color = not args.no_color
    c_green = Colors.GREEN if use_color else ""
    c_yellow = Colors.YELLOW if use_color else ""
    c_cyan = Colors.CYAN if use_color else ""
    c_bold = Colors.BOLD if use_color else ""
    c_dim = Colors.DIM if use_color else ""
    c_reset = Colors.RESET if use_color else ""

    print_banner(use_color)

    # 1. 判斷並解析掃描目標
    target_arg = args.target
    if not target_arg:
        local_ip = get_local_ip()
        detected_subnet = detect_local_subnet()
        print(f"[*] 本機區網 IP: {c_bold}{local_ip}{c_reset}")
        print(f"[*] 自動偵測目標網段: {c_bold}{c_cyan}{detected_subnet}{c_reset}")
        target_arg = detected_subnet
    else:
        print(f"[*] 指定掃描目標: {c_bold}{c_cyan}{target_arg}{c_reset}")

    candidate_hosts = parse_targets(target_arg)
    if not candidate_hosts:
        print(f"{Colors.RED if use_color else ''}[!] 錯誤：無法解析有效的主機 IP 目標。{c_reset}")
        sys.exit(1)

    # 2. 解析待掃描連接埠
    ports_to_scan = parse_port_range(args.ports)
    print(f"[*] 目標主機數量: {len(candidate_hosts)} 個 IP")
    print(f"[*] 掃描連接埠數: {len(ports_to_scan)} 個 (範圍: {args.ports})")
    print(f"[*] 併發連線上限: {args.concurrency} | 連線逾時: {args.timeout}s")
    print("-" * 64)

    start_time = time.time()

    # 3. 主機存活探測階段
    alive_hosts: List[str] = []
    if len(candidate_hosts) == 1 or args.skip_discovery:
        # 單一主機或使用者指定跳過探索時，直接視為待掃描對象
        alive_hosts = candidate_hosts
        if args.skip_discovery:
            print(f"[*] 已啟用跳過探索模式，將直接對所有 {len(candidate_hosts)} 個 IP 進行掃描。")
    else:
        print(f"{c_yellow}[+] 階段 1/2: 正在快速探索在線存活主機...{c_reset}")

        def discovery_progress(done: int, total: int):
            sys.stdout.write(render_progress_bar(done, total, prefix="主機探索進度"))
            sys.stdout.flush()

        alive_hosts = await discover_alive_hosts(
            candidate_hosts,
            concurrency=args.concurrency,
            timeout=min(args.timeout, 0.8),
            progress_callback=discovery_progress
        )
        sys.stdout.write("\n")
        print(f"[✓] 探索完成！共發現 {c_green}{c_bold}{len(alive_hosts)}{c_reset} 台在線主機。\n")

    if not alive_hosts:
        print(f"{c_yellow}[!] 該網段中未探測到任何回應的存活主機。{c_reset}")
        return

    # 4. 針對存活主機進行詳細 Port 掃描與服務辨識
    print(f"{c_yellow}[+] 階段 2/2: 正在針對在線主機進行 Port 掃描與服務識別...{c_reset}")
    scan_results = []
    total_services_found = 0

    for idx, host_ip in enumerate(alive_hosts, 1):
        def host_progress(done: int, total: int):
            prefix = f"掃描中 ({idx}/{len(alive_hosts)}) {host_ip}"
            sys.stdout.write(render_progress_bar(done, total, prefix=prefix))
            sys.stdout.flush()

        result = await scan_single_host(
            host_ip,
            ports=ports_to_scan,
            concurrency=args.concurrency,
            timeout=args.timeout,
            grab_banners=not args.no_banner,
            progress_callback=host_progress
        )
        sys.stdout.write("\r" + " " * 75 + "\r")  # 清除進度條
        scan_results.append(result)

        # 輸出單台主機的即時掃描成果
        open_count = result["open_ports_count"]
        total_services_found += open_count
        host_label = f" ({result['hostname']})" if result["hostname"] else ""
        
        if open_count > 0:
            print(f"{c_green}[●] 主機: {c_bold}{host_ip}{c_reset}{c_dim}{host_label}{c_reset} - 開放 {open_count} 個連接埠:")
            for svc in result["services"]:
                port_str = f"{svc['port']}/tcp".ljust(10)
                service_str = svc["service"].ljust(15)
                details = []
                if svc.get("banner"):
                    details.append(svc["banner"])
                if svc.get("extra"):
                    details.append(svc["extra"])
                detail_str = f" [{ ' | '.join(details) }]" if details else ""
                print(f"    └── {c_cyan}{port_str}{c_reset} {service_str}{c_dim}{detail_str}{c_reset}")
        else:
            print(f"{c_dim}[○] 主機: {host_ip}{host_label} - 未發現開放的常用連接埠{c_reset}")

    elapsed = time.time() - start_time
    print("-" * 64)
    print(f"{c_bold}【掃描摘要】{c_reset}")
    print(f"• 耗費時間: {elapsed:.2f} 秒")
    print(f"• 掃描網段主機數: {len(candidate_hosts)} 台")
    print(f"• 存活設備數: {len(alive_hosts)} 台")
    print(f"• 開放服務總數: {c_green}{c_bold}{total_services_found}{c_reset} 個")

    # 5. 匯出結果 (可選)
    if args.output:
        try:
            output_data = {
                "scan_time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "elapsed_seconds": round(elapsed, 2),
                "target": target_arg,
                "hosts_scanned": len(candidate_hosts),
                "alive_hosts_count": len(alive_hosts),
                "total_open_ports": total_services_found,
                "results": scan_results
            }
            with open(args.output, "w", encoding="utf-8") as f:
                json.dump(output_data, f, ensure_ascii=False, indent=2)
            print(f"[✓] 掃描報告已成功儲存至: {c_bold}{args.output}{c_reset}")
        except Exception as e:
            print(f"{Colors.RED if use_color else ''}[!] 匯出檔案失敗: {e}{c_reset}")


def main():
    parser = argparse.ArgumentParser(
        description="區域網路連接埠與服務掃描工具 (LAN Port & Service Scanner for macOS)"
    )
    parser.add_argument(
        "-t", "--target",
        type=str,
        default=None,
        help="掃描目標：支援單一 IP (192.168.1.1)、CIDR (192.168.1.0/24)、範圍 (192.168.1.1-50)。若留空則自動偵測本機所在區網網段。"
    )
    parser.add_argument(
        "-p", "--ports",
        type=str,
        default="top",
        help="連接埠範圍：'top' (預設常見熱門服務埠)、範圍如 '1-1024'、或自訂列表如 '80,443,22,3306'。"
    )
    parser.add_argument(
        "-c", "--concurrency",
        type=int,
        default=200,
        help="非同步併發連線上限 (預設: 200)"
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=0.8,
        help="TCP 連線逾時秒數 (預設: 0.8s)"
    )
    parser.add_argument(
        "--skip-discovery",
        action="store_true",
        help="跳過第一階段的主機探活，直接強制掃描所有指定 IP 的連接埠。"
    )
    parser.add_argument(
        "--no-banner",
        action="store_true",
        help="不進行服務 Banner 與網頁標題詳細探測 (可略微提升速度)。"
    )
    parser.add_argument(
        "-o", "--output",
        type=str,
        default=None,
        help="指定將掃描結果匯出為 JSON 格式報告的檔案路徑 (例如: result.json)。"
    )
    parser.add_argument(
        "--no-color",
        action="store_true",
        help="停用終端機 ANSI 彩色顯示。"
    )

    args = parser.parse_args()

    # 執行非同步事件迴圈
    try:
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        print("\n[!] 使用者中斷掃描。")
        sys.exit(0)


if __name__ == "__main__":
    main()

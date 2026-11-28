# -*- coding: utf-8 -*-
"""
網路工具模組：負責本機網路介面偵測、IP 取得與網段推導
"""

import socket
import ipaddress
import subprocess
import re
from typing import List, Optional, Tuple


def get_local_ip() -> Optional[str]:
    """
    獲取本機在區域網路中的主要 IP 位址。
    透過嘗試建立 UDP socket 連線（不實際傳輸封包）來偵測預設路徑所使用的網卡 IP。
    """
    try:
        # 使用 UDP socket 連線到公網 DNS（不會真正發送數據）以獲得當前路由使用的本機 IP
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            local_ip = s.getsockname()[0]
            return local_ip
    except Exception:
        # 若無外部網路連線，退回嘗試解析 hostname
        try:
            hostname = socket.gethostname()
            return socket.gethostbyname(hostname)
        except Exception:
            return "127.0.0.1"


def get_macos_interface_netmask(target_ip: str) -> Optional[str]:
    """
    在 macOS 系統上，使用 ifconfig 指令查詢與指定 IP 匹配的子網路遮罩 (Netmask)。
    """
    try:
        # 執行 macOS 內建的 ifconfig
        output = subprocess.check_output(["ifconfig"], text=True)
        current_interface = None
        
        # 逐行解析 ifconfig 輸出
        for line in output.splitlines():
            # 偵測網卡名稱開頭，例如 en0: flags=...
            if re.match(r"^[a-zA-Z0-9]+:", line):
                current_interface = line.split(":")[0]
            # 尋找 inet 192.168.x.x netmask 0xffffff00
            elif "inet " in line and target_ip in line:
                match = re.search(r"netmask\s+(0x[0-9a-fA-F]+)", line)
                if match:
                    hex_mask = match.group(1)
                    # 將 16 進位遮罩轉為十進位點分格式 (例如 0xffffff00 -> 255.255.255.0)
                    mask_int = int(hex_mask, 16)
                    parts = [(mask_int >> (8 * i)) & 0xFF for i in reversed(range(4))]
                    return ".".join(map(str, parts))
    except Exception:
        pass
    return None


def detect_local_subnet() -> str:
    """
    自動偵測本機所在的區域網路網段（CIDR 格式）。
    若無法自動精確取得遮罩，預設回退為 Class C (/24) 網段。
    """
    local_ip = get_local_ip()
    if not local_ip or local_ip.startswith("127."):
        return "127.0.0.1/32"

    # 嘗試由 macOS ifconfig 取得真實遮罩
    netmask = get_macos_interface_netmask(local_ip)
    if netmask:
        try:
            network = ipaddress.IPv4Network(f"{local_ip}/{netmask}", strict=False)
            # 若遮罩大於 /24 (如 /16, /8)，為避免預設掃描過久，收斂至當前 IP 所在的 /24
            if network.prefixlen < 24:
                return str(ipaddress.IPv4Network(f"{local_ip}/24", strict=False))
            return str(network)
        except ValueError:
            pass

    # 若無法取得遮罩，依照常見區網類型推測（預設以 /24 為主）
    try:
        network = ipaddress.IPv4Network(f"{local_ip}/24", strict=False)
        return str(network)
    except Exception:
        return f"{local_ip}/32"


def parse_targets(target_str: str) -> List[str]:
    """
    解析目標字串，轉換為具體的 IPv4 位址清單。
    支援格式：
    1. 單一 IP: "192.168.1.100"
    2. CIDR: "192.168.1.0/24"
    3. IP 範圍: "192.168.1.10-192.168.1.50" 或 "192.168.1.10-50"
    4. 逗號分隔多個目標: "192.168.1.1,192.168.1.2"
    """
    targets = []
    items = [item.strip() for item in target_str.split(",") if item.strip()]

    for item in items:
        # 處理範圍格式 192.168.1.10-50 或 192.168.1.10-192.168.1.50
        if "-" in item:
            parts = item.split("-")
            start_part = parts[0].strip()
            end_part = parts[1].strip()

            start_ip = ipaddress.IPv4Address(start_part)
            if "." in end_part:
                end_ip = ipaddress.IPv4Address(end_part)
            else:
                # 簡寫格式，例如 192.168.1.10-50
                prefix = start_part.rsplit(".", 1)[0]
                end_ip = ipaddress.IPv4Address(f"{prefix}.{end_part}")

            cur_int = int(start_ip)
            end_int = int(end_ip)
            if cur_int <= end_int:
                for ip_int in range(cur_int, end_int + 1):
                    targets.append(str(ipaddress.IPv4Address(ip_int)))
            continue

        # 嘗試解析為單一 IP 或 CIDR 網段
        try:
            # strict=False 允許將如 192.168.1.5/24 視為該網段
            net = ipaddress.IPv4Network(item, strict=False)
            if net.num_addresses == 1:
                targets.append(str(net.network_address))
            else:
                # 排除網路位址與廣播位址（針對標準 /24 或更大網段）
                for host in net.hosts():
                    targets.append(str(host))
        except ValueError:
            # 嘗試作為主機名稱解析
            try:
                ip = socket.gethostbyname(item)
                targets.append(ip)
            except Exception:
                pass

    return targets

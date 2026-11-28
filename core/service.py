# -*- coding: utf-8 -*-
"""
服務與協定識別模組：包含常見服務 Port 字典與非同步 Banner Grabbing
"""

import asyncio
import re
import ssl
from typing import Dict, Optional, Tuple

# 常見熱門連接埠與對應預設服務名稱字典
COMMON_PORTS: Dict[int, str] = {
    21: "FTP",
    22: "SSH",
    23: "Telnet",
    25: "SMTP",
    53: "DNS",
    80: "HTTP",
    110: "POP3",
    135: "MSRPC",
    139: "NetBIOS",
    143: "IMAP",
    443: "HTTPS",
    445: "SMB",
    554: "RTSP (攝影機串流)",
    993: "IMAPS",
    995: "POP3S",
    1433: "MSSQL",
    1521: "Oracle DB",
    1883: "MQTT",
    2049: "NFS",
    3000: "Node/React/Grafana",
    3306: "MySQL/MariaDB",
    3389: "RDP (Windows遠端桌面)",
    5000: "UPnP / Synology / Flask",
    5001: "Synology DSM (HTTPS)",
    5353: "mDNS",
    5432: "PostgreSQL",
    5900: "VNC",
    6379: "Redis",
    8000: "HTTP-Alt / Dev Server",
    8080: "HTTP-Proxy / WebApp",
    8081: "HTTP-Alt / IP Cam",
    8443: "HTTPS-Alt",
    8888: "Jupyter / HTTP-Alt",
    9000: "Portainer / SonarQube",
    9090: "Prometheus",
    9200: "Elasticsearch",
    11211: "Memcached",
    27017: "MongoDB",
}

# 探索在線主機時使用的極速探測連接埠（覆蓋率高）
DISCOVERY_PORTS = [80, 443, 22, 445, 139, 8080, 5353, 5000, 3389]


def get_service_name(port: int) -> str:
    """根據連接埠編號返回預設服務名稱"""
    return COMMON_PORTS.get(port, "未知服務")


def parse_port_range(port_str: str) -> list[int]:
    """
    解析連接埠參數字串，支援：
    1. 'top': 內建常用服務連接埠清單
    2. '1-1024': 範圍
    3. '80,443,8080': 逗號分隔列表
    4. 組合: '22,80,1000-1010'
    """
    if not port_str or port_str.lower() in ["top", "default", "common"]:
        return sorted(list(COMMON_PORTS.keys()))

    ports = set()
    parts = port_str.split(",")
    for p in parts:
        p = p.strip()
        if "-" in p:
            try:
                start_p, end_p = p.split("-")
                s = int(start_p)
                e = int(end_p)
                if 1 <= s <= 65535 and 1 <= e <= 65535 and s <= e:
                    ports.update(range(s, e + 1))
            except ValueError:
                pass
        else:
            try:
                port_num = int(p)
                if 1 <= port_num <= 65535:
                    ports.add(port_num)
            except ValueError:
                pass

    return sorted(list(ports))


async def grab_banner(ip: str, port: int, timeout: float = 1.2) -> Dict[str, str]:
    """
    非同步抓取目標連接埠的 Banner 旗標資訊（如伺服器名稱、網頁標題、協定版本等）
    """
    result = {
        "service": get_service_name(port),
        "banner": "",
        "extra": ""
    }

    # 1. 處理 HTTP / HTTPS 連接埠
    is_https = port in [443, 8443, 5001]
    is_http = port in [80, 8080, 8000, 8888, 3000, 5000, 9000, 9090] or is_https

    if is_http:
        http_info = await _grab_http_banner(ip, port, is_ssl=is_https, timeout=timeout)
        if http_info:
            result["service"] = "HTTPS" if is_https else "HTTP"
            result["banner"] = http_info.get("server", "")
            result["extra"] = http_info.get("title", "")
            return result

    # 2. 處理標準 TCP 文本協定（SSH, FTP, SMTP 等）
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(ip, port), timeout=timeout
        )
        try:
            # 部分服務（如 Redis）需要主動發送指令才會返回訊息
            if port == 6379:
                writer.write(b"PING\r\n")
                await writer.drain()

            # 讀取最初回應的問候字串
            data = await asyncio.wait_for(reader.read(256), timeout=timeout)
            banner_text = data.decode("utf-8", errors="ignore").strip()
            
            # 清理換行符號
            clean_banner = re.sub(r"[\r\n]+", " | ", banner_text)
            if clean_banner:
                result["banner"] = clean_banner[:100]
                if "SSH" in clean_banner:
                    result["service"] = "SSH"
                elif clean_banner.startswith("220") and port == 21:
                    result["service"] = "FTP"
                elif "+PONG" in clean_banner:
                    result["service"] = "Redis"
        finally:
            writer.close()
            await writer.wait_closed()
    except Exception:
        pass

    return result


async def _grab_http_banner(ip: str, port: int, is_ssl: bool = False, timeout: float = 1.2) -> Optional[Dict[str, str]]:
    """專門擷取 HTTP/HTTPS 服務的 Server Header 與 HTML Title"""
    try:
        ssl_ctx = None
        if is_ssl:
            # 建立寬鬆的 SSL 上下文以相容自簽憑證或內網設備
            ssl_ctx = ssl.create_default_context()
            ssl_ctx.check_hostname = False
            ssl_ctx.verify_mode = ssl.CERT_NONE

        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(ip, port, ssl=ssl_ctx), timeout=timeout
        )
        
        request = (
            f"GET / HTTP/1.1\r\n"
            f"Host: {ip}:{port}\r\n"
            f"User-Agent: Mozilla/5.0 (Macintosh; PortScanner)\r\n"
            f"Accept: */*\r\n"
            f"Connection: close\r\n\r\n"
        )
        writer.write(request.encode("utf-8"))
        await writer.drain()

        # 讀取最多 2KB 內容以取得 Header 與 Title
        response_bytes = await asyncio.wait_for(reader.read(2048), timeout=timeout)
        writer.close()
        await writer.wait_closed()

        response_text = response_bytes.decode("utf-8", errors="ignore")
        server_match = re.search(r"^Server:\s*(.+)$", response_text, re.MULTILINE | re.IGNORECASE)
        title_match = re.search(r"<title>(.*?)</title>", response_text, re.DOTALL | re.IGNORECASE)

        server_header = server_match.group(1).strip() if server_match else ""
        title = title_match.group(1).strip() if title_match else ""
        title = re.sub(r"\s+", " ", title)  # 壓縮多餘空白

        return {
            "server": server_header[:40],
            "title": f"Title: {title[:40]}" if title else ""
        }
    except Exception:
        return None

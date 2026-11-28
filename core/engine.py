# -*- coding: utf-8 -*-
"""
高效非同步掃描引擎：負責主機探活、連接埠併發探測與結果聚合
"""

import asyncio
import socket
from typing import Callable, Dict, List, Optional, Set
from .service import DISCOVERY_PORTS, grab_banner


async def test_tcp_port(
    ip: str,
    port: int,
    timeout: float,
    semaphore: asyncio.Semaphore
) -> bool:
    """
    透過嘗試建立 TCP 連線來測試連接埠是否開放。
    使用 Semaphore 嚴格限制同時進行的連線數量。
    """
    async with semaphore:
        try:
            conn = asyncio.open_connection(ip, port)
            reader, writer = await asyncio.wait_for(conn, timeout=timeout)
            writer.close()
            await writer.wait_closed()
            return True
        except (asyncio.TimeoutError, ConnectionRefusedError, OSError):
            return False
        except Exception:
            return False


async def discover_alive_hosts(
    hosts: List[str],
    discovery_ports: Optional[List[int]] = None,
    concurrency: int = 200,
    timeout: float = 0.8,
    progress_callback: Optional[Callable[[int, int], None]] = None,
    abort_check: Optional[Callable[[], bool]] = None
) -> List[str]:
    """
    非同步探索網段中活躍的主機。
    針對每個候選 IP，測試常見代表性連接埠；只要任一埠開放，即標記為在線主機。
    使用 Worker Pool (生產者-消費者模式) 實作，即使掃描 6.5 萬個 IP (如 192.168.0.1-192.168.254.254)，
    也能維持極低的記憶體佔用與極高併發速度。
    """
    if discovery_ports is None:
        # 若目標主機數量超過 1000 台 (大網段/B類網段)，精選最普及的 3 個連接埠以提速 300%
        if len(hosts) > 1000:
            discovery_ports = [80, 445, 22]
        else:
            discovery_ports = DISCOVERY_PORTS

    alive_hosts: Set[str] = set()
    total_hosts = len(hosts)
    completed_hosts = 0

    # 任務佇列：以 host 為單位分派
    task_queue: asyncio.Queue = asyncio.Queue()
    for host in hosts:
        task_queue.put_nowait(host)

    # 限制同時建立的 socket 數量
    semaphore = asyncio.Semaphore(concurrency)

    async def worker():
        nonlocal completed_hosts
        while not task_queue.empty():
            if abort_check and abort_check():
                break

            try:
                host = task_queue.get_nowait()
            except asyncio.QueueEmpty:
                break

            # 探測該主機的代表性 Port
            for port in discovery_ports:
                if abort_check and abort_check():
                    break
                is_open = await test_tcp_port(host, port, timeout, semaphore)
                if is_open:
                    alive_hosts.add(host)
                    break  # 只要有一個 Port 開放即證明該主機在線，無需測其他 port

            completed_hosts += 1
            if progress_callback:
                # 節流回報：避免每台主機頻繁更新造成介面卡頓
                if total_hosts <= 500 or completed_hosts % 10 == 0 or completed_hosts == total_hosts:
                    progress_callback(completed_hosts, total_hosts)

            task_queue.task_done()

    # 建立固定數量的 worker 協程
    num_workers = min(concurrency, total_hosts)
    worker_tasks = [asyncio.create_task(worker()) for _ in range(num_workers)]

    if worker_tasks:
        await asyncio.gather(*worker_tasks)

    # 依照 IP 排序回傳
    return sorted(list(alive_hosts), key=lambda ip: [int(x) for x in ip.split(".") if x.isdigit()])


async def scan_single_host(
    ip: str,
    ports: List[int],
    concurrency: int = 200,
    timeout: float = 1.0,
    grab_banners: bool = True,
    progress_callback: Optional[Callable[[int, int], None]] = None,
    abort_check: Optional[Callable[[], bool]] = None
) -> Dict:
    """
    針對單一目標主機進行指定的連接埠清單掃描與服務識別。
    支援透過 abort_check 回呼即時中斷掃描。
    """
    semaphore = asyncio.Semaphore(concurrency)
    total_ports = len(ports)
    completed = 0
    open_ports = []

    async def scan_worker(port: int):
        nonlocal completed
        if abort_check and abort_check():
            return

        is_open = await test_tcp_port(ip, port, timeout, semaphore)
        if is_open:
            open_ports.append(port)
        completed += 1
        if progress_callback:
            progress_callback(completed, total_ports)

    # 1. 執行連接埠探測
    tasks = [asyncio.create_task(scan_worker(p)) for p in ports]
    if tasks:
        await asyncio.gather(*tasks)

    open_ports.sort()

    # 2. 獲取主機名稱（反向 DNS 查詢）
    hostname = ""
    try:
        loop = asyncio.get_running_loop()
        # 避免 blocking 操作阻塞 asyncio 事件迴圈
        host_info = await loop.run_in_executor(None, socket.gethostbyaddr, ip)
        hostname = host_info[0]
    except Exception:
        hostname = ""

    # 3. 對開放連接埠進行 Banner / 服務識別
    services_info = []
    if grab_banners and open_ports:
        banner_tasks = [grab_banner(ip, p, timeout=timeout + 0.5) for p in open_ports]
        banners = await asyncio.gather(*banner_tasks)
        for p, banner_data in zip(open_ports, banners):
            services_info.append({
                "port": p,
                "service": banner_data.get("service", "Unknown"),
                "banner": banner_data.get("banner", ""),
                "extra": banner_data.get("extra", "")
            })
    else:
        for p in open_ports:
            services_info.append({
                "port": p,
                "service": "Open",
                "banner": "",
                "extra": ""
            })

    return {
        "ip": ip,
        "hostname": hostname,
        "open_ports_count": len(open_ports),
        "services": services_info
    }

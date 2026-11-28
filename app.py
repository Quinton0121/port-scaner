#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Flask Web 視覺化管理伺服器
提供即時 Server-Sent Events (SSE) 串流推播、掃描控制與報告匯出
"""

import asyncio
import json
import queue
import threading
import time
import uuid
from typing import Dict, Any

from flask import Flask, Response, jsonify, render_template, request

from core.engine import discover_alive_hosts, scan_single_host
from core.network import detect_local_subnet, get_local_ip, parse_targets
from core.service import COMMON_PORTS, parse_port_range

app = Flask(__name__)

# 存放進行中或已完成任務的狀態與佇列
# 格式: { task_id: { "queue": queue.Queue(), "status": "running"|"completed", "result": {...} } }
TASKS: Dict[str, Dict[str, Any]] = {}


def background_scan_task(task_id: str, config: dict):
    """
    在獨立線程中執行 asyncio 非同步掃描，並透過 queue 即時向 SSE 串流發送狀態事件
    """
    task_info = TASKS.get(task_id)
    if not task_info:
        return

    event_queue: queue.Queue = task_info["queue"]
    abort_event: threading.Event = task_info["abort_event"]

    def is_aborted() -> bool:
        return abort_event.is_set()

    def emit(event_type: str, data: dict):
        event_queue.put({"type": event_type, **data})

    try:
        target_str = config.get("target") or detect_local_subnet()
        ports_str = config.get("ports", "top")
        concurrency = int(config.get("concurrency", 200))
        timeout = float(config.get("timeout", 0.8))
        skip_discovery = bool(config.get("skip_discovery", False))
        no_banner = bool(config.get("no_banner", False))

        candidate_hosts = parse_targets(target_str)
        if not candidate_hosts:
            emit("error", {"message": "找不到任何有效的主機目標，請檢查輸入的 IP 或網段。"})
            return

        ports_to_scan = parse_port_range(ports_str)
        start_time = time.time()

        emit("status", {
            "stage": "init",
            "message": f"準備掃描 {len(candidate_hosts)} 個 IP 目標，待測連接埠共 {len(ports_to_scan)} 個...",
            "total_hosts": len(candidate_hosts),
            "total_ports": len(ports_to_scan)
        })

        async def run_async_engine():
            alive_hosts = []
            # 階段 1：探索在線存活主機
            if len(candidate_hosts) == 1 or skip_discovery:
                alive_hosts = candidate_hosts
            else:
                if is_aborted():
                    return

                emit("status", {
                    "stage": "discovery",
                    "message": "階段 1/2：正在併發探索在線存活主機..."
                })

                def on_discovery_progress(done, total):
                    if not is_aborted():
                        emit("progress", {
                            "phase": "discovery",
                            "done": done,
                            "total": total,
                            "percent": round((done / total) * 100, 1) if total > 0 else 0
                        })

                alive_hosts = await discover_alive_hosts(
                    candidate_hosts,
                    concurrency=concurrency,
                    timeout=min(timeout, 0.8),
                    progress_callback=on_discovery_progress,
                    abort_check=is_aborted
                )

            if is_aborted():
                return

            emit("status", {
                "stage": "host_scan",
                "message": f"探索完成！發現 {len(alive_hosts)} 台在線主機，開始深入識別服務與 Port...",
                "alive_count": len(alive_hosts)
            })

            results = []
            total_open = 0

            # 階段 2：針對在線主機進行深入 Port 掃描與服務抓取
            for idx, host_ip in enumerate(alive_hosts, 1):
                if is_aborted():
                    break

                def on_host_progress(done, total):
                    if not is_aborted():
                        emit("progress", {
                            "phase": "host",
                            "current_ip": host_ip,
                            "host_index": idx,
                            "total_hosts": len(alive_hosts),
                            "done": done,
                            "total": total,
                            "percent": round((done / total) * 100, 1) if total > 0 else 0
                        })

                host_result = await scan_single_host(
                    host_ip,
                    ports=ports_to_scan,
                    concurrency=concurrency,
                    timeout=timeout,
                    grab_banners=not no_banner,
                    progress_callback=on_host_progress,
                    abort_check=is_aborted
                )

                if is_aborted():
                    break

                results.append(host_result)
                total_open += host_result["open_ports_count"]

                # 即時向前端推播該台主機的完整掃描成果
                emit("host_found", {
                    "host": host_result,
                    "host_index": idx,
                    "total_hosts": len(alive_hosts)
                })

            elapsed = round(time.time() - start_time, 2)
            final_report = {
                "target": target_str,
                "elapsed_seconds": elapsed,
                "hosts_scanned": len(candidate_hosts),
                "alive_hosts_count": len(alive_hosts),
                "total_open_ports": total_open,
                "results": results
            }
            task_info["result"] = final_report

            if is_aborted():
                task_info["status"] = "stopped"
                emit("stopped", {
                    "summary": final_report,
                    "message": f"掃描已由使用者手動中止 (已完成掃描 {len(results)} 台主機，共探得 {total_open} 個服務)。"
                })
            else:
                task_info["status"] = "completed"
                emit("complete", {
                    "summary": final_report,
                    "message": f"掃描順利完成！耗時 {elapsed} 秒，共探測到 {total_open} 個開放服務。"
                })

        # 執行非同步掃描事件迴圈
        asyncio.run(run_async_engine())

    except Exception as e:
        emit("error", {"message": f"掃描過程中發生非預期錯誤: {str(e)}"})
    finally:
        # 發送結束標記哨兵
        event_queue.put(None)


@app.route("/")
def index():
    """渲染主頁面"""
    return render_template("index.html")


@app.route("/api/info", methods=["GET"])
def get_network_info():
    """回傳當前 macOS 伺服器的網路資訊與推薦網段"""
    local_ip = get_local_ip()
    subnet = detect_local_subnet()
    return jsonify({
        "local_ip": local_ip,
        "recommended_subnet": subnet,
        "top_ports_count": len(COMMON_PORTS)
    })


@app.route("/api/scan/start", methods=["POST"])
def start_scan():
    """啟動新的掃描任務"""
    config = request.get_json() or {}
    task_id = str(uuid.uuid4())
    abort_event = threading.Event()
    
    TASKS[task_id] = {
        "queue": queue.Queue(),
        "status": "running",
        "result": None,
        "abort_event": abort_event,
        "created_at": time.time()
    }

    # 建立背景執行緒處理掃描
    thread = threading.Thread(
        target=background_scan_task,
        args=(task_id, config),
        daemon=True
    )
    thread.start()

    return jsonify({"success": True, "task_id": task_id})


@app.route("/api/scan/stop/<task_id>", methods=["POST"])
def stop_scan(task_id: str):
    """中止進行中的掃描任務"""
    task_info = TASKS.get(task_id)
    if not task_info:
        return jsonify({"error": "找不到此任務 ID"}), 404

    task_info["abort_event"].set()
    task_info["status"] = "stopping"
    return jsonify({"success": True, "message": "已發送中止請求"})


@app.route("/api/scan/stream/<task_id>", methods=["GET"])
def stream_scan_events(task_id: str):
    """
    透過 Server-Sent Events (SSE) 即時向瀏覽器推播掃描進度與結果
    """
    task_info = TASKS.get(task_id)
    if not task_info:
        return jsonify({"error": "找不到此任務 ID"}), 404

    event_queue = task_info["queue"]

    def event_generator():
        while True:
            try:
                # 設定超時以便定期維持連線或檢查
                event = event_queue.get(timeout=30)
                if event is None:
                    # 結束哨兵
                    break
                yield f"data: {json.dumps(event, ensure_ascii=False)}\n\n"
            except queue.Empty:
                # 心跳保持
                yield ": keep-alive\n\n"

    response = Response(event_generator(), mimetype="text/event-stream")
    response.headers["Cache-Control"] = "no-cache"
    response.headers["X-Accel-Buffering"] = "no"
    return response


@app.route("/api/scan/export/<task_id>", methods=["GET"])
def export_scan_result(task_id: str):
    """匯出該任務的掃描結果為 JSON 檔案"""
    task_info = TASKS.get(task_id)
    if not task_info or not task_info.get("result"):
        return jsonify({"error": "任務未完成或不存在"}), 404

    result_json = json.dumps(task_info["result"], ensure_ascii=False, indent=2)
    filename = f"port_scan_{task_id[:8]}.json"
    
    return Response(
        result_json,
        mimetype="application/json",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )


if __name__ == "__main__":
    # macOS 本地開發伺服器啟動於 127.0.0.1:5005
    print("啟動 LAN Port Scanner Web 伺服器...")
    print("存取網址: http://127.0.0.1:5005")
    app.run(host="0.0.0.0", port=5005, debug=False, threaded=True)

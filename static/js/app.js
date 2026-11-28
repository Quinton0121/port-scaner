/**
 * LAN Port Scanner Pro - 前端即時互動與 SSE 串流處理邏輯
 */

document.addEventListener("DOMContentLoaded", () => {
  // DOM 元素引用
  const localIpBadge = document.getElementById("local-ip-badge");
  const localSubnetBadge = document.getElementById("local-subnet-badge");
  const inputTarget = document.getElementById("input-target");
  const inputPorts = document.getElementById("input-ports");
  const btnAutoFill = document.getElementById("btn-auto-fill");
  const portPresets = document.querySelectorAll(".port-preset");

  const scanForm = document.getElementById("scan-form");
  const btnStartScan = document.getElementById("btn-start-scan");
  const btnStopScan = document.getElementById("btn-stop-scan");
  const btnExportJson = document.getElementById("btn-export-json");

  // 進度面板
  const progressBox = document.getElementById("progress-box");
  const progressStatusText = document.getElementById("progress-status-text");
  const progressPercentage = document.getElementById("progress-percentage");
  const progressBarFill = document.getElementById("progress-bar-fill");
  const progressDetail = document.getElementById("progress-detail");

  // 數據統計指標
  const statHostsTotal = document.getElementById("stat-hosts-total");
  const statHostsAlive = document.getElementById("stat-hosts-alive");
  const statPortsOpen = document.getElementById("stat-ports-open");
  const statTimeElapsed = document.getElementById("stat-time-elapsed");

  // 結果列表與空狀態
  const emptyState = document.getElementById("empty-state");
  const hostsGrid = document.getElementById("hosts-grid");
  const resultsCountBadge = document.getElementById("results-count-badge");
  const searchFilter = document.getElementById("search-filter");

  // 當前全域狀態
  let currentSubnet = "";
  let currentTaskId = null;
  let activeEventSource = null;
  let allFoundHosts = [];

  // ================= 1. 初始化取得網路資訊 =================
  async function fetchNetworkInfo() {
    try {
      const res = await fetch("/api/info");
      if (res.ok) {
        const data = await res.json();
        localIpBadge.textContent = `本機 IP: ${data.local_ip}`;
        localSubnetBadge.textContent = `網段: ${data.recommended_subnet}`;
        currentSubnet = data.recommended_subnet;
        
        // 預設將推薦網段帶入輸入框
        if (!inputTarget.value && currentSubnet) {
          inputTarget.value = currentSubnet;
        }
      }
    } catch (e) {
      console.warn("無法取得網路資訊:", e);
      localIpBadge.textContent = "IP 偵測離線";
      localSubnetBadge.textContent = "手動輸入網段";
    }
  }
  fetchNetworkInfo();

  // 自動填入按鈕
  btnAutoFill.addEventListener("click", () => {
    if (currentSubnet) {
      inputTarget.value = currentSubnet;
    }
  });

  // 連接埠預設快捷標籤點擊
  portPresets.forEach(btn => {
    btn.addEventListener("click", () => {
      inputPorts.value = btn.getAttribute("data-val");
    });
  });

  // 中止掃描按鈕點擊
  btnStopScan.addEventListener("click", async () => {
    if (!currentTaskId) return;
    btnStopScan.disabled = true;
    btnStopScan.innerHTML = `
      <svg viewBox="0 0 24 24" width="18" height="18" fill="currentColor">
        <rect x="6" y="6" width="12" height="12" rx="2"></rect>
      </svg>
      <span>正在中止...</span>
    `;
    try {
      await fetch(`/api/scan/stop/${currentTaskId}`, { method: "POST" });
    } catch (err) {
      console.error("發送中止請求失敗:", err);
    }
  });

  // ================= 2. 啟動掃描與 SSE 串流連線 =================
  scanForm.addEventListener("submit", async (e) => {
    e.preventDefault();

    const target = inputTarget.value.trim();
    if (!target) return;

    // 重設 UI 狀態
    if (activeEventSource) {
      activeEventSource.close();
    }
    allFoundHosts = [];
    hostsGrid.innerHTML = "";
    emptyState.style.display = "none";
    progressBox.style.display = "block";
    document.getElementById("scan-spinner").style.display = "block";
    
    // 切換按鈕狀態：隱藏啟動、顯示中止
    btnStartScan.style.display = "none";
    btnStopScan.style.display = "inline-flex";
    btnStopScan.disabled = false;
    btnStopScan.innerHTML = `
      <svg viewBox="0 0 24 24" width="18" height="18" fill="currentColor">
        <rect x="6" y="6" width="12" height="12" rx="2"></rect>
      </svg>
      <span>中止掃描</span>
    `;
    btnExportJson.disabled = true;

    // 重設指標
    statHostsAlive.textContent = "0";
    statPortsOpen.textContent = "0";
    statTimeElapsed.textContent = "進行中...";
    resultsCountBadge.textContent = "0 台設備";
    updateProgressBar(0, "正在發送掃描請求至後端引擎...");

    const payload = {
      target: target,
      ports: inputPorts.value.trim() || "top",
      concurrency: parseInt(document.getElementById("input-concurrency").value) || 200,
      timeout: parseFloat(document.getElementById("input-timeout").value) || 0.8,
      skip_discovery: document.getElementById("check-skip-discovery").checked,
      no_banner: document.getElementById("check-no-banner").checked
    };

    try {
      const res = await fetch("/api/scan/start", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload)
      });

      if (!res.ok) throw new Error("啟動掃描失敗");
      const data = await res.json();
      currentTaskId = data.task_id;

      // 建立 Server-Sent Events 串流監聽
      connectEventStream(currentTaskId);
    } catch (err) {
      alert("啟動掃描時發生錯誤：" + err.message);
      resetScanUI();
    }
  });

  function connectEventStream(taskId) {
    activeEventSource = new EventSource(`/api/scan/stream/${taskId}`);

    activeEventSource.onmessage = (event) => {
      try {
        const msg = JSON.parse(event.data);
        handleStreamMessage(msg);
      } catch (err) {
        console.error("解析 SSE 事件出錯:", err, event.data);
      }
    };

    activeEventSource.onerror = (err) => {
      console.warn("SSE 串流中斷或結束:", err);
      activeEventSource.close();
      resetScanUI();
    };
  }

  // 處理各類 SSE 事件
  function handleStreamMessage(msg) {
    switch (msg.type) {
      case "status":
        if (msg.total_hosts) {
          statHostsTotal.textContent = msg.total_hosts;
        }
        progressStatusText.textContent = msg.message;
        break;

      case "progress":
        if (msg.phase === "discovery") {
          updateProgressBar(
            msg.percent,
            `[階段 1/2 存活探測] 正在檢查在線主機: ${msg.done} / ${msg.total} (${msg.percent}%)`
          );
        } else if (msg.phase === "host") {
          const overallPercent = Math.min(100, Math.round((msg.host_index / msg.total_hosts) * 100));
          updateProgressBar(
            overallPercent,
            `[階段 2/2 服務掃描] 正在深度識別主機 (${msg.host_index}/${msg.total_hosts}): ${msg.current_ip}`
          );
        }
        break;

      case "host_found":
        const host = msg.host;
        allFoundHosts.push(host);
        renderHostCard(host);
        // 更新累加數據
        statHostsAlive.textContent = allFoundHosts.length;
        const totalOpen = allFoundHosts.reduce((sum, h) => sum + h.open_ports_count, 0);
        statPortsOpen.textContent = totalOpen;
        resultsCountBadge.textContent = `${allFoundHosts.length} 台設備`;
        break;

      case "complete":
        const summary = msg.summary;
        statTimeElapsed.textContent = `${summary.elapsed_seconds}s`;
        updateProgressBar(100, msg.message);
        progressStatusText.textContent = "掃描完成";
        document.getElementById("scan-spinner").style.display = "none";
        
        resetScanUI();
        btnExportJson.disabled = false;
        activeEventSource.close();
        break;

      case "stopped":
        const stopSummary = msg.summary;
        if (stopSummary && stopSummary.elapsed_seconds) {
          statTimeElapsed.textContent = `${stopSummary.elapsed_seconds}s (已中止)`;
        }
        progressStatusText.textContent = "已中止掃描";
        progressDetail.textContent = msg.message;
        document.getElementById("scan-spinner").style.display = "none";
        
        resetScanUI();
        // 若已有主機成果，仍允許匯出
        if (allFoundHosts.length > 0) {
          btnExportJson.disabled = false;
        }
        activeEventSource.close();
        break;

      case "error":
        alert("掃描出錯: " + msg.message);
        resetScanUI();
        break;
    }
  }

  function updateProgressBar(percent, detailText) {
    progressBarFill.style.width = `${percent}%`;
    progressPercentage.textContent = `${percent}%`;
    if (detailText) {
      progressDetail.textContent = detailText;
    }
  }

  function resetScanUI() {
    btnStartScan.style.display = "inline-flex";
    btnStartScan.disabled = false;
    btnStopScan.style.display = "none";
    btnStopScan.disabled = false;
    document.getElementById("scan-spinner").style.display = "none";
  }

  // ================= 3. 動態渲染主機卡片 =================
  function renderHostCard(host) {
    const card = document.createElement("div");
    card.className = "host-card";
    card.setAttribute("data-ip", host.ip);
    card.setAttribute("data-host", host.hostname || "");

    const hasPorts = host.open_ports_count > 0;
    const badgeClass = hasPorts ? "badge-has-ports" : "badge-no-ports";
    const badgeText = hasPorts ? `開放 ${host.open_ports_count} 個服務` : "無開放常用連接埠";

    // 建立服務清單 HTML
    let servicesHtml = "";
    if (hasPorts) {
      servicesHtml = `<div class="services-list">`;
      host.services.forEach(svc => {
        let detailsHtml = "";
        if (svc.banner) {
          detailsHtml += `<span class="banner-tag" title="${escapeHtml(svc.banner)}">${escapeHtml(svc.banner)}</span>`;
        }
        if (svc.extra) {
          detailsHtml += `<span class="banner-tag banner-title" title="${escapeHtml(svc.extra)}">${escapeHtml(svc.extra)}</span>`;
        }

        servicesHtml += `
          <div class="service-item" data-port="${svc.port}" data-service="${escapeHtml(svc.service)}">
            <span class="service-port">${svc.port}/tcp</span>
            <span class="service-name">${escapeHtml(svc.service)}</span>
            <div class="service-details">${detailsHtml || '<span class="text-muted" style="font-size:0.75rem;">-</span>'}</div>
          </div>
        `;
      });
      servicesHtml += `</div>`;
    }

    card.innerHTML = `
      <div class="host-header">
        <div class="host-ip-group">
          <span class="host-ip">${escapeHtml(host.ip)}</span>
          ${host.hostname ? `<span class="host-name">(${escapeHtml(host.hostname)})</span>` : ""}
        </div>
        <span class="ports-badge ${badgeClass}">${badgeText}</span>
      </div>
      ${servicesHtml}
    `;

    hostsGrid.appendChild(card);
  }

  // ================= 4. 即時搜尋與關鍵字過濾 =================
  searchFilter.addEventListener("input", (e) => {
    const query = e.target.value.toLowerCase().trim();
    const cards = hostsGrid.querySelectorAll(".host-card");

    cards.forEach(card => {
      const ip = card.getAttribute("data-ip").toLowerCase();
      const hostname = (card.getAttribute("data-host") || "").toLowerCase();
      const textContent = card.textContent.toLowerCase();

      if (!query || ip.includes(query) || hostname.includes(query) || textContent.includes(query)) {
        card.style.display = "";
      } else {
        card.style.display = "none";
      }
    });
  });

  // ================= 5. 匯出報告 =================
  btnExportJson.addEventListener("click", () => {
    if (currentTaskId) {
      window.location.href = `/api/scan/export/${currentTaskId}`;
    }
  });

  // 工具函式：HTML 特殊字元跳脫
  function escapeHtml(str) {
    if (!str) return "";
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#039;");
  }
});

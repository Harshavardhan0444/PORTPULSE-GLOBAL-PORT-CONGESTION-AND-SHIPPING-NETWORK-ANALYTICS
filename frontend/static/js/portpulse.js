/* PortPulse Shared Frontend Utilities */
window.PortPulse = {
  charts: {},

  async api(url, options = {}) {
    const opts = {
      credentials: "same-origin",
      headers: { ...(options.headers || {}) },
      ...options,
    };
    if (opts.body && !(opts.body instanceof FormData) && !opts.headers["Content-Type"]) {
      opts.headers["Content-Type"] = "application/json";
    }
    const resp = await fetch(url, opts);
    const contentType = resp.headers.get("content-type") || "";
    const payload = contentType.includes("application/json") ? await resp.json() : await resp.text();
    if (!resp.ok) {
      const msg = (payload && payload.error) ? payload.error : `Request failed (${resp.status})`;
      throw new Error(msg);
    }
    return payload;
  },

  fmtNum(n, decimals = 0) {
    if (n === null || n === undefined || Number.isNaN(Number(n))) return "—";
    return Number(n).toLocaleString(undefined, {
      minimumFractionDigits: decimals,
      maximumFractionDigits: decimals,
    });
  },

  fmtBytes(bytes) {
    if (!bytes) return "0 B";
    const units = ["B", "KB", "MB", "GB"];
    let i = 0;
    let val = Number(bytes);
    while (val >= 1024 && i < units.length - 1) {
      val /= 1024;
      i += 1;
    }
    return `${val.toFixed(1)} ${units[i]}`;
  },

  esc(str) {
    if (str === null || str === undefined) return "";
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  },

  notify(message, type = "info") {
    const container = document.getElementById("ppToastContainer");
    if (!container) return;
    const bgMap = {
      success: "text-bg-success",
      danger: "text-bg-danger",
      warning: "text-bg-warning",
      info: "text-bg-dark",
    };
    const el = document.createElement("div");
    el.className = `toast align-items-center ${bgMap[type] || "text-bg-dark"} border-0 show mb-2`;
    el.role = "alert";
    el.innerHTML = `
      <div class="d-flex">
        <div class="toast-body small fw-medium">${this.esc(message)}</div>
        <button type="button" class="btn-close btn-close-white me-2 m-auto" onclick="this.closest('.toast').remove()"></button>
      </div>`;
    container.appendChild(el);
    setTimeout(() => el.remove(), 5000);
  },

  renderChart(canvasId, config) {
    const canvas = document.getElementById(canvasId);
    if (!canvas) return null;
    if (this.charts[canvasId]) {
      this.charts[canvasId].destroy();
    }
    this.charts[canvasId] = new Chart(canvas.getContext("2d"), config);
    return this.charts[canvasId];
  },

  initDataTable(tableId, options = {}) {
    if (typeof $ === "undefined" || !$.fn.DataTable) return null;
    const selector = `#${tableId}`;
    if ($.fn.DataTable.isDataTable(selector)) {
      $(selector).DataTable().destroy();
    }
    return $(selector).DataTable({
      pageLength: 10,
      responsive: true,
      order: [],
      ...options,
    });
  },

  async logout() {
    try {
      await this.api("/api/auth/logout", { method: "POST" });
    } catch (_) {
      // ignore
    }
    window.location.href = "/login";
  },
};

document.addEventListener("DOMContentLoaded", () => {
  const toggleBtn = document.getElementById("sidebarToggleBtn");
  const sidebar = document.getElementById("ppSidebar");
  if (toggleBtn && sidebar) {
    toggleBtn.addEventListener("click", () => sidebar.classList.toggle("open"));
  }
});

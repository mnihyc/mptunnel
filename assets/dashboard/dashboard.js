(function () {
  "use strict";

  const HEALTH_ENDPOINT = "/api/v4/health";
  const STATUS_ENDPOINT = "/api/v4/status";
  const PEER_ENDPOINT = "/api/v4/diagnostics/peer";
  const BALANCER_ACTION_ENDPOINT = "/api/v4/balancers/actions";
  const EXPECTED_SCHEMA = "mptunnel.management.v4";
  const TOKEN_STORAGE_KEY = "mptunnel.dashboard.bearer";
  const NAVIGATION_STORAGE_KEY = "mptunnel.dashboard.navigation-collapsed";
  const REFRESH_STORAGE_KEY = "mptunnel.dashboard.refresh-interval-ms";
  const CHART_WINDOW_STORAGE_KEY = "mptunnel.dashboard.chart-window-ms";
  const REFRESH_INTERVALS_MS = [0, 1000, 5000, 30000];
  const CHART_WINDOWS_MS = [0, 900000, 3600000, 21600000, 86400000];
  const DEFAULT_REFRESH_INTERVAL_MS = 5000;
  const DEFAULT_CHART_WINDOW_MS = 900000;
  const REQUEST_TIMEOUT_MS = 8000;
  // Match the responder's per-session admission interval, measured after completion.
  const PEER_REQUEST_MIN_INTERVAL_MS = 1000;
  const MIN_STALE_AFTER_MS = 6500;
  const QUALITY_PAYLOAD_BYTES = 64 * 1024;
  const LOCAL_PATH_SORT_COLUMNS = [
    "state", "path", "service", "carrier", "use", "latency", "rate", "loss",
    "quality", "flight", "evidence", "flows"
  ];
  const PEER_PATH_SORT_COLUMNS = [
    "state", "path", "carrier", "use", "latency", "rate", "loss", "quality",
    "flight", "evidence"
  ];
  const NATURAL_SORT_COLLATOR = new Intl.Collator("en", {
    numeric: true,
    sensitivity: "base"
  });

  const elements = {
    notice: byId("notice"),
    noticeText: byId("notice-text"),
    connectionDot: byId("connection-dot"),
    connectionLabel: byId("connection-label"),
    roleLabel: byId("role-label"),
    freshnessLabel: byId("freshness-label"),
    refreshButton: byId("refresh-button"),
    refreshInterval: byId("refresh-interval"),
    chartWindow: byId("chart-window"),
    accessButton: byId("access-button"),
    appShell: byId("app-shell"),
    sidebarToggle: byId("sidebar-toggle"),
    srStatus: byId("sr-status"),
    overviewTimestamp: byId("overview-timestamp"),
    balancersTabCount: byId("balancers-tab-count"),
    pathsTabCount: byId("paths-tab-count"),
    sessionsTabCount: byId("sessions-tab-count"),
    pathUnderlayFilter: byId("path-underlay-filter"),
    pathStateFilter: byId("path-state-filter"),
    sessionFilter: byId("session-filter"),
    pathsBody: byId("paths-body"),
    pathsEmpty: byId("paths-empty"),
    sessionsBody: byId("sessions-body"),
    sessionsEmpty: byId("sessions-empty"),
    flowsBody: byId("flows-body"),
    flowsEmpty: byId("flows-empty"),
    overviewConnectionsBody: byId("overview-connections-body"),
    overviewConnectionsEmpty: byId("overview-connections-empty"),
    overviewConnectionsCount: byId("overview-connections-count"),
    overviewSessionsBody: byId("overview-sessions-body"),
    overviewSessionsEmpty: byId("overview-sessions-empty"),
    overviewSessionsCount: byId("overview-sessions-count"),
    overviewPathGroups: byId("overview-path-groups"),
    overviewPathGroupTemplate: byId("overview-path-group-template"),
    overviewPathsEmpty: byId("overview-paths-empty"),
    overviewPathsCount: byId("overview-paths-count"),
    overviewPeerContext: byId("overview-peer-context"),
    overviewPeerState: byId("overview-peer-state"),
    overviewPeerAllowBadge: byId("overview-peer-allow-badge"),
    overviewPeerPathsList: byId("overview-peer-path-groups"),
    overviewPeerPathsEmpty: byId("overview-peer-paths-empty"),
    overviewPeerPathGroupTemplate: byId("overview-peer-path-group-template"),
    trafficBreakdownBody: byId("traffic-breakdown-body"),
    servicesList: byId("services-list"),
    admissionBody: byId("admission-body"),
    inboundServicesBody: byId("inbound-services-body"),
    inboundServicesEmpty: byId("inbound-services-empty"),
    inboundServicesCount: byId("inbound-services-count"),
    tunL3ServicesBody: byId("tun-l3-services-body"),
    tunL3ServicesEmpty: byId("tun-l3-services-empty"),
    tunL3ServicesCount: byId("tun-l3-services-count"),
    outboundServicesBody: byId("outbound-services-body"),
    outboundServicesEmpty: byId("outbound-services-empty"),
    outboundServicesCount: byId("outbound-services-count"),
    overviewBalancersBody: byId("overview-balancers-body"),
    overviewBalancersEmpty: byId("overview-balancers-empty"),
    overviewBalancersCount: byId("overview-balancers-count"),
    balancerList: byId("balancer-list"),
    balancersEmpty: byId("balancers-empty"),
    balancerActionState: byId("balancer-action-state"),
    trafficChart: byId("traffic-chart"),
    trafficChartEmpty: byId("traffic-chart-empty"),
    trafficChartWindow: byId("traffic-chart-window"),
    trafficChartDetail: byId("traffic-chart-detail"),
    trafficChartTitle: byId("traffic-chart-title"),
    chartModeSpeed: byId("chart-mode-speed"),
    chartModeTotal: byId("chart-mode-total"),
    flowsChart: byId("flows-chart"),
    flowsChartEmpty: byId("flows-chart-empty"),
    flowsChartWindow: byId("flows-chart-window"),
    flowsChartDetail: byId("flows-chart-detail"),
    peerCapability: byId("peer-capability"),
    peerAllowBadge: byId("peer-allow-badge"),
    peerSessionSelect: byId("peer-session-select"),
    peerRequestButton: byId("peer-request-button"),
    peerRequestState: byId("peer-request-state"),
    peerResult: byId("peer-result"),
    peerResultSummary: byId("peer-result-summary"),
    peerPathsBody: byId("peer-paths-body"),
    peerPathsEmpty: byId("peer-paths-empty"),
    diagnosticsMetrics: byId("diagnostics-metrics"),
    diagnosticsNotes: byId("diagnostics-notes"),
    authDialog: byId("auth-dialog"),
    authForm: byId("auth-form"),
    authMessage: byId("auth-message"),
    authError: byId("auth-error"),
    tokenInput: byId("token-input"),
    forgetTokenButton: byId("forget-token-button"),
    authCancelButton: byId("auth-cancel-button"),
    kpiToRate: byId("kpi-to-rate"),
    kpiToTotal: byId("kpi-to-total"),
    kpiFromRate: byId("kpi-from-rate"),
    kpiFromTotal: byId("kpi-from-total"),
    kpiActiveFlows: byId("kpi-active-flows"),
    kpiFlowDetail: byId("kpi-flow-detail"),
    kpiLivePaths: byId("kpi-live-paths"),
    kpiPathDetail: byId("kpi-path-detail"),
    kpiQueue: byId("kpi-queue"),
    kpiFlight: byId("kpi-flight"),
    kpiPathRate: byId("kpi-path-rate"),
    kpiPathPacing: byId("kpi-path-pacing")
  };

  const state = {
    health: null,
    status: null,
    bearerToken: readStoredToken(),
    tokenPersistencePending: false,
    authenticationGeneration: 0,
    authenticationRefreshPending: false,
    refreshIntervalMs: readStoredRefreshInterval(),
    chartWindowMs: readStoredChartWindow(),
    chartSamples: [],
    chartSampleTimestamps: new Set(),
    selectedChartTimestamp: null,
    chartSelectionTouched: false,
    chartLayouts: new Map(),
    trafficChartMode: "speed",
    navigationCollapsed: readStoredNavigationCollapsed(),
    refreshTimer: null,
    refreshCycleRunning: false,
    fetching: false,
    peerFetching: false,
    balancerUpdating: false,
    authenticationRequired: false,
    lastReceivedAt: 0,
    lastError: null,
    peerDiagnostics: new Map(),
    selectedPeerSessionKey: "",
    selectedTab: "overview",
    tableSorts: new Map(),
    localNativeDelivery: null,
    trafficSamples: null
  };

  const sortableTableGroups = new Map();
  const overviewPeerGroupNodes = new Map();
  const overviewPathGroupNodes = new Map();

  class HttpError extends Error {
    constructor(status, message, body) {
      super(message);
      this.name = "HttpError";
      this.status = status;
      this.body = body;
    }
  }

  function byId(id) {
    return document.getElementById(id);
  }

  function readStoredToken() {
    try {
      return window.localStorage.getItem(TOKEN_STORAGE_KEY) || "";
    } catch (_error) {
      return "";
    }
  }

  function storeToken(token) {
    try {
      if (token) {
        window.localStorage.setItem(TOKEN_STORAGE_KEY, token);
      } else {
        window.localStorage.removeItem(TOKEN_STORAGE_KEY);
      }
    } catch (_error) {
      // In-memory authentication still works when storage is unavailable.
    }
  }

  function normalizeRefreshInterval(value) {
    if (value === null || value === undefined || value === "") {
      return DEFAULT_REFRESH_INTERVAL_MS;
    }
    const interval = Number(value);
    return REFRESH_INTERVALS_MS.includes(interval) ? interval : DEFAULT_REFRESH_INTERVAL_MS;
  }

  function readStoredRefreshInterval() {
    try {
      return normalizeRefreshInterval(window.sessionStorage.getItem(REFRESH_STORAGE_KEY));
    } catch (_error) {
      return DEFAULT_REFRESH_INTERVAL_MS;
    }
  }

  function storeRefreshInterval(interval) {
    try {
      window.sessionStorage.setItem(REFRESH_STORAGE_KEY, String(interval));
    } catch (_error) {
      // The selected cadence still works for this page when storage is unavailable.
    }
  }

  function normalizeChartWindow(value) {
    if (value === null || value === undefined || value === "") {
      return DEFAULT_CHART_WINDOW_MS;
    }
    const interval = Number(value);
    return CHART_WINDOWS_MS.includes(interval) ? interval : DEFAULT_CHART_WINDOW_MS;
  }

  function readStoredChartWindow() {
    try {
      return normalizeChartWindow(window.sessionStorage.getItem(CHART_WINDOW_STORAGE_KEY));
    } catch (_error) {
      return DEFAULT_CHART_WINDOW_MS;
    }
  }

  function storeChartWindow(interval) {
    try {
      window.sessionStorage.setItem(CHART_WINDOW_STORAGE_KEY, String(interval));
    } catch (_error) {
      // The selected history window still works for this page when storage is unavailable.
    }
  }

  function readStoredNavigationCollapsed() {
    try {
      return window.localStorage.getItem(NAVIGATION_STORAGE_KEY) === "true";
    } catch (_error) {
      return false;
    }
  }

  function storeNavigationCollapsed(collapsed) {
    try {
      window.localStorage.setItem(NAVIGATION_STORAGE_KEY, collapsed ? "true" : "false");
    } catch (_error) {
      // The navigation remains usable for this page when storage is unavailable.
    }
  }

  function renderNavigationState() {
    elements.appShell.classList.toggle("is-sidebar-collapsed", state.navigationCollapsed);
    elements.sidebarToggle.setAttribute("aria-expanded", state.navigationCollapsed ? "false" : "true");
    elements.sidebarToggle.title = state.navigationCollapsed ? "Show navigation" : "Hide navigation";
    window.requestAnimationFrame(drawCharts);
  }

  function toggleNavigation() {
    state.navigationCollapsed = !state.navigationCollapsed;
    storeNavigationCollapsed(state.navigationCollapsed);
    renderNavigationState();
    announce(state.navigationCollapsed ? "Navigation hidden" : "Navigation shown");
  }

  function clearToken() {
    state.bearerToken = "";
    state.tokenPersistencePending = false;
    state.authenticationGeneration += 1;
    state.authenticationRefreshPending = false;
    state.peerDiagnostics.clear();
    state.localNativeDelivery = null;
    state.trafficSamples = null;
    if (state.status) renderSelectedPeerResult();
    storeToken("");
    try {
      window.sessionStorage.removeItem(TOKEN_STORAGE_KEY);
    } catch (_error) {
      // Erasure remains best effort when browser storage is unavailable.
    }
    elements.tokenInput.value = "";
  }

  function createElement(tagName, className, text) {
    const node = document.createElement(tagName);
    if (className) {
      node.className = className;
    }
    if (text !== undefined && text !== null) {
      node.textContent = String(text);
    }
    return node;
  }

  function replaceText(element, value) {
    element.textContent = value === undefined || value === null ? "--" : String(value);
  }

  function appendCell(row, label, content, className, sortValue) {
    const cell = createElement("td", className || "");
    cell.dataset.label = label;
    if (content instanceof Node) {
      cell.append(content);
    } else {
      cell.textContent = content === undefined || content === null ? "--" : String(content);
    }
    row.append(cell);
    // Retain canonical values next to their presentation; never parse units,
    // rounded counts or hexadecimal IDs back out of rendered text for sorting.
    cell.sortValue = arguments.length >= 5 ? sortValue
      : content instanceof Node ? content.textContent : content;
    return cell;
  }

  function appendMetric(list, label, value, title) {
    const description = createElement("dd", "", value);
    if (title) description.title = title;
    list.append(createElement("dt", "", label), description);
  }

  function sortValueMissing(value) {
    return value === undefined || value === null || value === "" || value === "-" ||
      value === "--" || (typeof value === "number" && !Number.isFinite(value));
  }

  function sortableNumeric(value) {
    if (typeof value === "bigint") return { kind: "bigint", value: value };
    if (typeof value === "number") {
      return Number.isFinite(value) ? { kind: "number", value: value } : null;
    }
    if (typeof value !== "string") return null;
    const normalized = value.trim();
    if (/^[+-]?\d+$/.test(normalized)) {
      try {
        return { kind: "bigint", value: BigInt(normalized) };
      } catch (_error) {
        return null;
      }
    }
    if (!/^[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i.test(normalized)) return null;
    const number = Number(normalized);
    return Number.isFinite(number) ? { kind: "number", value: number } : null;
  }

  function compareSortableNumbers(left, right) {
    if (left.kind === "bigint" && right.kind === "bigint") {
      return left.value < right.value ? -1 : left.value > right.value ? 1 : 0;
    }
    const leftNumber = Number(left.value);
    const rightNumber = Number(right.value);
    return leftNumber < rightNumber ? -1 : leftNumber > rightNumber ? 1 : 0;
  }

  function compareTableSortScalars(left, right, direction) {
    const leftMissing = sortValueMissing(left);
    const rightMissing = sortValueMissing(right);
    if (leftMissing || rightMissing) {
      if (leftMissing && rightMissing) return 0;
      return leftMissing ? 1 : -1;
    }

    const leftNumeric = sortableNumeric(left);
    const rightNumeric = sortableNumeric(right);
    const compared = leftNumeric && rightNumeric
      ? compareSortableNumbers(leftNumeric, rightNumeric)
      : NATURAL_SORT_COLLATOR.compare(String(left), String(right));
    return direction === "desc" ? -compared : compared;
  }

  function compareTableSortValues(left, right, direction) {
    const leftValues = Array.isArray(left) ? left : [left];
    const rightValues = Array.isArray(right) ? right : [right];
    const length = Math.max(leftValues.length, rightValues.length);
    for (let index = 0; index < length; index += 1) {
      const compared = compareTableSortScalars(leftValues[index], rightValues[index], direction);
      if (compared !== 0) return compared;
    }
    return 0;
  }

  function sortTableEntries(entries, tableKey, valueForColumn) {
    const selected = state.tableSorts.get(tableKey);
    if (!selected) return entries;
    return entries.slice().sort(function (left, right) {
      const compared = compareTableSortValues(
        valueForColumn(selected.column, left),
        valueForColumn(selected.column, right),
        selected.direction
      );
      return compared || left.defaultIndex - right.defaultIndex;
    });
  }

  function updateTableSortHeaders(tableKey) {
    const group = sortableTableGroups.get(tableKey);
    if (!group) return;
    const selected = state.tableSorts.get(tableKey);
    group.surfaces.forEach(function (surface) {
      surface.headings.forEach(function (heading, index) {
        const column = surface.columns[index];
        const active = Boolean(selected) && selected.column === column;
        const direction = active ? selected.direction : "";
        const button = heading.querySelector(".table-sort-button");
        const arrow = heading.querySelector(".table-sort-arrow");
        if (!button || !arrow) return;
        heading.classList.toggle("is-sorted", active);
        if (active) {
          heading.setAttribute("aria-sort", direction === "asc" ? "ascending" : "descending");
          arrow.textContent = direction === "asc" ? "\u2191" : "\u2193";
          button.setAttribute(
            "aria-label",
            surface.labels[index] + ", sorted " +
              (direction === "asc" ? "ascending; activate for descending" :
                "descending; activate to restore default order")
          );
        } else {
          heading.removeAttribute("aria-sort");
          arrow.textContent = "";
          button.setAttribute("aria-label", "Sort by " + surface.labels[index] + " ascending");
        }
      });
    });
  }

  function cycleTableSort(tableKey, column, label) {
    const current = state.tableSorts.get(tableKey);
    let announcement;
    if (!current || current.column !== column) {
      state.tableSorts.set(tableKey, { column: column, direction: "asc" });
      announcement = label + " sorted ascending";
    } else if (current.direction === "asc") {
      state.tableSorts.set(tableKey, { column: column, direction: "desc" });
      announcement = label + " sorted descending";
    } else {
      state.tableSorts.delete(tableKey);
      announcement = label + " restored to default order";
    }
    updateTableSortHeaders(tableKey);
    const group = sortableTableGroups.get(tableKey);
    if (group && group.render) group.render();
    announce(announcement);
  }

  function bindSortableTable(body, tableKey, columns, render) {
    const table = body ? body.closest("table") : null;
    const headings = table ? Array.from(table.querySelectorAll("thead th")) : [];
    if (headings.length !== columns.length) return;
    table.dataset.sortKey = tableKey;

    const group = sortableTableGroups.get(tableKey) || { surfaces: [], render: render };
    group.render = render;
    const labels = headings.map(function (heading, index) {
      const label = heading.textContent.trim();
      const button = createElement("button", "table-sort-button");
      const arrow = createElement("span", "table-sort-arrow");
      button.type = "button";
      button.dataset.sortColumn = columns[index];
      arrow.setAttribute("aria-hidden", "true");
      button.append(
        createElement("span", "table-sort-label", label),
        arrow
      );
      button.addEventListener("click", function () {
        cycleTableSort(tableKey, columns[index], label);
        if (!button.isConnected) {
          const replacement = sortableTableGroups.get(tableKey);
          if (replacement && replacement.surfaces[0]) {
            replacement.surfaces[0].headings[index].querySelector("button").focus();
          }
        }
      });
      heading.replaceChildren(button);
      return label;
    });
    group.surfaces.push({ table: table, headings: headings, columns: columns, labels: labels });
    sortableTableGroups.set(tableKey, group);
    updateTableSortHeaders(tableKey);
  }

  function unbindSortableTable(tableKey, table) {
    const group = sortableTableGroups.get(tableKey);
    if (!group) return;
    group.surfaces = group.surfaces.filter(function (surface) { return surface.table !== table; });
    if (group.surfaces.length === 0) sortableTableGroups.delete(tableKey);
  }

  function sortRenderedTable(body, tableKey) {
    if (!state.tableSorts.has(tableKey)) return;
    const rows = Array.from(body.children).map(function (row, defaultIndex) {
      return { row: row, defaultIndex: defaultIndex };
    });
    const sorted = sortTableEntries(rows, tableKey, function (column, entry) {
      return entry.row.children[column].sortValue;
    });
    body.replaceChildren();
    sorted.forEach(function (entry) { body.append(entry.row); });
  }

  function bindDataTable(body, tableKey, render) {
    const table = body.closest("table");
    const columns = Array.from(table.querySelectorAll("thead th"), function (_heading, index) { return index; });
    bindSortableTable(body, tableKey, columns, render);
  }

  function asArray(value) {
    return Array.isArray(value) ? value : [];
  }

  function asObject(value) {
    return value && typeof value === "object" && !Array.isArray(value) ? value : {};
  }

  function finiteNumber(value, fallback) {
    const number = Number(value);
    return Number.isFinite(number) ? number : (fallback === undefined ? 0 : fallback);
  }

  function unsignedBigInt(value) {
    const normalized = String(value === undefined || value === null ? "0" : value);
    if (!/^\d+$/.test(normalized)) {
      return 0n;
    }
    try {
      return BigInt(normalized);
    } catch (_error) {
      return 0n;
    }
  }

  function unsignedDecimal(value) {
    return unsignedBigInt(value).toString();
  }

  function formatBigQuantity(value, units, base) {
    const amount = unsignedBigInt(value);
    const radix = BigInt(base);
    let divisor = 1n;
    let unitIndex = 0;
    while (unitIndex < units.length - 1 && amount >= divisor * radix) {
      divisor *= radix;
      unitIndex += 1;
    }
    if (unitIndex === 0) {
      return amount.toLocaleString() + " " + units[unitIndex];
    }
    const tenths = (amount * 10n + divisor / 2n) / divisor;
    const whole = tenths / 10n;
    const fraction = tenths % 10n;
    const valueText = fraction === 0n ? whole.toString() : whole.toString() + "." + fraction.toString();
    return valueText + " " + units[unitIndex];
  }

  function formatBytes(value) {
    return formatBigQuantity(value, ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"], 1024);
  }

  function formatCount(value) {
    return formatBigQuantity(value, ["", "K", "M", "B", "T", "Q"], 1000).trim();
  }

  function shortRevision(value) {
    const revision = formatIdentifier(value);
    if (revision === "--" || revision.length <= 20) return revision;
    if (revision.startsWith("sha256:")) return revision.slice(0, 19) + "…";
    return revision.slice(0, 19) + "…";
  }

  function summarizeFlowIo(flows) {
    return asArray(flows).reduce(function (summary, flowValue) {
      const io = asObject(asObject(flowValue).io);
      summary.toPeer += unsignedBigInt(io.to_peer_bytes);
      summary.fromPeer += unsignedBigInt(io.from_peer_bytes);
      summary.toPeerPackets += unsignedBigInt(io.to_peer_packets);
      summary.fromPeerPackets += unsignedBigInt(io.from_peer_packets);
      summary.count += 1;
      return summary;
    }, { count: 0, toPeer: 0n, fromPeer: 0n, toPeerPackets: 0n, fromPeerPackets: 0n });
  }

  function trafficCounter(value) {
    return typeof value === "string" && /^\d+$/.test(value) ? BigInt(value) : null;
  }

  function flowTrafficKey(flow) {
    return JSON.stringify([flow.flow_kind, flow.session_id || null, flow.flow_id]);
  }

  function ingestTrafficSamples(status) {
    const previous = state.trafficSamples;
    const uptime = status.uptime_ms;
    const sameRuntime = previous && previous.startedAt === status.started_unix_ms;
    // A cached response does not create a new interval or renew speed freshness.
    if (sameRuntime && uptime === previous.uptime) return;
    const elapsedMs = sameRuntime && Number.isFinite(uptime) && uptime > previous.uptime
      ? uptime - previous.uptime : null;
    const counters = new Map();
    const rates = new Map();
    function collect(key, ioValue) {
      const io = asObject(ioValue);
      const values = [trafficCounter(io.to_peer_bytes), trafficCounter(io.from_peer_bytes)];
      const before = elapsedMs && previous.counters.get(key);
      counters.set(key, values);
      rates.set(key, values.map(function (value, direction) {
        const old = before && before[direction];
        return value !== null && typeof old === "bigint" && value >= old
          ? Number(value - old) * 8000 / elapsedMs : null;
      }));
    }
    ["reliable", "datagram"].forEach(function (kind) {
      collect("kind:" + kind, asObject(asObject(status.traffic)[kind]).io);
    });
    asArray(status.flows).forEach(function (flow) { collect(flowTrafficKey(flow), flow.io); });
    // Replacement also prunes retired flows and clears baselines after restart.
    state.trafficSamples = {
      startedAt: status.started_unix_ms, uptime: uptime, elapsedMs: elapsedMs,
      observedAt: performance.now(), counters: counters, rates: rates
    };
  }

  function flowTrafficRates(flows) {
    const samples = state.trafficSamples;
    const rates = [null, null];
    const coverage = [0, 0];
    flows.forEach(function (flow) {
      const reading = samples && samples.rates.get(flowTrafficKey(flow));
      if (!reading) return;
      reading.forEach(function (value, direction) {
        if (value === null) return;
        rates[direction] = (rates[direction] || 0) + value;
        coverage[direction] += 1;
      });
    });
    if (flows.length === 0 && samples && samples.elapsedMs !== null) return { rates: [0, 0], coverage: coverage };
    return { rates: rates, coverage: coverage };
  }

  function directionalTrafficCell(bytes, packets) {
    const content = createElement("div");
    content.append(createElement("span", "cell-primary", formatBytes(bytes)));
    content.append(createElement("span", "cell-secondary", formatCount(packets) + " pkt"));
    return content;
  }

  function appendTrafficCells(row, summary, rates, coverage, flowCount, aggregate) {
    const samples = state.trafficSamples;
    const hidden = aggregate && unsignedBigInt(asObject(state.status.diagnostics).active_flow_detail_overflow) > 0n;
    const scope = aggregate ? "Currently visible active flows only; not lifetime service traffic" : "Application payload counters";
    ["↑", "↓"].forEach(function (arrow, direction) {
      const bytes = direction === 0 ? summary.toPeer : summary.fromPeer;
      const packets = direction === 0 ? summary.toPeerPackets : summary.fromPeerPackets;
      const traffic = appendCell(row, "Traffic " + arrow, directionalTrafficCell(bytes, packets), "", [bytes, packets]);
      traffic.title = scope + (hidden ? "; flow detail is incomplete" : "");
      const partial = hidden || (coverage && coverage[direction] < flowCount);
      const cell = appendCell(row, "Speed " + arrow, "", "", rates[direction]);
      cell.dataset.trafficSpeed = "";
      cell.trafficRate = { value: rates[direction], partial: partial };
      updateTrafficSpeedCell(cell);
      cell.title = scope + "\nByte delta over " + (samples && samples.elapsedMs !== null ? formatDuration(samples.elapsedMs) : "an unavailable interval") +
        "; first or reset samples stay unknown. ~ = stale; * = partial coverage" +
        (coverage ? "\nMatched flows: " + coverage[direction] + "/" + flowCount : "");
    });
  }

  function updateTrafficSpeedCell(cell) {
    const samples = state.trafficSamples;
    const stale = samples && (performance.now() - samples.observedAt >= staleAfterMs() || samples.elapsedMs > staleAfterMs());
    cell.textContent = formatDiagnosticMetric(samples ? cell.trafficRate.value : null, formatByteSpeed, stale, cell.trafficRate.partial);
  }

  function appendFlowTrafficCells(row, flows, aggregate) {
    const rates = flowTrafficRates(flows);
    appendTrafficCells(row, summarizeFlowIo(flows), rates.rates, rates.coverage, flows.length, aggregate);
  }

  function formatBitRate(value) {
    const rate = Math.max(0, finiteNumber(value));
    const units = ["bps", "Kbps", "Mbps", "Gbps", "Tbps", "Pbps"];
    let scaled = rate;
    let index = 0;
    while (scaled >= 1000 && index < units.length - 1) {
      scaled /= 1000;
      index += 1;
    }
    const precision = scaled >= 100 ? 0 : scaled >= 10 ? 1 : 2;
    let numberText = scaled.toFixed(precision);
    if (numberText.includes(".")) {
      numberText = numberText.replace(/0+$/, "").replace(/\.$/, "");
    }
    return numberText + " " + units[index];
  }

  function formatByteSpeed(value) {
    const bytesPerSecond = Math.max(0, finiteNumber(value)) / 8;
    const units = ["B/s", "KB/s", "MB/s", "GB/s", "TB/s", "PB/s"];
    let scaled = bytesPerSecond;
    let index = 0;
    while (scaled >= 1000 && index < units.length - 1) {
      scaled /= 1000;
      index += 1;
    }
    return (index === 0 ? Math.round(scaled).toString() : scaled.toFixed(2)) + " " + units[index];
  }

  function formatChartSpeed(value) {
    const bytesPerSecond = Math.max(0, finiteNumber(value)) / 8;
    if (bytesPerSecond >= 1e12) return (bytesPerSecond / 1e12).toFixed(bytesPerSecond >= 1e13 ? 0 : 1) + " TB/s";
    if (bytesPerSecond >= 1e9) return (bytesPerSecond / 1e9).toFixed(bytesPerSecond >= 1e10 ? 0 : 1) + " GB/s";
    if (bytesPerSecond >= 1e6) return (bytesPerSecond / 1e6).toFixed(bytesPerSecond >= 1e7 ? 0 : 1) + " MB/s";
    if (bytesPerSecond >= 1e3) return (bytesPerSecond / 1e3).toFixed(bytesPerSecond >= 1e4 ? 0 : 1) + " KB/s";
    return Math.round(bytesPerSecond) + " B/s";
  }

  function formatChartBytes(value) {
    const bytes = Math.max(0, finiteNumber(value));
    const units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let scaled = bytes;
    let index = 0;
    while (scaled >= 1024 && index < units.length - 1) {
      scaled /= 1024;
      index += 1;
    }
    if (index === 0) return Math.round(scaled) + " B";
    return scaled.toFixed(scaled >= 100 ? 0 : scaled >= 10 ? 1 : 2) + " " + units[index];
  }

  function formatDuration(milliseconds) {
    const value = Math.max(0, finiteNumber(milliseconds));
    if (value < 1000) return Math.round(value) + " ms";
    if (value < 60000) return (value / 1000).toFixed(value < 10000 ? 1 : 0) + " s";
    if (value < 3600000) return Math.floor(value / 60000) + "m " + Math.floor((value % 60000) / 1000) + "s";
    if (value < 86400000) return Math.floor(value / 3600000) + "h " + Math.floor((value % 3600000) / 60000) + "m";
    return Math.floor(value / 86400000) + "d " + Math.floor((value % 86400000) / 3600000) + "h";
  }

  function formatRelative(timestamp) {
    const elapsed = Date.now() - finiteNumber(timestamp);
    if (!timestamp || elapsed < 0) return "just now";
    if (elapsed < 1500) return "just now";
    if (elapsed < 60000) return Math.floor(elapsed / 1000) + "s ago";
    if (elapsed < 3600000) return Math.floor(elapsed / 60000) + "m ago";
    if (elapsed < 86400000) return Math.floor(elapsed / 3600000) + "h ago";
    return Math.floor(elapsed / 86400000) + "d ago";
  }

  function formatResidenceRelative(milliseconds) {
    const elapsed = Math.max(0, finiteNumber(milliseconds));
    if (elapsed < 1500) return "just now";
    if (elapsed < 60000) return Math.floor(elapsed / 1000) + "s ago";
    if (elapsed < 3600000) return Math.floor(elapsed / 60000) + "m ago";
    if (elapsed < 86400000) return Math.floor(elapsed / 3600000) + "h ago";
    return Math.floor(elapsed / 86400000) + "d ago";
  }

  function formatWallTime(timestamp) {
    const date = new Date(finiteNumber(timestamp));
    if (Number.isNaN(date.getTime())) return "--";
    return new Intl.DateTimeFormat(undefined, {
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit"
    }).format(date);
  }

  function formatChartTimestamp(timestamp) {
    const date = new Date(finiteNumber(timestamp));
    if (Number.isNaN(date.getTime())) return "--";
    return new Intl.DateTimeFormat(undefined, {
      year: "numeric",
      month: "short",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      fractionalSecondDigits: 3,
      timeZoneName: "short"
    }).format(date);
  }

  function formatRtt(milliseconds) {
    const value = finiteNumber(milliseconds);
    if (value <= 0) return "--";
    return (value < 10 ? value.toFixed(2) : value < 100 ? value.toFixed(1) : Math.round(value).toString()) + " ms";
  }

  function formatObservedLatency(milliseconds) {
    const value = Math.max(0, finiteNumber(milliseconds));
    return (value < 10 ? value.toFixed(2) : value < 100 ? value.toFixed(1) : Math.round(value).toString()) + " ms";
  }

  function formatRttMicros(microseconds) {
    const value = finiteNumber(microseconds);
    return value > 0 ? formatRtt(value / 1000) : "--";
  }

  function formatObservedLatencyMicros(microseconds) {
    return formatObservedLatency(Math.max(0, finiteNumber(microseconds)) / 1000);
  }

  function formatPpm(value) {
    const ppm = Math.max(0, finiteNumber(value));
    if (ppm === 0) return "0%";
    const percent = ppm / 10000;
    if (percent < 0.001) return "<0.001%";
    return (percent < 0.1 ? percent.toFixed(3) : percent < 10 ? percent.toFixed(2) : percent.toFixed(1)) + "%";
  }

  function metricAvailable(value) {
    return value !== undefined && value !== null;
  }

  function formatOptionalMetric(value, formatter, stale) {
    if (!metricAvailable(value)) return "-";
    const formatted = formatter(value);
    return stale ? "~" + formatted : formatted;
  }

  function formatDiagnosticMetric(value, formatter, stale, approximate) {
    const formatted = formatOptionalMetric(value, formatter, stale);
    return formatted === "-" ? formatted : formatted + (approximate ? "*" : "");
  }

  function formatOptionalFlag(value) {
    if (!metricAvailable(value)) return "-";
    return value ? "yes" : "no";
  }

  function formatOptionalBit(value) {
    if (!metricAvailable(value)) return "-";
    return value ? "1" : "0";
  }

  function statusResidenceMs() {
    return state.lastReceivedAt > 0 ? Math.max(0, Date.now() - state.lastReceivedAt) : 0;
  }

  function effectivePathMetricAgeMs(path) {
    if (!metricAvailable(path.last_delivery_age_ms)) return null;
    return Math.max(0, finiteNumber(path.last_delivery_age_ms)) + statusResidenceMs();
  }

  function effectivePathPacingAgeMs(path) {
    if (!metricAvailable(path.pacing_age_ms)) return null;
    return Math.max(0, finiteNumber(path.pacing_age_ms)) + statusResidenceMs();
  }

  function effectivePathLossAgeMs(path) {
    if (!metricAvailable(path.loss_age_ms)) return null;
    return Math.max(0, finiteNumber(path.loss_age_ms)) + statusResidenceMs();
  }

  function effectivePathEcnAgeMs(path) {
    if (!metricAvailable(path.ecn_age_ms)) return null;
    return Math.max(0, finiteNumber(path.ecn_age_ms)) + statusResidenceMs();
  }

  function peerResultResidenceMs(result) {
    const peer = result && state.peerDiagnostics.get(peerSessionKey(result));
    const observation = peer && [peer.snapshot, peer.attempt].find(function (entry) {
      return entry && entry.result === result;
    });
    if (observation) {
      return observation.residenceAtReceipt + Math.max(0, Date.now() - observation.observedAt);
    }
    const generatedAt = finiteNumber(asObject(state.status).generated_unix_ms);
    const receivedAt = finiteNumber(asObject(result).received_unix_ms);
    const residenceAtSnapshot = generatedAt > 0 && receivedAt > 0
      ? Math.max(0, generatedAt - receivedAt) : 0;
    return residenceAtSnapshot + statusResidenceMs();
  }

  function effectivePeerMetricAgeMs(path, result) {
    if (!metricAvailable(path.metric_age_us)) return null;
    return Math.max(0, finiteNumber(path.metric_age_us) / 1000) +
      peerResultResidenceMs(result);
  }

  function effectivePeerLossAgeMs(path, result) {
    if (!metricAvailable(path.loss_age_ms)) return null;
    return Math.max(0, finiteNumber(path.loss_age_ms)) + peerResultResidenceMs(result);
  }

  function effectivePeerEcnAgeMs(path, result) {
    if (!metricAvailable(path.ecn_age_ms)) return null;
    return Math.max(0, finiteNumber(path.ecn_age_ms)) + peerResultResidenceMs(result);
  }

  function metricIsStale(ageMs, horizonMs) {
    return metricAvailable(ageMs) && metricAvailable(horizonMs) &&
      finiteNumber(ageMs) >= finiteNumber(horizonMs);
  }

  function deliveryRateIsStale(path, ageMs, snapshotStale) {
    // Approximate history without both clocks cannot attest to a current rate.
    return snapshotStale || metricIsStale(ageMs, path.freshness_horizon_ms) ||
      (path.delivery_rate_approximate === true &&
        (!metricAvailable(ageMs) || !metricAvailable(path.freshness_horizon_ms)));
  }

  function qualityGroupKey(path, result) {
    return [
      result ? result.service : path.service,
      result ? result.service_index : path.service_index,
      result ? result.service_name : path.service_name,
      result ? result.session_id : path.session_id,
      path.native_delivery ? path.native_delivery.direction : path.direction
    ].map(function (value) { return String(value === undefined || value === null ? "" : value); })
      .join("\u001f");
  }

  function nativeDeliveryKey(path, result) {
    return [qualityGroupKey(path, result), path.underlay, path.path_id, path.path_instance_id].join("\u001f");
  }

  function sampleNativeDelivery(paths, result, previous, observedAt) {
    const current = new Map();
    paths.forEach(function (pathValue) {
      const path = asObject(pathValue);
      const key = nativeDeliveryKey(path, result);
      const old = previous.get(key);
      const sample = path.native_delivery;
      if (!sample) {
        // An unobserved counter is not a reset or zero progress. Keep its
        // original age and baseline while this exact path remains present.
        if (old) current.set(key, old);
        return;
      }
      const bytes = BigInt(sample.acked_bytes);
      const at = BigInt(sample.sampled_at_us);
      const sameEpoch = old && old.epoch === sample.epoch && old.direction === sample.direction;
      let point;
      if (sameEpoch && at === old.at && bytes === old.bytes) {
        point = old; // Repeated observations cannot create an interval or renew its age.
      } else {
        const continuous = sameEpoch && at > old.at && bytes >= old.bytes;
        const delta = continuous ? bytes - old.bytes : null;
        const elapsedMs = continuous ? Number(at - old.at) / 1000 : null;
        point = {
          epoch: sample.epoch, direction: sample.direction, bytes: bytes, at: at,
          delta: delta, elapsedMs: elapsedMs, observedAt: observedAt,
          rate: continuous ? Number(delta) * 8000 / elapsedMs : null
        };
      }
      current.set(key, point);
    });
    return current;
  }

  function ingestLocalNativeDelivery(status) {
    const previous = state.localNativeDelivery;
    const continuous = previous && previous.startedAt === status.started_unix_ms &&
      !(status.uptime_ms < previous.uptime);
    const paths = asArray(status.paths);
    state.localNativeDelivery = {
      startedAt: status.started_unix_ms, uptime: status.uptime_ms, paths: paths,
      points: sampleNativeDelivery(paths, null, continuous ? previous.points : new Map(), state.lastReceivedAt)
    };
  }

  function pathQualities(paths, result) {
    const now = Date.now();
    let current;
    let inventory = paths;
    if (result) {
      const peer = state.peerDiagnostics.get(peerSessionKey(result));
      // Peer measurements belong to accepted observations, never to a table render.
      current = peer && peer.snapshot && peer.snapshot.result === result
        ? peer.snapshot.points : new Map();
    } else {
      // All local views consume one accepted status observation. Filtering,
      // sorting and the age clock cannot discard or resample its intervals.
      const observation = state.localNativeDelivery;
      current = observation ? observation.points : new Map();
      if (observation) inventory = observation.paths;
    }
    const snapshotStale = (result ? peerResultResidenceMs(result) : statusResidenceMs()) >= staleAfterMs();
    const qualities = inventory.map(function (pathValue) {
      const path = asObject(pathValue);
      const group = qualityGroupKey(path, result);
      const sample = path.native_delivery;
      const point = current.get(nativeDeliveryKey(path, result)) || null;
      const approximateRate = path.delivery_rate_approximate === true;
      const rate = point ? point.rate : (
        approximateRate && metricAvailable(path.delivery_rate_bps)
          ? finiteNumber(path.delivery_rate_bps)
          : null
      );
      const stale = snapshotStale || Boolean(point &&
        (now - point.observedAt >= staleAfterMs() || point.elapsedMs > staleAfterMs()));
      let rateFresh = rate !== null && !stale;
      let rateStale = stale;
      if (rate !== null && !point && approximateRate) {
        const metricAgeMs = result
          ? effectivePeerMetricAgeMs(path, result)
          : effectivePathMetricAgeMs(path);
        rateFresh = !deliveryRateIsStale(path, metricAgeMs, snapshotStale);
        rateStale = !rateFresh;
      }
      return {
        group: group, rate: rate,
        rateFresh: rateFresh,
        delta: point ? point.delta : null,
        elapsedMs: point ? point.elapsedMs : null,
        direction: sample ? sample.direction : path.direction,
        approximate: approximateRate || path.quality_approximate === true,
        stale: rateStale,
        // Serialization only. RTT/2 is not one-way delay on asymmetric paths.
        etaMs: rate > 0 ? QUALITY_PAYLOAD_BYTES * 8 / rate * 1000 : null,
        sharePpm: null, shareApproximate: approximateRate, peers: 0,
        coverageFresh: 0, coverageTotal: 0
      };
    });
    const groups = new Map();
    qualities.forEach(function (quality) {
      const group = groups.get(quality.group) || { totalRate: 0, freshCount: 0, totalCount: 0 };
      group.totalCount += 1;
      if (quality.rateFresh && quality.rate !== null) {
        group.totalRate += quality.rate;
        group.freshCount += 1;
      }
      groups.set(quality.group, group);
    });
    qualities.forEach(function (quality) {
      const group = groups.get(quality.group);
      if (!group) return;
      quality.coverageFresh = group.freshCount;
      quality.coverageTotal = group.totalCount;
      quality.peers = group.freshCount;
      quality.shareApproximate = quality.shareApproximate ||
        group.freshCount > 1 || group.freshCount < group.totalCount;
      if (!quality.rateFresh || quality.rate === null || group.totalRate === 0) return;
      // Normalize by the native sampling interval. Comparing a one-second
      // byte delta to a three-second delta would invent an allocation bias.
      quality.sharePpm = quality.rate * 1000000 / group.totalRate;
    });
    const byPath = new Map(inventory.map(function (path, index) {
      return [nativeDeliveryKey(path, result), qualities[index]];
    }));
    return paths.map(function (path) { return byPath.get(nativeDeliveryKey(path, result)); });
  }

  function nativeRateCell(path, quality, rateStale, pacingStale) {
    const cell = createElement("div");
    const arrow = quality.direction === "server_to_client" ? "↓ " : "↑ ";
    cell.append(createElement("span", "cell-primary",
      arrow + formatDiagnosticMetric(quality.rate, formatBitRate, quality.stale, quality.approximate)));
    cell.append(createElement("span", "cell-secondary", "E " + formatDiagnosticMetric(
      path.delivery_rate_observed === true || path.delivery_rate_approximate === true
        ? path.delivery_rate_bps
        : null,
      formatBitRate,
      rateStale,
      path.delivery_rate_approximate === true
    )));
    cell.append(createElement("span", "cell-secondary", "P " + formatDiagnosticMetric(
      path.pacing_rate_bps, formatBitRate, pacingStale, path.pacing_rate_approximate === true)));
    cell.title = [
      "Transport ACK rate / E: retained estimate / P: pacing",
      "Delivery direction: " + directionLabel(quality.direction),
      "Estimate direction: " + directionLabel(path.direction),
      "Estimate source: " + (path.delivery_rate_source ? titleCase(path.delivery_rate_source) : "-"),
      "Estimate scope: " + (path.delivery_rate_scope ? titleCase(path.delivery_rate_scope) : "-"),
      "ACK interval: " + formatOptionalMetric(quality.elapsedMs, formatDuration, false),
      "Native ACK bytes include carrier framing, not unique application payload",
      "TCP ACKs may end at an intermediate proxy, not the remote MPP peer",
      "An estimate or pacing setting is not measured current throughput"
    ].join("\n");
    return cell;
  }

  function formatQualitySerialization(quality) {
    return formatDiagnosticMetric(quality.etaMs, function (ms) {
      return ms < 1000 ? formatRtt(ms) : formatDuration(ms);
    }, quality.stale, quality.approximate);
  }

  function nativeQualityCell(path, quality) {
    const cell = createElement("div");
    cell.append(createElement("span", "cell-primary",
      formatDiagnosticMetric(
        quality.sharePpm,
        formatPpm,
        quality.stale,
        quality.shareApproximate || quality.approximate || path.quality_approximate === true
      )));
    cell.append(createElement("span", "cell-secondary",
      formatOptionalMetric(quality.delta === null ? null : quality.delta.toString(), formatBytes, quality.stale) +
      " / " + formatOptionalMetric(quality.elapsedMs, formatDuration, quality.stale)));
    const serialization = formatQualitySerialization(quality);
    cell.append(createElement("span", "cell-secondary", serialization === "-" ? "-" : "64K / " + serialization));
    cell.title = [
      "Transport ACK-rate share / bytes and interval / 64 KiB serialization",
      "Share among fresh observed paths, measured as transport ACK rate",
      "Not path capacity, scheduler allocation, application share, or end-to-end completion time",
      "Fresh rate coverage: " + formatCount(quality.coverageFresh) + "/" + formatCount(quality.coverageTotal) + " paths",
      "Counter direction: " + directionLabel(quality.direction),
      "Fresh rates normalize over the fresh subset; stale or missing observations are excluded, not treated as zero",
      "A fresh zero-rate sample is observed zero; an empty or zero-rate denominator has undefined share",
      "A * on serialization marks an approximate fallback rate; ~ marks a stale input rate",
      "Serialization excludes setup, propagation, queueing and application delivery"
    ].join("\n");
    return cell;
  }

  function lossCellTitle(path, lossStale, ecnStale) {
    const source = String(path.loss_source || "");
    let meaning;
    if (path.underlay === "tcp" && source === "tcp_info_bytes_retrans") {
      meaning = "Approx. Windows TCP: retransmitted bytes / sent bytes over the latest counter interval";
    } else if (path.underlay === "tcp" && source === "native_carrier") {
      meaning = "Linux TCP: retransmitted / sent data segments accumulated since tracking began";
    } else if (path.underlay === "tcp") {
      meaning = "TCP retransmission ratio; units and interval depend on the reporting platform";
    } else if (path.underlay === "udp") {
      meaning = "QUIC: cumulative bytes declared lost / bytes sent";
    } else {
      meaning = "Transport loss ratio; units and interval depend on the carrier and source";
    }
    return [
      meaning + "; not a physical packet-loss probability or end-to-end MPP failure rate",
      "Loss: " + (path.loss_source ? titleCase(path.loss_source) : "-") +
        " (" + (lossStale ? "stale" : "current") + "); ECN: " +
        (path.ecn_source ? titleCase(path.ecn_source) : "-") +
        " (" + (ecnStale ? "stale" : "current") + ")"
    ].join("\n");
  }

  // Only an explicitly scoped exchange supplies MPP link timing. Peer-result
  // samples are locally measured and frozen with the exact diagnostic request.
  function peerRoundTripEvidence(path, residenceMs) {
    const sample = asObject(path.peer_round_trip);
    const value = sample.rtt_ms;
    const age = sample.sample_age_ms;
    const supportedSource = sample.source === "readiness_exchange" || sample.source === "path_proof" || sample.source === "heartbeat";
    if (!supportedSource || typeof value !== "number" || !Number.isFinite(value) || value <= 0 ||
        typeof age !== "number" || !Number.isFinite(age) || age < 0) return null;
    return { rttMs: value, ageMs: age + Math.max(0, finiteNumber(residenceMs)), source: sample.source };
  }

  function pathRoundTripReading(path, residenceMs) {
    return peerRoundTripEvidence(path, residenceMs);
  }

  function reportedRoundTripSource(path, remote) {
    if (remote) return "peer_advisory";
    // Local status can include a peer hint before the server has local metrics.
    // Neither that hint nor a configured prior is a local timing observation.
    return ["native_carrier", "mpp_feedback", "local_sender"].includes(path.latency_source)
      ? path.latency_source : null;
  }

  function reportedRoundTripReading(path, remote) {
    const source = reportedRoundTripSource(path, remote);
    if (!source) return null;
    const value = remote ? path.srtt_us : path.srtt_ms;
    if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) return null;
    return { rttMs: remote ? value / 1000 : value, ageMs: null, source: source,
      scope: source === "native_carrier" ? "transport" : "reported" };
  }

  function pathRoundTripCell(path, snapshotStale, residenceMs, remote) {
    // Same three numeric slots on both tables: MPP RTT, then carrier RTT / RTT
    // variation. Missing observations never hide another available reading.
    const cell = createElement("div");
    const reading = pathRoundTripReading(path, residenceMs);
    const reported = reportedRoundTripReading(path, remote);
    const reportedValue = formatOptionalMetric(reported ? reported.rttMs : null, formatRtt, snapshotStale);
    const variation = reportedRoundTripSource(path, remote)
      ? (remote ? path.rttvar_us : path.jitter_ms) : null;
    const variationValue = formatOptionalMetric(
      typeof variation === "number" && Number.isFinite(variation) && variation >= 0 ? variation : null,
      remote ? formatObservedLatencyMicros : formatObservedLatency, snapshotStale);
    cell.append(createElement("span", "cell-primary",
      formatOptionalMetric(reading ? reading.rttMs : null, formatRtt, snapshotStale)));
    cell.append(createElement("span", "cell-secondary", reportedValue + " / " + variationValue));
    const details = reading ? [
      "MPP link round trip (" + titleCase(reading.source) + ")",
      "Measured at this endpoint on the same authenticated carrier",
      "Measured " + formatDuration(reading.ageMs) + " ago",
      "Includes protocol processing and queues; not application target latency",
      "MPP sample age is independent of native traffic counters"
    ] : ["No MPP link RTT measurement available"];
    details.push(
      "Reported source: " + titleCase(path.latency_source || "unknown"),
      "Reported RTT: " + reportedValue,
      remote ? "Remote carrier/model reading; not a separately timed MPP exchange" : "Local carrier/model reading; peer reports and configured priors are excluded",
      "Native TCP timing reaches the TCP peer, which may be an intermediate proxy",
      "Second line: carrier/model RTT / RTT variation",
      "RTT variation: " + variationValue,
      "This variation belongs to the carrier/model RTT, not the MPP link sample",
      "RTT variation is not packet jitter"
    );
    if (snapshotStale) details.push("Stale snapshot");
    cell.title = details.join("\n");
    return cell;
  }

  function localPathSortValue(column, entry) {
    const path = entry.path;
    const quality = entry.quality;
    switch (column) {
      case "state":
        return pathEffectiveState(path);
      case "path":
        return [path.path, path.endpoint, path.active_port, path.path_id, path.path_instance_id];
      case "service":
        return [path.service_name, path.service, path.service_index, path.session_id];
      case "carrier":
        return [path.underlay, path.tcp_carrier_ordinal, path.max_tcp_carriers];
      case "use":
        return [
          path.usage,
          path.usage_direction,
          asObject(path.policy).backup,
          asObject(path.policy).expensive,
          asObject(path.policy).control_only
        ];
      case "latency": {
        const reading = pathRoundTripReading(path, 0, false);
        return reading ? reading.rttMs : null;
      }
      case "rate":
        return [quality.rate, path.delivery_rate_bps, path.pacing_rate_bps];
      case "loss":
        return [path.loss_ppm, path.ecn_ppm];
      case "quality":
        return [quality.sharePpm, quality.etaMs];
      case "flight":
        return [
          path.queue_bytes,
          path.bytes_in_flight,
          path.data_level_bytes_in_flight,
          path.inflight_limit_bytes
        ];
      case "evidence":
        return [
          path.confidence_ppm,
          path.delivery_samples,
          path.data_sample_bytes,
          effectivePathMetricAgeMs(path)
        ];
      case "flows":
        return [path.active_flows, path.active_latency_sensitive_flows];
      default:
        return null;
    }
  }

  function peerPathSortValue(column, entry) {
    const path = entry.path;
    const quality = entry.quality;
    switch (column) {
      case "state":
        return path.state;
      case "path":
        return [path.path, path.endpoint, path.active_port, path.path_id, path.metric_epoch];
      case "carrier":
        return path.underlay;
      case "use":
        return [path.usage, path.usage_direction];
      case "latency": {
        const reading = pathRoundTripReading(path, 0, true);
        return reading ? reading.rttMs : null;
      }
      case "rate":
        return [quality.rate, path.delivery_rate_bps, path.pacing_rate_bps];
      case "loss":
        return [path.loss_ppm, path.ecn_ppm];
      case "quality":
        return [quality.sharePpm, quality.etaMs];
      case "flight":
        return [path.queue_bytes, path.bytes_in_flight, path.inflight_limit_bytes];
      case "evidence":
        return [
          path.confidence_ppm,
          path.data_sample_count,
          path.data_sample_bytes,
          effectivePeerMetricAgeMs(path, entry.result)
        ];
      default:
        return null;
    }
  }

  function sortedPathEntries(paths, result, tableKey, valueForColumn) {
    const qualities = pathQualities(paths, result);
    const entries = paths.map(function (pathValue, index) {
      return {
        path: asObject(pathValue),
        quality: qualities[index],
        result: result,
        defaultIndex: index
      };
    });
    return sortTableEntries(entries, tableKey, valueForColumn);
  }

  function formatIdentifier(value) {
    const stringValue = String(value === undefined || value === null || value === "" ? "--" : value);
    return stringValue;
  }

  function formatSessionId(value) {
    const stringValue = formatIdentifier(value);
    if (typeof value !== "string" || !/^(0|[1-9][0-9]*)$/.test(value)) return stringValue;
    try {
      const sessionId = BigInt(String(value));
      if (sessionId < 0n || sessionId > 18446744073709551615n) return stringValue;
      return sessionId.toString(16).padStart(16, "0");
    } catch (_error) {
      return stringValue;
    }
  }

  function titleCase(value) {
    return String(value || "unknown")
      .split(/[_-]/)
      .filter(Boolean)
      .map(function (part) { return part.charAt(0).toUpperCase() + part.slice(1); })
      .join(" ");
  }

  function carrierLabel(underlay) {
    return underlay === "udp" ? "QUIC" : underlay === "tcp" ? "TCP" : titleCase(underlay);
  }

  function directionLabel(direction) {
    if (direction === "client_to_server") return "C→S";
    if (direction === "server_to_client") return "S→C";
    return "--";
  }

  function serviceLabel(item) {
    const name = item && item.service_name ? String(item.service_name) : "";
    const service = titleCase(item && item.service ? item.service : "service");
    const index = finiteNumber(item && item.service_index);
    return name || service + " " + index;
  }

  function safeStateClass(value) {
    const stateName = String(value || "unknown").toLowerCase();
    const allowed = [
      "active", "connected", "listening", "available", "connecting",
      "suspect", "draining", "backup", "offline", "failed", "disabled",
      "unavailable"
    ];
    return allowed.includes(stateName) ? stateName : "unknown";
  }

  function stateIndicator(value) {
    const normalized = String(value || "unknown").toLowerCase();
    return createElement(
      "span",
      "state-cell state-cell--" + safeStateClass(normalized),
      titleCase(normalized)
    );
  }

  function badge(text, kind) {
    return createElement("span", "badge badge--" + (kind || "neutral"), text);
  }

  async function requestJson(path, options) {
    const requestOptions = options || {};
    const controller = new AbortController();
    const timeout = window.setTimeout(function () { controller.abort(); }, REQUEST_TIMEOUT_MS);
    const headers = new Headers(requestOptions.headers || {});
    headers.set("Accept", "application/json");
    if (state.bearerToken) {
      headers.set("Authorization", "Bearer " + state.bearerToken);
    }
    try {
      const response = await window.fetch(path, {
        method: requestOptions.method || "GET",
        headers: headers,
        body: requestOptions.body,
        credentials: "omit",
        cache: "no-store",
        signal: controller.signal
      });
      const responseText = await response.text();
      let body = null;
      if (responseText) {
        try {
          body = JSON.parse(responseText);
        } catch (_error) {
          throw new HttpError(response.status, "Management API returned invalid JSON", null);
        }
      }
      if (!response.ok) {
        const message = body && typeof body.error === "string"
          ? body.error
          : "Management API request failed (HTTP " + response.status + ")";
        throw new HttpError(response.status, message, body);
      }
      return body;
    } catch (error) {
      if (error && error.name === "AbortError") {
        throw new Error("Management API request timed out");
      }
      throw error;
    } finally {
      window.clearTimeout(timeout);
    }
  }

  function validateStatus(payload) {
    if (!payload || typeof payload !== "object") {
      throw new Error("Management status response is empty");
    }
    if (payload.schema !== EXPECTED_SCHEMA) {
      throw new Error("Unsupported management schema: " + String(payload.schema || "missing"));
    }
    if (!Array.isArray(payload.flows)) {
      throw new Error("Management status response is missing its flow inventory");
    }
    payload.flows.forEach(function (flowValue) {
      const flow = asObject(flowValue);
      if (
        typeof flow.inbound !== "string" || flow.inbound.length === 0 ||
        (flow.inbound_kind !== "local" && flow.inbound_kind !== "mpp") ||
        typeof flow.source !== "string" || flow.source.length === 0 ||
        (flow.source_kind !== "local_peer" && flow.source_kind !== "mpp_carrier_peer")
      ) {
        throw new Error("Management flow is missing its typed ingress source");
      }
    });
    return payload;
  }

  function validateHealth(payload) {
    if (!payload || typeof payload !== "object" || payload.schema !== "mptunnel.health.v4") {
      throw new Error("Unsupported management health response");
    }
    return payload;
  }

  function refreshBusy() {
    return state.refreshCycleRunning || state.fetching || state.peerFetching || state.balancerUpdating;
  }

  function runPendingAuthenticationRefresh() {
    if (!state.authenticationRefreshPending || !state.bearerToken || refreshBusy()) return;
    state.authenticationRefreshPending = false;
    window.setTimeout(function () { refreshNow("auth"); }, 0);
  }

  function peerRequestSupported() {
    return Boolean(state.status) && Boolean(peerControl().supported) && Boolean(selectedPeerSession());
  }

  function peerSurfaceVisible() {
    return state.selectedTab === "overview" || state.selectedTab === "diagnostics";
  }

  function updateRefreshControls() {
    const busy = refreshBusy();
    elements.refreshButton.disabled = busy;
    if (busy) {
      elements.refreshButton.setAttribute("aria-busy", "true");
    } else {
      elements.refreshButton.removeAttribute("aria-busy");
    }
    elements.peerRequestButton.disabled = busy || !peerRequestSupported();
    elements.peerRequestButton.setAttribute("aria-busy", state.peerFetching ? "true" : "false");
  }

  async function refreshStatus(source) {
    if (state.fetching) return false;
    if (!state.bearerToken) {
      handleUnauthorized("Authentication required");
      return false;
    }
    const authenticationGeneration = state.authenticationGeneration;
    state.fetching = true;
    updateRefreshControls();
    updateConnectionState();
    try {
      const responses = await Promise.all([
        requestJson(STATUS_ENDPOINT),
        requestJson(HEALTH_ENDPOINT)
      ]);
      if (authenticationGeneration !== state.authenticationGeneration) {
        state.authenticationRefreshPending = Boolean(state.bearerToken);
        return false;
      }
      // Accept the paired response before replacing the inventory or any of
      // its measurement owners. A failed health reply keeps the old snapshot.
      const status = validateStatus(responses[0]);
      const health = validateHealth(responses[1]);
      const previousStartedAt = asObject(state.status).started_unix_ms;
      state.status = status;
      mergeChartSamples(asArray(asObject(state.status.traffic).trends));
      state.health = health;
      state.lastReceivedAt = Date.now();
      ingestTrafficSamples(state.status);
      ingestLocalNativeDelivery(state.status);
      reconcilePeerDiagnostics(previousStartedAt);
      state.lastError = null;
      state.authenticationRequired = false;
      if (state.tokenPersistencePending) {
        storeToken(state.bearerToken);
        state.tokenPersistencePending = false;
      }
      state.authenticationRefreshPending = false;
      renderDashboard();
      if (source === "manual" || source === "auth") {
        announce("Runtime status refreshed");
      }
      return true;
    } catch (error) {
      if (authenticationGeneration !== state.authenticationGeneration) {
        state.authenticationRefreshPending = Boolean(state.bearerToken);
        return false;
      }
      state.lastError = error;
      if (error instanceof HttpError && error.status === 401) {
        handleUnauthorized(source === "auth" ? "Token rejected" : "Authentication required");
      } else {
        updateConnectionState();
        if (source === "manual") {
          announce(error && error.message ? error.message : "Status refresh failed");
        }
      }
      return false;
    } finally {
      state.fetching = false;
      updateRefreshControls();
      updateConnectionState();
    }
  }

  async function refreshDashboard(source) {
    if (refreshBusy()) {
      if (source === "auth") state.authenticationRefreshPending = true;
      return;
    }
    state.refreshCycleRunning = true;
    updateRefreshControls();
    try {
      const refreshed = await refreshStatus(source);
      if (refreshed && !state.authenticationRequired && peerSurfaceVisible() && peerRequestSupported()) {
        if (state.selectedTab === "overview") await requestPeerStatuses(source, true);
        else await requestPeerStatus(source, true);
      }
    } finally {
      state.refreshCycleRunning = false;
      updateRefreshControls();
      runPendingAuthenticationRefresh();
    }
  }

  function handleUnauthorized(message) {
    state.authenticationRequired = true;
    clearToken();
    state.lastError = new HttpError(401, message, null);
    updateConnectionState();
    showAuthDialog(message);
  }

  function showAuthDialog(message) {
    elements.authMessage.textContent = message || "Enter the token configured for this endpoint.";
    elements.authError.textContent = "";
    elements.tokenInput.value = "";
    if (!elements.authDialog.open) {
      elements.authDialog.showModal();
    }
    window.setTimeout(function () { elements.tokenInput.focus(); }, 0);
  }

  function closeAuthDialog() {
    elements.tokenInput.value = "";
    elements.authError.textContent = "";
    if (elements.authDialog.open) {
      elements.authDialog.close();
    }
  }

  function announce(message) {
    elements.srStatus.textContent = "";
    window.setTimeout(function () { elements.srStatus.textContent = message; }, 10);
  }

  function setNotice(kind, message, visible) {
    elements.notice.className = "notice notice--" + kind;
    elements.notice.hidden = !visible;
    elements.noticeText.textContent = message;
  }

  function setConnection(kind, label, freshness) {
    elements.connectionDot.className = "status-dot status-dot--" + kind;
    elements.connectionLabel.textContent = label;
    elements.freshnessLabel.textContent = freshness;
  }

  function staleAfterMs() {
    if (state.refreshIntervalMs === 0) return MIN_STALE_AFTER_MS;
    return Math.max(MIN_STALE_AFTER_MS, state.refreshIntervalMs * 2);
  }

  function updateConnectionState() {
    const status = state.status;
    if (state.authenticationRequired) {
      setConnection("error", "Access required", "Status unavailable");
      setNotice("error", "Authentication is required for management status.", true);
      return;
    }
    if (!status) {
      if (state.fetching) {
        setConnection("loading", "Connecting", "Waiting for status");
        setNotice("loading", "Loading runtime status", true);
      } else if (state.lastError) {
        setConnection("offline", "Offline", "No status received");
        setNotice("offline", state.lastError.message || "Management API is unavailable.", true);
      } else {
        setConnection("loading", "Connecting", "Waiting for status");
        setNotice("loading", "Loading runtime status", true);
      }
      return;
    }

    const generatedAt = finiteNumber(status.generated_unix_ms);
    const sampleAge = state.lastReceivedAt > 0 ? statusResidenceMs() : Infinity;
    const freshness = generatedAt > 0
      ? "Updated " + formatResidenceRelative(sampleAge)
      : "Update time unavailable";
    if (state.lastError) {
      setConnection("offline", "Refresh failed", freshness);
      setNotice("offline", "Live refresh failed. Showing the last received runtime sample.", true);
    } else if (sampleAge > staleAfterMs()) {
      setConnection("stale", "Stale", freshness);
      setNotice("stale", "Runtime status is stale. The last received sample remains visible.", true);
    } else if (state.health && !state.health.ready) {
      const blocker = asArray(state.health.readiness_blockers)[0];
      setConnection("error", "Not ready", freshness);
      setNotice(
        "error",
        blocker ? "Runtime is not ready: " + titleCase(blocker) : "Runtime is not ready.",
        true
      );
    } else if (state.health && state.health.degraded) {
      const reason = asArray(state.health.degraded_reasons)[0];
      setConnection("stale", "Degraded", freshness);
      setNotice(
        "stale",
        reason ? "Runtime is degraded: " + titleCase(reason) : "Runtime is serving in a degraded state.",
        true
      );
    } else {
      setConnection("live", "Live", freshness);
      setNotice("loading", "", false);
    }
  }

  function renderDashboard() {
    if (!state.status) return;
    renderHeader();
    renderKpis();
    renderTrafficBreakdown();
    renderServices();
    renderAdmission();
    renderOverviewConnections();
    renderServiceInventories();
    renderOverviewSessions();
    renderOverviewPaths();
    renderOverviewBalancers();
    renderBalancers();
    renderPaths();
    renderSessions();
    renderDiagnostics();
    drawCharts();
    updateConnectionState();
  }

  function renderHeader() {
    const status = state.status;
    replaceText(elements.roleLabel, titleCase(status.role));
    elements.overviewTimestamp.textContent = "Sample " + formatWallTime(status.generated_unix_ms) + " / " + formatResidenceRelative(statusResidenceMs());
    elements.balancersTabCount.textContent = String(asArray(status.balancers).length);
    elements.pathsTabCount.textContent = String(asArray(status.paths).length);
    elements.sessionsTabCount.textContent = String(asArray(status.sessions).length);
  }

  function renderKpis() {
    const summary = asObject(state.status.summary);
    const traffic = asObject(state.status.traffic);
    const total = asObject(traffic.total);
    const rates = asObject(traffic.rates);
    const activePaths = finiteNumber(summary.active_paths);
    const livePathCount = activePaths;

    replaceText(elements.kpiToRate, formatByteSpeed(rates.to_peer_bps));
    replaceText(elements.kpiToTotal, formatBytes(total.to_peer_bytes) + " transferred");
    replaceText(elements.kpiFromRate, formatByteSpeed(rates.from_peer_bps));
    replaceText(elements.kpiFromTotal, formatBytes(total.from_peer_bytes) + " transferred");
    replaceText(elements.kpiActiveFlows, formatCount(summary.active_flows));
    replaceText(
      elements.kpiFlowDetail,
      formatCount(summary.active_reliable_flows) + " reliable / " +
        formatCount(summary.active_datagram_flows) + " datagram"
    );
    replaceText(elements.kpiLivePaths, String(livePathCount) + " / " + String(finiteNumber(summary.path_count)));
    replaceText(
      elements.kpiPathDetail,
      String(finiteNumber(summary.configured_path_count)) + " configured / " +
        String(finiteNumber(summary.suspect_paths)) + " suspect / " +
        String(finiteNumber(summary.failed_paths)) + " failed / " +
        String(finiteNumber(summary.disabled_paths)) + " disabled"
    );
    replaceText(elements.kpiQueue, formatBytes(summary.queue_bytes));
    replaceText(
      elements.kpiFlight,
      formatBytes(summary.bytes_in_flight) + " native / " +
        formatBytes(summary.data_level_bytes_in_flight) + " data in flight"
    );
    const estimatedPaths = asArray(state.status.paths).filter(function (path) {
      return path.delivery_rate_observed === true;
    });
    const estimateSum = estimatedPaths.length ? estimatedPaths.reduce(function (total, path) {
      return total + BigInt(path.delivery_rate_bps);
    }, 0n).toString() : null;
    const estimateStale = statusResidenceMs() >= staleAfterMs() || estimatedPaths.some(function (path) {
      return metricIsStale(effectivePathMetricAgeMs(path), path.freshness_horizon_ms);
    });
    replaceText(elements.kpiPathRate, formatOptionalMetric(estimateSum, formatBitRate, estimateStale));
    const pathPacing = formatOptionalMetric(summary.path_pacing_rate_bps, formatBitRate, false);
    replaceText(elements.kpiPathPacing, pathPacing === "-" ? "-" : pathPacing + " pacing");
  }

  function renderTrafficBreakdown() {
    const traffic = asObject(state.status.traffic);
    elements.trafficBreakdownBody.replaceChildren();
    [
      ["Reliable", asObject(traffic.reliable)],
      ["Datagram", asObject(traffic.datagram)]
    ].forEach(function (entry) {
      const kind = entry[1];
      const io = asObject(kind.io);
      const flows = asObject(kind.flows);
      const row = createElement("tr");
      appendCell(row, "Class", entry[0], "cell-primary");
      const rates = state.trafficSamples && state.trafficSamples.rates.get("kind:" + entry[0].toLowerCase());
      appendTrafficCells(row, summarizeFlowIo([{ io: io }]), rates || [null, null], null, 0, false);
      appendCell(row, "Opened", formatCount(flows.opened), "", flows.opened);
      appendCell(row, "Active", formatCount(flows.active), "", flows.active);
      appendCell(row, "Completed", formatCount(flows.completed), "", flows.completed);
      appendCell(row, "Failed", formatCount(flows.failed), "", flows.failed);
      elements.trafficBreakdownBody.append(row);
    });
    sortRenderedTable(elements.trafficBreakdownBody, "traffic-breakdown");
  }

  function renderServices() {
    const services = asObject(state.status.services);
    const health = asObject(state.health);
    const listeners = asObject(health.listeners);
    const healthSessions = asObject(health.sessions);
    const healthBalancers = asObject(health.balancers);
    const healthDns = asObject(health.dns);
    elements.servicesList.replaceChildren();
    appendMetric(elements.servicesList, "Runtime", titleCase(health.status || health.phase || "unknown"));
    appendMetric(elements.servicesList, "Phase", titleCase(health.phase));
    appendMetric(elements.servicesList, "Ready", health.ready ? "Yes" : "No");
    appendMetric(elements.servicesList, "Degraded", health.degraded ? "Yes" : "No");
    if (asArray(health.readiness_blockers).length > 0) {
      appendMetric(elements.servicesList, "Readiness blockers", asArray(health.readiness_blockers).map(titleCase).join(", "));
    }
    if (asArray(health.degraded_reasons).length > 0) {
      appendMetric(elements.servicesList, "Degraded reasons", asArray(health.degraded_reasons).map(titleCase).join(", "));
    }
    if (health.failure) appendMetric(elements.servicesList, "Failure", String(health.failure));
    appendMetric(elements.servicesList, "Started", formatRelative(state.status.started_unix_ms));
    appendMetric(elements.servicesList, "Uptime", formatDuration(state.status.uptime_ms));
    appendMetric(
      elements.servicesList,
      "Listeners",
      formatCount(listeners.management) + " management / " +
        formatCount(listeners.local_inbounds) + " local / " +
        formatCount(listeners.mpp_path_listeners) + " MPP"
    );
    appendMetric(
      elements.servicesList,
      "MPP sessions",
      formatCount(healthSessions.connected_mpp_outbounds) + " connected / " +
        formatCount(healthSessions.authenticated) + " authenticated"
    );
    appendMetric(elements.servicesList, "MPP outbounds", formatCount(services.mpp_outbounds));
    appendMetric(elements.servicesList, "MPP inbounds", formatCount(services.mpp_inbounds));
    appendMetric(elements.servicesList, "Local inbounds", formatCount(services.local_inbounds));
    appendMetric(elements.servicesList, "TUN-L3 services", formatCount(services.tun_l3_services));
    appendMetric(elements.servicesList, "Outbounds", formatCount(services.outbounds));
    appendMetric(elements.servicesList, "Native outbounds", formatCount(services.local_outbounds));
    appendMetric(
      elements.servicesList,
      "Balancers",
      formatCount(services.balancers) + " configured / " +
        formatCount(healthBalancers.unavailable) + " unavailable"
    );
    appendMetric(elements.servicesList, "Path listeners", formatCount(services.configured_path_listeners));
    appendMetric(
      elements.servicesList,
      "DNS",
      health.dns === null || health.dns === undefined
        ? "Not configured"
        : formatCount(healthDns.policies) + " policies / " + formatCount(healthDns.failed_policies) + " failed"
    );
    if (health.desired_revision || health.active_revision || health.runtime_revision) {
      const revisions = [health.desired_revision, health.active_revision, health.runtime_revision]
        .map(formatIdentifier);
      const aligned = revisions.every(function (revision) { return revision === revisions[0]; });
      appendMetric(
        elements.servicesList,
        "Config revisions",
        aligned
          ? "Aligned · " + shortRevision(revisions[0])
          : revisions.map(shortRevision).join(" / "),
        "Desired: " + revisions[0] + "\nActive: " + revisions[1] + "\nRuntime: " + revisions[2]
      );
    }
    appendMetric(elements.servicesList, "Admission generation", formatIdentifier(asObject(state.status.admission).owner_generation));
    appendMetric(elements.servicesList, "Schema", String(state.status.schema || "--"));
  }

  function renderAdmission() {
    const admission = asObject(state.status.admission);
    const limits = asObject(admission.limits);
    const rejections = asObject(admission.rejections);
    const rows = [
      ["Live flows", admission.live_flows, limits.max_live_flows, rejections.global_live_flows],
      ["Concurrent work", admission.concurrent_work, limits.max_concurrent_work, rejections.global_concurrent_work],
      ["DNS work", admission.dns_work, limits.max_dns_work, rejections.dns_work],
      ["Principal scopes", admission.tracked_principals, limits.max_live_flows_per_principal, rejections.principal_live_flows],
      [
        "Outbound scopes",
        admission.tracked_outbounds,
        [limits.max_live_flows_per_outbound, limits.max_connects_per_outbound],
        [rejections.outbound_live_flows, rejections.outbound_connects]
      ],
      [
        "Target scopes",
        admission.tracked_targets,
        [limits.max_live_flows_per_target, limits.max_connects_per_target],
        [rejections.target_live_flows, rejections.target_connects]
      ]
    ];
    elements.admissionBody.replaceChildren();
    rows.forEach(function (entry) {
      const row = createElement("tr");
      appendCell(row, "Resource", entry[0], "cell-primary");
      appendCell(row, "Current", formatCount(entry[1]), "", entry[1]);
      appendCell(row, "Limit", [].concat(entry[2]).map(formatCount).join(" / "), "", entry[2]);
      appendCell(row, "Rejected", [].concat(entry[3]).map(formatCount).join(" / "), "", entry[3]);
      elements.admissionBody.append(row);
    });
    sortRenderedTable(elements.admissionBody, "admission");
  }

  function createConnectionRow(flowValue) {
    const flow = asObject(flowValue);
    const row = createElement("tr");
    appendCell(row, "Type", badge(titleCase(flow.flow_kind), flow.flow_kind === "datagram" ? "warning" : "neutral"));

    const inbound = createElement("div");
    inbound.append(createElement("span", "cell-primary", flow.inbound));
    inbound.append(createElement("span", "cell-secondary", titleCase(flow.inbound_kind)));
    appendCell(row, "Inbound", inbound, "", [flow.inbound, flow.inbound_kind]);

    const source = createElement("div");
    source.append(createElement("span", "cell-primary cell-mono", flow.source));
    source.append(createElement("span", "cell-secondary", titleCase(flow.source_kind)));
    appendCell(row, "Source", source, "", [flow.source, flow.source_kind]);

    const connection = createElement("div");
    connection.append(createElement("span", "cell-mono", formatIdentifier(flow.flow_id)));
    connection.append(createElement(
      "span",
      "cell-secondary cell-mono",
      flow.session_id ? formatSessionId(flow.session_id) : "Local"
    ));
    appendCell(row, "Connection", connection, "", [flow.flow_id, flow.session_id]);
    appendCell(row, "Network", String(flow.network).toUpperCase());
    appendCell(row, "Destination", flow.target ? String(flow.target) : "Multiple");

    const egress = createElement("div");
    egress.append(createElement("span", "cell-primary", flow.outbound || "Pending"));
    if (flow.balancer) egress.append(createElement("span", "cell-secondary", flow.balancer));
    appendCell(row, "Outbound", egress, "", [flow.outbound, flow.balancer]);

    const activity = createElement("div");
      activity.append(createElement("span", "cell-primary", formatDuration(flow.age_ms)));
      activity.append(createElement("span", "cell-secondary", formatDuration(flow.idle_ms)));
    appendCell(row, "Age / idle", activity, "", [flow.age_ms, flow.idle_ms]);

    appendFlowTrafficCells(row, [flow], false);
    return row;
  }

  function renderOverviewConnections() {
    const flows = asArray(state.status.flows);
    const summary = asObject(state.status.summary);
    const diagnostics = asObject(state.status.diagnostics);
    const overflow = unsignedBigInt(diagnostics.active_flow_detail_overflow);
    elements.overviewConnectionsBody.replaceChildren();
    flows.forEach(function (flow) {
      elements.overviewConnectionsBody.append(createConnectionRow(flow));
    });
    sortRenderedTable(elements.overviewConnectionsBody, "overview-connections");
    elements.overviewConnectionsEmpty.hidden = flows.length !== 0;
    const total = formatCount(summary.active_flows);
    const shown = formatCount(flows.length);
    elements.overviewConnectionsCount.textContent = overflow > 0n
      ? shown + " visible / " + total + " active"
      : total + " active";
    elements.overviewConnectionsCount.className = "badge " + (overflow > 0n ? "badge--warning" : "badge--neutral");
  }

  function renderServiceInventories() {
    const inbounds = asArray(state.status.local_inbounds);
    const flows = asArray(state.status.flows);
    const hiddenFlows = unsignedBigInt(asObject(state.status.diagnostics).active_flow_detail_overflow);
    const byInbound = new Map();
    const byOutbound = new Map();
    flows.forEach(function (flow) {
      [[byInbound, flow.inbound], [byOutbound, flow.outbound]].forEach(function (pair) {
        const key = String(pair[1] || "");
        if (!pair[0].has(key)) pair[0].set(key, []);
        pair[0].get(key).push(flow);
      });
    });
    elements.inboundServicesBody.replaceChildren();
    elements.inboundServicesEmpty.hidden = inbounds.length !== 0;
    elements.inboundServicesCount.textContent = hiddenFlows > 0n
      ? formatCount(inbounds.length) + " services · " + formatCount(hiddenFlows.toString()) + " hidden"
      : formatCount(inbounds.length) + " services";
    elements.inboundServicesCount.className = "badge " + (hiddenFlows > 0n ? "badge--warning" : "badge--neutral");
    inbounds.forEach(function (inbound) {
      const row = createElement("tr");
      const inboundFlows = byInbound.get(String(inbound.name || "")) || [];
      appendCell(
        row,
        "Name",
        createElement("span", "cell-primary", inbound.name || titleCase(inbound.protocol))
      );
      appendCell(row, "Proto", titleCase(inbound.protocol));
      const listeners = asArray(inbound.listen).map(String);
      if (inbound.interface_name) listeners.push(inbound.interface_name);
      appendCell(row, "Listen", listeners.join(", ") || "Host");
      appendCell(row, "Target", inbound.target || "Route");
      appendCell(row, "Auth", inbound.auth_required ? badge("Required", "success") : badge("None", "neutral"));
      appendCell(row, "Flows", formatCount(inboundFlows.length), "", inboundFlows.length);
      appendFlowTrafficCells(row, inboundFlows, true);
      elements.inboundServicesBody.append(row);
    });
    sortRenderedTable(elements.inboundServicesBody, "inbound-services");

    const tunL3Services = asArray(state.status.tun_l3_services);
    elements.tunL3ServicesBody.replaceChildren();
    elements.tunL3ServicesEmpty.hidden = tunL3Services.length !== 0;
    elements.tunL3ServicesCount.textContent = formatCount(tunL3Services.length) + " configured";
    tunL3Services.forEach(function (service) {
      const row = createElement("tr");
      appendCell(row, "Role", titleCase(service.role));
      appendCell(row, "Name", service.name || "TUN-L3", "cell-primary");
      appendCell(row, "Interface", service.interface_name || "Host selected");
      appendCell(row, "MPP binding", service.mpp_binding || "--");
      appendCell(row, "MTU", service.mtu === undefined ? "Server assigned" : formatCount(service.mtu), "", service.mtu);
      appendCell(row, "Allocations", service.allocation_count === undefined ? "--" : formatCount(service.allocation_count), "", service.allocation_count);
      elements.tunL3ServicesBody.append(row);
    });
    sortRenderedTable(elements.tunL3ServicesBody, "tun-l3-services");

    const outbounds = asArray(state.status.outbounds);
    elements.outboundServicesBody.replaceChildren();
    elements.outboundServicesEmpty.hidden = outbounds.length !== 0;
    elements.outboundServicesCount.textContent = hiddenFlows > 0n
      ? formatCount(outbounds.length) + " services · " + formatCount(hiddenFlows.toString()) + " hidden"
      : formatCount(outbounds.length) + " services";
    elements.outboundServicesCount.className = "badge " + (hiddenFlows > 0n ? "badge--warning" : "badge--neutral");
    outbounds.forEach(function (outbound) {
      const row = createElement("tr");
      const outboundFlows = byOutbound.get(String(outbound.name || "")) || [];
      appendCell(row, "Name", createElement("span", "cell-primary", outbound.name || "Outbound"));
      appendCell(row, "Proto", titleCase(outbound.protocol));
      appendCell(
        row,
        "Net",
        asArray(outbound.networks).map(function (network) { return String(network).toUpperCase(); }).join(" + ") || "--"
      );
      appendCell(row, "Flows", formatCount(outboundFlows.length), "", outboundFlows.length);
      appendFlowTrafficCells(row, outboundFlows, true);
      elements.outboundServicesBody.append(row);
    });
    sortRenderedTable(elements.outboundServicesBody, "outbound-services");
  }

  function renderOverviewBalancers() {
    const balancers = asArray(state.status.balancers).map(asObject);
    elements.overviewBalancersBody.replaceChildren();
    elements.overviewBalancersEmpty.hidden = balancers.length !== 0;
    elements.overviewBalancersCount.textContent = formatCount(balancers.length) + " configured";
    balancers.forEach(function (balancer) {
      const row = createElement("tr");
      appendCell(row, "Name", balancer.name || "Balancer", "cell-primary");

      const strategy = createElement("div");
      strategy.append(createElement("span", "cell-primary", titleCase(balancer.strategy)));
      strategy.append(createElement(
        "span",
        "cell-secondary",
        balancer.manual_outbound
          ? "Manual / " + balancer.manual_outbound
          : "Auto / " + formatIdentifier(balancer.generation)
      ));
      appendCell(row, "Policy / gen", strategy, "", [balancer.strategy, balancer.generation]);

      const members = createElement("div");
      members.append(createElement(
        "span",
        "cell-primary",
        formatCount(balancer.ready_members) + " / " +
          formatCount(balancer.draining_members) + " / " +
          formatCount(balancer.unavailable_members)
      ));
      appendCell(row, "Ready / drain / down", members, "", [balancer.ready_members, balancer.draining_members, balancer.unavailable_members]);

      const load = createElement("div");
      load.append(createElement(
        "span",
        "cell-primary",
        formatCount(balancer.active_flows) + " / " + formatCount(balancer.pending_flows)
      ));
      appendCell(row, "Flows / pend", load, "", [balancer.active_flows, balancer.pending_flows]);

      const probeValue = asObject(balancer.probe);
      const probe = createElement("div");
      if (balancer.probe) {
        probe.append(createElement("span", "cell-primary", String(probeValue.target || "--")));
        probe.append(createElement(
          "span",
          "cell-secondary",
          formatDuration(probeValue.interval_ms) + " / " + formatDuration(probeValue.timeout_ms)
        ));
      } else {
        probe.append(createElement("span", "cell-primary", "--"));
      }
      appendCell(row, "Probe / int / to", probe, "", [probeValue.target, probeValue.interval_ms, probeValue.timeout_ms]);
      elements.overviewBalancersBody.append(row);
    });
    sortRenderedTable(elements.overviewBalancersBody, "overview-balancers");
  }

  function balancerControl() {
    return asObject(asObject(asObject(state.status).controls).balancer);
  }

  function balancerBadge(value) {
    const normalized = String(value || "unknown");
    let kind = "neutral";
    if (["ready", "healthy", "fresh", "enabled"].includes(normalized)) kind = "success";
    if (["draining", "stale", "backing-off", "recovery-probe-eligible", "recovery-probe-in-flight"].includes(normalized)) kind = "warning";
    if (["unavailable", "disabled", "never-observed"].includes(normalized)) kind = "danger";
    return badge(titleCase(normalized), kind);
  }

  function balancerActionButton(label, action, balancer, outbound, kind, disabled) {
    const button = createElement("button", "button button--small " + (kind || "button--quiet"), label);
    button.type = "button";
    button.dataset.balancerAction = action;
    button.dataset.balancer = balancer;
    if (outbound) button.dataset.outbound = outbound;
    button.disabled = Boolean(disabled) || state.balancerUpdating || !balancerControl().supported;
    return button;
  }

  function renderBalancers() {
    const balancers = asArray(state.status.balancers).map(asObject);
    const keys = new Set(balancers.map(function (balancer) { return "balancer-members:" + balancer.name; }));
    Array.from(sortableTableGroups.keys()).forEach(function (key) {
      if (!key.startsWith("balancer-members:")) return;
      sortableTableGroups.delete(key);
      if (!keys.has(key)) state.tableSorts.delete(key);
    });
    elements.balancerList.replaceChildren();
    elements.balancersEmpty.hidden = balancers.length !== 0;
    balancers.forEach(function (balancer) {
      const card = createElement("section", "data-section data-section--wide balancer-card");
      const header = createElement("div", "data-section__header data-section__header--actions balancer-card__header");
      const heading = createElement("div");
      heading.append(createElement("h2", "", balancer.name || "Balancer"));
      const details = [
        titleCase(balancer.strategy),
        "generation " + formatIdentifier(balancer.generation),
        formatCount(balancer.ready_members) + " ready",
        formatCount(balancer.active_flows) + " active",
        formatCount(balancer.pending_flows) + " pending"
      ];
      if (balancer.manual_outbound) details.push("pinned to " + balancer.manual_outbound);
      if (balancer.probe) {
        const probe = asObject(balancer.probe);
        details.push("probe " + String(probe.target || "--") + " every " + formatDuration(probe.interval_ms));
      }
      heading.append(createElement("p", "section-meta", details.join(" / ")));
      const headerActions = createElement("div", "balancer-actions");
      headerActions.append(balancerBadge(balancer.ready_members > 0 ? "ready" : "unavailable"));
      if (balancer.manual_outbound && balancer.strategy !== "manual") {
        headerActions.append(balancerActionButton(
          "Use strategy",
          "automatic",
          balancer.name,
          "",
          "button--quiet",
          false
        ));
      }
      header.append(heading, headerActions);
      card.append(header);

      const wrap = createElement("div", "table-wrap table-wrap--records");
      const table = createElement("table", "records-table records-table--balancers");
      const head = createElement("thead");
      const headRow = createElement("tr");
      [
        "Outbound",
        "Readiness",
        "Health",
        "RTT / src / age",
        "Flows / pend",
        "Open ok / err",
        "Flow ok / err",
        "Probe ok / err",
        "Eject / recover",
        "Select / open",
        "Age / error",
        "Actions"
      ].forEach(function (label) {
        const heading = createElement("th", "", label);
        heading.scope = "col";
        if (label === "Actions") heading.title = "Sort by member mode, then pinned status";
        headRow.append(heading);
      });
      head.append(headRow);
      const body = createElement("tbody");
      asArray(balancer.members).forEach(function (memberValue) {
        const member = asObject(memberValue);
        const row = createElement("tr");

        const identity = createElement("div");
        identity.append(createElement("span", "cell-primary", member.outbound || "--"));
        identity.append(createElement("span", "cell-secondary", asArray(member.networks).map(titleCase).join(" + ") || "--"));
        appendCell(row, "Outbound", identity, "", [member.outbound, asArray(member.networks).join(" ")]);

        const readiness = createElement("div");
        readiness.append(balancerBadge(member.readiness));
        readiness.append(createElement("span", "cell-secondary", titleCase(member.reason) + " / " + titleCase(member.mode)));
        appendCell(row, "Readiness", readiness, "", [member.readiness, member.reason, member.mode]);

        const health = createElement("div");
        health.append(balancerBadge(member.health));
        const freshness = titleCase(member.freshness) + (member.probe_in_flight ? " / Probe" : "");
        health.append(createElement("span", "cell-secondary", freshness));
        if (member.cooldown_remaining_ms !== undefined) {
          health.append(createElement("span", "cell-secondary", formatDuration(member.cooldown_remaining_ms)));
        }
        appendCell(row, "Health", health, "", [member.health, member.freshness, member.cooldown_remaining_ms]);

        const latency = createElement("div");
        latency.append(createElement(
          "span",
          "cell-primary",
          member.latency_ewma_us === undefined ? "--" : formatRtt(finiteNumber(member.latency_ewma_us) / 1000)
        ));
        const observation = member.latency_age_ms === undefined
          ? "--"
          : titleCase(member.latency_source) + " / " + formatDuration(member.latency_age_ms);
        latency.append(createElement("span", "cell-secondary", observation));
        appendCell(row, "RTT / src / age", latency, "", [member.latency_ewma_us, member.latency_source, member.latency_age_ms]);

        const load = createElement("div");
        load.append(createElement("span", "cell-primary", formatCount(member.active_flows) + " / " + formatCount(member.pending_flows)));
        appendCell(row, "Flows / pend", load, "", [member.active_flows, member.pending_flows]);

        const counters = asObject(member.counters);
        appendCell(
          row,
          "Open ok / err",
          formatCount(counters.open_successes) + " / " + formatCount(counters.open_failures), "", [counters.open_successes, counters.open_failures]
        );
        appendCell(
          row,
          "Flow ok / err",
          formatCount(counters.flow_successes) + " / " + formatCount(counters.flow_failures), "", [counters.flow_successes, counters.flow_failures]
        );
        appendCell(
          row,
          "Probe ok / err",
          formatCount(counters.probe_successes) + " / " + formatCount(counters.probe_failures), "", [counters.probe_successes, counters.probe_failures]
        );
        appendCell(
          row,
          "Eject / recover",
          formatCount(counters.ejections) + " / " + formatCount(counters.recoveries), "", [counters.ejections, counters.recoveries]
        );

        appendCell(
          row,
          "Select / open",
          formatCount(counters.selections) + " / " + formatCount(counters.open_attempts), "", [counters.selections, counters.open_attempts]
        );
        const age = createElement(
          "span",
          member.last_error ? "cell-primary balancer-error" : "cell-primary",
          (member.last_selection_reason ? formatDuration(member.last_selected_age_ms) : "--") +
            " / " + (member.last_error ? formatDuration(member.last_error_age_ms) : "--")
        );
        age.title = [
          member.last_selection_reason ? "Selection: " + titleCase(member.last_selection_reason) : "",
          member.last_error ? "Error: " + String(member.last_error) : ""
        ].filter(Boolean).join("\n");
        appendCell(row, "Age / error", age, "", [member.last_selected_age_ms, member.last_error_age_ms]);

        const actions = createElement("div", "balancer-actions balancer-actions--member");
        actions.append(
          balancerActionButton("Pin", "pin-member", balancer.name, member.outbound, "button--primary", balancer.manual_outbound === member.outbound),
          balancerActionButton("Enable", "enable-member", balancer.name, member.outbound, "button--quiet", member.mode === "enabled"),
          balancerActionButton("Drain", "drain-member", balancer.name, member.outbound, "button--quiet", member.mode === "draining"),
          balancerActionButton("Disable", "disable-member", balancer.name, member.outbound, "button--danger-quiet", member.mode === "disabled")
        );
        appendCell(row, "Actions", actions, "", [member.mode, balancer.manual_outbound === member.outbound ? 0 : 1]);
        body.append(row);
      });
      table.append(head, body);
      wrap.append(table);
      card.append(wrap);
      elements.balancerList.append(card);
      const tableKey = "balancer-members:" + balancer.name;
      sortRenderedTable(body, tableKey);
      bindDataTable(body, tableKey, function () { if (state.status) renderBalancers(); });
    });
  }

  async function applyBalancerAction(button) {
    if (state.balancerUpdating || !button || !button.dataset.balancerAction) return;
    const payload = {
      balancer: button.dataset.balancer,
      action: button.dataset.balancerAction
    };
    if (button.dataset.outbound) payload.outbound = button.dataset.outbound;
    state.balancerUpdating = true;
    elements.balancerActionState.className = "inline-status balancer-action-state is-loading";
    elements.balancerActionState.textContent = "Applying " + titleCase(payload.action);
    renderBalancers();
    updateRefreshControls();
    const authenticationGeneration = state.authenticationGeneration;
    try {
      await requestJson(BALANCER_ACTION_ENDPOINT, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload)
      });
      await refreshStatus("balancer");
      elements.balancerActionState.className = "inline-status balancer-action-state";
      elements.balancerActionState.textContent = "Applied " + titleCase(payload.action) + " to " + payload.balancer;
      announce(elements.balancerActionState.textContent);
    } catch (error) {
      if (
        error instanceof HttpError &&
        error.status === 401 &&
        authenticationGeneration === state.authenticationGeneration
      ) {
        handleUnauthorized("Authentication required for balancer control");
      }
      elements.balancerActionState.className = "inline-status balancer-action-state is-error";
      elements.balancerActionState.textContent = error && error.message ? error.message : "Balancer action failed";
      announce(elements.balancerActionState.textContent);
    } finally {
      state.balancerUpdating = false;
      if (state.status) renderBalancers();
      updateRefreshControls();
      runPendingAuthenticationRefresh();
    }
  }

  function pathEffectiveState(path) {
    return path && path.manual_disabled ? "disabled" : String(path && path.state ? path.state : "unknown").toLowerCase();
  }

  function pathPolicyLabel(policyValue) {
    const policy = asObject(policyValue);
    const restrictions = [];
    if (policy.backup) restrictions.push("backup");
    if (policy.expensive) restrictions.push("expensive");
    if (policy.allow_bulk === false) restrictions.push("allow-bulk=false");
    if (policy.control_only) restrictions.push("control-only=true");
    if (policy.allow_datagrams === false) restrictions.push("allow-datagrams=false");
    return restrictions.join(", ") || "default";
  }

  function createPathRow(pathValue, qualityValue) {
    const path = asObject(pathValue);
    const qualityValueObject = asObject(qualityValue);
    const effectiveAgeMs = effectivePathMetricAgeMs(path);
    const snapshotStale = statusResidenceMs() >= staleAfterMs();
    const rateStale = deliveryRateIsStale(path, effectiveAgeMs, snapshotStale);
    const pacingStale = metricIsStale(
      effectivePathPacingAgeMs(path),
      path.freshness_horizon_ms
    );
    // Older peers do not carry independent loss/ECN clocks. Their measured
    // bundle age is the safe fallback; local native records have exact ages.
    const lossStale = snapshotStale ||
      metricIsStale(effectivePathLossAgeMs(path), path.freshness_horizon_ms) ||
      (!metricAvailable(path.loss_age_ms) && rateStale);
    const ecnStale = snapshotStale ||
      metricIsStale(effectivePathEcnAgeMs(path), path.freshness_horizon_ms) ||
      (!metricAvailable(path.ecn_age_ms) && rateStale);
    const row = createElement("tr");
    appendCell(row, "State", stateIndicator(pathEffectiveState(path)));

    const identity = createElement("div");
    identity.append(createElement("span", "cell-primary", formatIdentifier(path.path)));
    identity.append(createElement("span", "cell-secondary", path.endpoint || "-"));
    const identityDetail = [
      formatIdentifier(path.path_id) + " / " + formatIdentifier(path.path_instance_id)
    ];
    if (path.port_hopping) {
      const activePort = formatOptionalMetric(
        path.active_port,
        function (port) { return String(port); },
        statusResidenceMs() >= staleAfterMs()
      );
      identityDetail.push(activePort === "-" ? "-" : ":" + activePort);
    }
    identity.append(createElement(
      "span",
      "cell-secondary cell-mono",
      identityDetail.join(" · ")
    ));
    identity.title = [
      "Configured endpoint: " + (path.endpoint || "-"),
      path.port_hopping
        ? "Active observed port: " + formatOptionalMetric(
          path.active_port,
          function (port) { return String(port); },
          statusResidenceMs() >= staleAfterMs()
        )
        : "",
      "Path ID: " + formatIdentifier(path.path_id),
      "Carrier instance: " + formatIdentifier(path.path_instance_id)
    ].filter(Boolean).join("\n");
    appendCell(row, "Path", identity);

    const service = createElement("div");
    service.append(createElement("span", "cell-primary", serviceLabel(path)));
    service.append(createElement("span", "cell-secondary", titleCase(path.service)));
    service.append(createElement("span", "cell-secondary cell-mono", formatSessionId(path.session_id)));
    appendCell(row, "Service", service);

    const carrier = createElement("div");
    carrier.append(createElement("span", "cell-primary", carrierLabel(path.underlay)));
    if (path.underlay === "tcp") {
      carrier.append(createElement(
        "span",
        "cell-secondary",
        formatIdentifier(path.tcp_carrier_ordinal) + " / " +
          formatIdentifier(path.max_tcp_carriers)
      ));
    } else {
      carrier.append(createElement("span", "cell-secondary", "--"));
    }
    appendCell(row, "Carrier", carrier);

    const usage = createElement("div");
    if (path.usage) usage.append(stateIndicator(path.usage));
    else usage.append(createElement("span", "cell-primary", "-"));
    usage.append(createElement(
      "span",
      "cell-secondary",
      [
        path.usage_direction ? directionLabel(path.usage_direction) : "",
        pathPolicyLabel(path.policy)
      ].filter(Boolean).join(" / ")
    ));
    usage.title = [
      "Usage direction: " + directionLabel(path.usage_direction),
      "Policy: " + pathPolicyLabel(path.policy)
    ].join("\n");
    appendCell(row, "Use", usage);

    appendCell(row, "Latency", pathRoundTripCell(
      path, snapshotStale, statusResidenceMs(), false
    ));

    appendCell(row, "Rate", nativeRateCell(path, qualityValueObject, rateStale, pacingStale));

    const loss = createElement("div");
    loss.append(createElement("span", "cell-primary", formatDiagnosticMetric(
      path.loss_ppm, formatPpm, lossStale, path.loss_approximate === true
    )));
    loss.append(createElement("span", "cell-secondary", formatOptionalMetric(path.ecn_ppm, formatPpm, ecnStale)));
    loss.title = lossCellTitle(path, lossStale, ecnStale);
    appendCell(row, "Loss", loss);

    appendCell(row, "Quality", nativeQualityCell(path, qualityValueObject));

    const flight = createElement("div");
    flight.append(createElement("span", "cell-primary", formatOptionalMetric(path.queue_bytes, formatBytes, snapshotStale)));
    flight.append(createElement(
      "span",
      "cell-secondary",
      formatOptionalMetric(path.bytes_in_flight, formatBytes, snapshotStale) +
        " / " + formatOptionalMetric(path.data_level_bytes_in_flight, formatBytes, snapshotStale)
    ));
    flight.append(createElement("span", "cell-secondary", formatOptionalMetric(path.inflight_limit_bytes, formatBytes, snapshotStale)));
    flight.title = "Local queue / native transport flight / MPP unacknowledged data / native limit. Native TCP flight excludes bytes already ACKed into an intermediate proxy; this is not proxy queue occupancy.";
    appendCell(row, "Flight", flight);

    const evidence = createElement("div");
    evidence.append(createElement("span", "cell-primary", formatOptionalMetric(path.confidence_ppm, formatPpm, rateStale)));
    evidence.append(createElement(
      "span",
      "cell-secondary",
      formatOptionalMetric(path.delivery_samples, formatCount, rateStale) +
        " / " + formatOptionalMetric(path.data_sample_bytes, formatBytes, rateStale)
    ));
    evidence.append(createElement(
      "span",
      "cell-secondary",
      formatOptionalMetric(effectiveAgeMs, formatDuration, false) +
        " / " + formatOptionalBit(path.app_limited)
    ));
    evidence.title = [
      "Sender-direction confidence / delivery samples and bytes / effective age and app-limited",
      "Sample direction: " + directionLabel(path.direction),
      "Freshness window: " + formatOptionalMetric(path.freshness_horizon_ms, formatDuration, false),
      "Metric age scope: " + (path.metric_age_scope ? titleCase(path.metric_age_scope) : "-"),
      "Native delivery observed: " + formatOptionalFlag(path.native_delivery_observed),
      "Product delivery observed: " + formatOptionalFlag(path.product_delivery_observed),
      "ACK-derived data observed: " + formatOptionalFlag(path.ack_derived_data_observed),
      "App-limited: " + formatOptionalFlag(path.app_limited)
    ].join("\n");
    appendCell(row, "Evidence", evidence);

    const flows = createElement("div");
    flows.append(createElement("span", "cell-primary", formatCount(path.active_flows)));
    flows.append(createElement("span", "cell-secondary", formatCount(path.active_latency_sensitive_flows)));
    appendCell(row, "Flows", flows);
    return row;
  }

  function renderPathRows(body, empty, paths, tableKey) {
    body.replaceChildren();
    empty.hidden = paths.length !== 0;
    sortedPathEntries(paths, null, tableKey, localPathSortValue).forEach(function (entry) {
      body.append(createPathRow(entry.path, entry.quality));
    });
  }

  function overviewLocalPathGroups() {
    const configured = asArray(state.status.outbounds).filter(function (outbound) { return outbound.protocol === "mpp"; });
    const names = new Set(configured.map(function (outbound) { return outbound.name; }));
    const preferred = new Map();
    asArray(state.status.balancers).forEach(function (balancer) {
      const members = new Set(asArray(balancer.members).map(function (member) { return member.outbound; })
        .filter(function (name) { return names.has(name); }));
      const group = { key: JSON.stringify(["balancer", balancer.name]), name: balancer.name, kind: "Balancer", members: members };
      members.forEach(function (name) {
        const previous = preferred.get(name);
        if (!previous || group.members.size > previous.members.size) preferred.set(name, group);
      });
    });
    const groups = new Map();
    asArray(state.status.paths).forEach(function (path) {
      const outbound = path.service === "mpp_outbound"
        ? path.service_name || asObject(configured[path.service_index]).name : null;
      const owner = preferred.get(outbound) || {
        key: JSON.stringify([path.service, path.service_name || null, path.service_index]),
        name: outbound || path.service_name || serviceLabel(path),
        kind: path.service === "mpp_outbound" ? "Outbound" : "Inbound"
      };
      if (!groups.has(owner.key)) groups.set(owner.key, { ...owner, paths: [] });
      // One assignment per physical row; shared balancer membership cannot
      // duplicate it, while different instances/sessions remain distinct.
      groups.get(owner.key).paths.push(path);
    });
    return Array.from(groups.values());
  }

  function renderOverviewPaths() {
    const paths = asArray(state.status.paths);
    // Sampling owns the full local inventory, independent of visual partition.
    const qualities = pathQualities(paths, null);
    const qualityByPath = new Map(paths.map(function (path, index) { return [path, qualities[index]]; }));
    const groups = overviewLocalPathGroups();
    const active = new Set();
    elements.overviewPathGroups.replaceChildren();
    groups.forEach(function (group, index) {
      const tableKey = "overview-paths:" + group.key;
      let article = overviewPathGroupNodes.get(group.key);
      const fresh = !article;
      if (!article) {
        article = elements.overviewPathGroupTemplate.content.firstElementChild.cloneNode(true);
        overviewPathGroupNodes.set(group.key, article);
      }
      active.add(group.key);
      const title = article.querySelector("[data-local-path-title]");
      title.id = "overview-local-path-title-" + index;
      title.textContent = group.name;
      article.setAttribute("aria-labelledby", title.id);
      article.querySelector("[data-local-path-context]").textContent = group.kind + " · " + group.paths.length +
        (group.paths.length === 1 ? " path" : " paths");
      const body = article.querySelector("[data-local-paths]");
      body.replaceChildren();
      const entries = group.paths.map(function (path, defaultIndex) {
        return { path: path, quality: qualityByPath.get(path), defaultIndex: defaultIndex };
      });
      sortTableEntries(entries, tableKey, localPathSortValue).forEach(function (entry) {
        body.append(createPathRow(entry.path, entry.quality));
      });
      if (fresh) bindSortableTable(body, tableKey, LOCAL_PATH_SORT_COLUMNS, function () { if (state.status) renderOverviewPaths(); });
      elements.overviewPathGroups.append(article);
    });
    Array.from(overviewPathGroupNodes.entries()).forEach(function (entry) {
      if (active.has(entry[0])) return;
      const tableKey = "overview-paths:" + entry[0];
      unbindSortableTable(tableKey, entry[1].querySelector("table"));
      overviewPathGroupNodes.delete(entry[0]);
      state.tableSorts.delete(tableKey);
    });
    elements.overviewPathsEmpty.hidden = paths.length !== 0;
    elements.overviewPathsCount.textContent = formatCount(paths.length) + " paths";
  }

  function renderPaths() {
    const underlayFilter = elements.pathUnderlayFilter.value;
    const stateFilter = elements.pathStateFilter.value;
    const paths = asArray(state.status.paths).filter(function (path) {
      const underlayMatches = underlayFilter === "all" || path.underlay === underlayFilter;
      const stateMatches = stateFilter === "all" || pathEffectiveState(path) === stateFilter;
      return underlayMatches && stateMatches;
    });
    renderPathRows(elements.pathsBody, elements.pathsEmpty, paths, "path-inventory");
  }

  function createSessionRow(sessionValue) {
    const session = asObject(sessionValue);
    const row = createElement("tr");
    appendCell(row, "State", stateIndicator(session.state));
    appendCell(row, "Session", formatSessionId(session.session_id), "cell-mono", session.session_id);
    appendCell(row, "Service", serviceLabel(session));
    appendCell(row, "Carriers", formatCount(session.carrier_count), "", session.carrier_count);
    appendCell(row, "References", session.reference_count === undefined ? "--" : formatCount(session.reference_count), "", session.reference_count);
    const countSuffix = session.active_flow_counts_complete === false ? "+" : "";
    appendCell(row, "Reliable flows", formatCount(session.active_reliable_flows) + countSuffix, "", session.active_reliable_flows);
    appendCell(row, "Datagram flows", formatCount(session.active_datagram_flows) + countSuffix, "", session.active_datagram_flows);
    return row;
  }

  function renderOverviewSessions() {
    const sessions = asArray(state.status.sessions);
    elements.overviewSessionsBody.replaceChildren();
    elements.overviewSessionsEmpty.hidden = sessions.length !== 0;
    sessions.forEach(function (session) { elements.overviewSessionsBody.append(createSessionRow(session)); });
    sortRenderedTable(elements.overviewSessionsBody, "overview-sessions");
    elements.overviewSessionsCount.textContent = formatCount(sessions.length) + " sessions";
  }

  function renderSessions() {
    const query = elements.sessionFilter.value.trim().toLowerCase();
    const sessions = asArray(state.status.sessions).filter(function (session) {
      if (!query) return true;
      return [
        session.state,
        session.session_id,
        formatSessionId(session.session_id),
        session.service,
        session.service_name,
        session.service_index
      ]
        .some(function (value) { return String(value === undefined || value === null ? "" : value).toLowerCase().includes(query); });
    });
    elements.sessionsBody.replaceChildren();
    elements.sessionsEmpty.hidden = sessions.length !== 0;
    sessions.forEach(function (session) { elements.sessionsBody.append(createSessionRow(session)); });
    sortRenderedTable(elements.sessionsBody, "sessions");

    const flows = asArray(state.status.flows).filter(function (flow) {
      if (!query) return true;
      return [
        flow.flow_kind,
        flow.flow_id,
        flow.session_id,
        formatSessionId(flow.session_id),
        flow.target,
        flow.network,
        flow.inbound_kind,
        flow.inbound,
        flow.source_kind,
        flow.source,
        flow.outbound,
        flow.balancer
      ].some(function (value) { return String(value === undefined || value === null ? "" : value).toLowerCase().includes(query); });
    });
    elements.flowsBody.replaceChildren();
    elements.flowsEmpty.hidden = flows.length !== 0;
    flows.forEach(function (flow) {
      elements.flowsBody.append(createConnectionRow(flow));
    });
    sortRenderedTable(elements.flowsBody, "connections");
  }

  function peerControl() {
    return asObject(asObject(asObject(state.status).controls).peer_diagnostics);
  }

  function renderDiagnostics() {
    const diagnostics = asObject(state.status.diagnostics);
    const control = peerControl();
    const peerSessions = asArray(diagnostics.peer_sessions).map(asObject);

    const repliesAllowed = Boolean(diagnostics.peer_diagnostics_allowed);
    const replyBadgeClass = "badge " + (repliesAllowed ? "badge--success" : "badge--neutral");
    const replyBadgeText = repliesAllowed ? "Local replies on" : "Local replies off";
    elements.peerAllowBadge.className = replyBadgeClass;
    elements.peerAllowBadge.textContent = replyBadgeText;
    elements.overviewPeerAllowBadge.className = replyBadgeClass;
    elements.overviewPeerAllowBadge.textContent = replyBadgeText;

    elements.peerSessionSelect.replaceChildren();
    if (peerSessions.length === 0) {
      elements.peerSessionSelect.append(createElement("option", "", "No connected peer"));
      elements.peerSessionSelect.disabled = true;
      state.selectedPeerSessionKey = "";
    } else {
      peerSessions.forEach(function (session) {
        const option = createElement(
          "option",
          "",
          serviceLabel(session) + " / Session " + formatSessionId(session.session_id)
        );
        option.value = peerSessionKey(session);
        elements.peerSessionSelect.append(option);
      });
      const keys = peerSessions.map(peerSessionKey);
      if (!keys.includes(state.selectedPeerSessionKey)) {
        state.selectedPeerSessionKey = keys[0];
      }
      elements.peerSessionSelect.value = state.selectedPeerSessionKey;
      elements.peerSessionSelect.disabled = false;
    }

    const supported = Boolean(control.supported) && peerSessions.length > 0;
    if (supported) {
      elements.peerCapability.textContent = peerSessions.length + " authenticated peer " + (peerSessions.length === 1 ? "session" : "sessions");
    } else {
      elements.peerCapability.textContent = control.reason || "No authenticated peer control carrier";
    }
    updateRefreshControls();

    elements.diagnosticsMetrics.replaceChildren();
    appendMetric(elements.diagnosticsMetrics, "Peer sessions", formatCount(peerSessions.length));
    appendMetric(elements.diagnosticsMetrics, "Cached peer results", formatCount(asArray(diagnostics.peer_results).length));
    appendMetric(elements.diagnosticsMetrics, "Flow detail capacity", formatCount(diagnostics.active_flow_detail_capacity));
    appendMetric(elements.diagnosticsMetrics, "Active flow detail overflow", formatCount(diagnostics.active_flow_detail_overflow));
    appendMetric(elements.diagnosticsMetrics, "Flow detail overflow total", formatCount(diagnostics.active_flow_detail_overflow_total));
    appendMetric(elements.diagnosticsMetrics, "Path control", asObject(asObject(state.status.controls).path).supported ? "Available" : "Unavailable");
    appendMetric(elements.diagnosticsMetrics, "Local peer replies", diagnostics.peer_diagnostics_allowed ? "On" : "Off");

    elements.diagnosticsNotes.replaceChildren();
    asArray(diagnostics.notes).forEach(function (note) {
      elements.diagnosticsNotes.append(createElement("li", "", String(note)));
    });

    renderSelectedPeerResult();
  }

  function peerSessionKey(session) {
    return JSON.stringify([session.service, session.service_index, session.service_name, session.session_id]
      .map(function (value) { return String(value === undefined || value === null ? "" : value); }));
  }

  function selectedPeerSession() {
    return asArray(asObject(asObject(state.status).diagnostics).peer_sessions)
      .map(asObject)
      .find(function (session) { return peerSessionKey(session) === state.selectedPeerSessionKey; }) || null;
  }

  function ingestPeerResult(result, observedAt, residenceAtReceipt) {
    const peer = state.peerDiagnostics.get(peerSessionKey(result));
    if (!peer) return false; // The authenticated session has retired.
    if (peer.attempt) {
      // Request IDs are wrapping u64 counters, not wall-clock timestamps.
      const distance = BigInt.asUintN(64,
        BigInt(result.request_id) - BigInt(peer.attempt.result.request_id));
      if (distance === 0n || distance >= (1n << 63n)) return false;
    }
    const observation = { result: result, observedAt: observedAt, residenceAtReceipt: residenceAtReceipt };
    if (result.code === "ok") {
      observation.points = sampleNativeDelivery(asArray(result.paths), result,
        peer.snapshot ? peer.snapshot.points : new Map(), observedAt - residenceAtReceipt);
      peer.snapshot = observation; // A successful empty inventory also retires old paths.
    } else if (result.code === "disabled") {
      peer.snapshot = null;
    }
    peer.attempt = observation;
    peer.error = null;
    return true;
  }

  function reconcilePeerDiagnostics(previousStartedAt) {
    if (previousStartedAt !== undefined && previousStartedAt !== state.status.started_unix_ms) {
      state.peerDiagnostics.clear();
    }
    const diagnostics = asObject(state.status.diagnostics);
    const live = new Set(asArray(diagnostics.peer_sessions).map(peerSessionKey));
    state.peerDiagnostics.forEach(function (_peer, key) {
      if (!live.has(key)) state.peerDiagnostics.delete(key);
    });
    live.forEach(function (key) {
      if (!state.peerDiagnostics.has(key)) {
        state.peerDiagnostics.set(key, { snapshot: null, attempt: null, error: null, nextRequestAt: 0 });
      }
    });
    asArray(diagnostics.peer_results).forEach(function (result) {
      const generatedAt = finiteNumber(state.status.generated_unix_ms);
      const receivedAt = finiteNumber(result.received_unix_ms);
      ingestPeerResult(result, state.lastReceivedAt, Math.max(0, generatedAt - receivedAt));
    });
  }

  function newestCachedPeerResult(session) {
    const peer = session && state.peerDiagnostics.get(peerSessionKey(session));
    const observation = peer && (peer.snapshot || peer.attempt);
    return observation ? observation.result : null;
  }

  function peerRefreshFailure(peer) {
    if (!peer) return null;
    if (peer.error) return "Refresh failed";
    return peer.attempt && peer.attempt !== peer.snapshot
      ? "Refresh " + titleCase(peer.attempt.result.code) : null;
  }

  function renderSelectedPeerResult() {
    const selectedSession = selectedPeerSession();
    const result = newestCachedPeerResult(selectedSession);
    renderPeerResult(result);
    const peer = selectedSession && state.peerDiagnostics.get(peerSessionKey(selectedSession));
    const failure = peerRefreshFailure(peer);
    if (result && failure) appendMetric(elements.peerResultSummary, "Latest refresh", peer.error || failure);
    renderOverviewPeerResult();
  }

  function appendPeerPathRow(body, pathValue, result, qualityValue) {
    const path = asObject(pathValue);
    const qualityValueObject = asObject(qualityValue);
    const effectiveAgeMs = effectivePeerMetricAgeMs(path, result);
    const snapshotStale = peerResultResidenceMs(result) >= staleAfterMs();
    const rateStale = deliveryRateIsStale(path, effectiveAgeMs, snapshotStale);
    const lossStale = snapshotStale ||
      metricIsStale(effectivePeerLossAgeMs(path, result), path.freshness_horizon_ms) ||
      (!metricAvailable(path.loss_age_ms) && rateStale);
    const ecnStale = snapshotStale ||
      metricIsStale(effectivePeerEcnAgeMs(path, result), path.freshness_horizon_ms) ||
      (!metricAvailable(path.ecn_age_ms) && rateStale);
    const portStale = path.active_port_retired || snapshotStale;
    const row = createElement("tr");
    appendCell(row, "State", stateIndicator(path.state));

    const identity = createElement("div");
    identity.append(createElement("span", "cell-primary", formatIdentifier(path.path)));
    identity.append(createElement("span", "cell-secondary", path.endpoint || "-"));
    const identityDetail = [
      formatIdentifier(path.path_id) + " / " + formatIdentifier(path.metric_epoch)
    ];
    if (path.port_hopping) {
      const activePort = formatOptionalMetric(
        path.active_port,
        function (port) { return String(port); },
        portStale
      );
      identityDetail.push(activePort === "-" ? "-" : ":" + activePort);
    }
    identity.append(createElement(
      "span",
      "cell-secondary cell-mono",
      identityDetail.join(" · ")
    ));
    identity.title = [
      "Local path mapping: " + (path.path || "-"),
      "Configured endpoint: " + (path.endpoint || "-"),
      "Peer Path ID: " + formatIdentifier(path.path_id),
      "Metric epoch: " + formatIdentifier(path.metric_epoch),
      "Peer session: " + formatSessionId(result.session_id),
      path.port_hopping
        ? "Active observed port: " + formatOptionalMetric(
          path.active_port,
          function (port) { return String(port); },
          portStale
        )
        : ""
    ].filter(Boolean).join("\n");
    appendCell(row, "Path", identity);
    appendCell(row, "Carrier", carrierLabel(path.underlay));

    const useDirection = createElement("div");
    useDirection.append(stateIndicator(path.usage));
    useDirection.append(createElement("span", "cell-secondary", directionLabel(path.usage_direction)));
    useDirection.title = "Usage direction: " + directionLabel(path.usage_direction);
    appendCell(row, "Use", useDirection);

    appendCell(row, "Latency", pathRoundTripCell(
      path, snapshotStale, peerResultResidenceMs(result), true
    ));

    appendCell(row, "Rate", nativeRateCell(path, qualityValueObject, rateStale, rateStale));

    const loss = createElement("div");
    loss.append(createElement("span", "cell-primary", formatDiagnosticMetric(
      path.loss_ppm, formatPpm, lossStale, path.loss_approximate === true
    )));
    loss.append(createElement("span", "cell-secondary", formatOptionalMetric(path.ecn_ppm, formatPpm, ecnStale)));
    loss.title = lossCellTitle(path, lossStale, ecnStale);
    appendCell(row, "Loss", loss);

    appendCell(row, "Quality", nativeQualityCell(path, qualityValueObject));

    const flight = createElement("div");
    flight.append(createElement("span", "cell-primary", formatOptionalMetric(path.queue_bytes, formatBytes, snapshotStale)));
    flight.append(createElement(
      "span",
      "cell-secondary",
      formatOptionalMetric(path.bytes_in_flight, formatBytes, snapshotStale) +
        " / " + formatOptionalMetric(path.inflight_limit_bytes, formatBytes, snapshotStale)
    ));
    flight.title = "Queue / native carrier flight / native limit";
    appendCell(row, "Flight", flight);

    const samples = createElement("div");
    samples.append(createElement("span", "cell-primary", formatOptionalMetric(path.confidence_ppm, formatPpm, rateStale)));
    samples.append(createElement(
      "span",
      "cell-secondary",
      formatOptionalMetric(path.data_sample_count, formatCount, rateStale) +
        " / " + formatOptionalMetric(path.data_sample_bytes, formatBytes, rateStale)
    ));
    samples.append(createElement(
      "span",
      "cell-secondary",
      formatOptionalMetric(effectiveAgeMs, formatDuration, false) +
        " / " + formatOptionalBit(path.app_limited)
    ));
    samples.title = [
      "Sender-direction confidence / samples and bytes / effective age and app-limited",
      "Sample direction: " + directionLabel(path.direction),
      "Freshness window: " + formatOptionalMetric(path.freshness_horizon_ms, formatDuration, false),
      "Metric age scope: " + (path.metric_age_scope ? titleCase(path.metric_age_scope) : "-"),
      "ACK-derived data observed: " + formatOptionalFlag(path.ack_derived_data_observed),
      "Loss observed: " + formatOptionalFlag(path.loss_observed),
      "ECN observed: " + formatOptionalFlag(path.ecn_observed),
      "App-limited: " + formatOptionalFlag(path.app_limited)
    ].join("\n");
    appendCell(row, "Evidence", samples);
    body.append(row);
  }

  function renderPeerPaths(body, empty, result, tableKey) {
    const paths = result ? asArray(result.paths) : [];
    body.replaceChildren();
    empty.hidden = paths.length !== 0;
    if (!result) return;
    sortedPathEntries(paths, result, tableKey, peerPathSortValue).forEach(function (entry) {
      appendPeerPathRow(body, entry.path, result, entry.quality);
    });
  }

  function peerOutboundMatches(item, group) {
    if (String(item.service || "") !== "mpp_outbound") return false;
    const serviceName = String(item.service_name || "");
    if (serviceName && group.outboundName) return serviceName === group.outboundName;
    return finiteNumber(item.service_index) === group.serviceIndex;
  }

  function overviewPeerOutboundGroups() {
    // Only MPP contexts contribute diagnostics indices, even with interleaved
    // direct outbounds. Every configured MPP outbound retains its own table.
    const configured = asArray(state.status.outbounds)
      .map(asObject)
      .filter(function (outbound) { return String(outbound.protocol || "") === "mpp"; });
    const sessions = asArray(asObject(state.status.diagnostics).peer_sessions).map(asObject);
    return configured.map(function (outbound, serviceIndex) {
      const name = String(outbound.name || "");
      const group = {
        key: name || "mpp_outbound:" + serviceIndex,
        name: name || "MPP outbound " + serviceIndex,
        outboundName: name,
        serviceIndex: serviceIndex,
        sessions: []
      };
      sessions.forEach(function (session) {
        if (peerOutboundMatches(session, group) && !group.sessions.some(function (entry) {
          return peerSessionKey(entry) === peerSessionKey(session);
        })) group.sessions.push(session);
      });
      group.peers = group.sessions.map(function (session) {
        return {
          session: session, result: newestCachedPeerResult(session),
          diagnostic: state.peerDiagnostics.get(peerSessionKey(session))
        };
      });
      return group;
    });
  }

  function renderOverviewPeerResult() {
    const groups = overviewPeerOutboundGroups();
    let connectedCount = 0;
    let sampleCount = 0;
    let failedCount = 0;
    const activeGroupKeys = new Set();
    elements.overviewPeerPathsList.replaceChildren();

    groups.forEach(function (group, groupIndex) {
      const peerTableKey = "overview-peer-outbound:" + group.key;
      let article = overviewPeerGroupNodes.get(group.key);
      const isNewArticle = !article;
      if (!article) {
        article = elements.overviewPeerPathGroupTemplate.content.firstElementChild.cloneNode(true);
        overviewPeerGroupNodes.set(group.key, article);
      }
      activeGroupKeys.add(group.key);
      const title = article.querySelector("[data-peer-outbound-title]");
      const context = article.querySelector("[data-peer-outbound-context]");
      const stateBadge = article.querySelector("[data-peer-outbound-state]");
      const body = article.querySelector("[data-peer-outbound-paths]");
      body.replaceChildren();
      const empty = article.querySelector("[data-peer-outbound-empty]");
      const emptyDetail = article.querySelector("[data-peer-outbound-empty-detail]");
      const titleId = "overview-peer-outbound-title-" + groupIndex;
      const contextId = "overview-peer-outbound-context-" + groupIndex;
      title.id = titleId;
      context.id = contextId;
      article.setAttribute("aria-labelledby", titleId);
      article.setAttribute("aria-describedby", contextId);
      title.textContent = group.name;

      const peers = group.peers;
      const peerResults = peers.filter(function (peer) { return peer.result !== null; });
      const resultsForContext = peerResults.map(function (peer) { return peer.result; });
      const failedPeers = peers.filter(function (peer) { return peerRefreshFailure(peer.diagnostic); });
      const groupFailedCount = failedPeers.length;
      connectedCount += group.sessions.length;
      sampleCount += peerResults.length;
      failedCount += groupFailedCount;

      const carriers = group.sessions.reduce(function (total, session) {
        return total + Math.max(0, finiteNumber(session.carrier_count));
      }, 0);
      const sessionText = group.sessions.length === 1
        ? "Session " + formatSessionId(group.sessions[0].session_id)
        : group.sessions.length + " authenticated sessions";
      const contextParts = group.sessions.length === 0
        ? ["No authenticated peer session"]
        : [sessionText, formatCount(carriers) + " carriers"];
      if (resultsForContext.length > 0) {
        const latest = resultsForContext.reduce(function (newest, item) {
          return finiteNumber(item.received_unix_ms) > finiteNumber(newest.received_unix_ms) ? item : newest;
        });
        contextParts.push(formatResidenceRelative(peerResultResidenceMs(latest)));
        if (peerResults.length < group.sessions.length) {
          contextParts.push(peerResults.length + "/" + group.sessions.length + " sampled");
        }
      }
      if (failedPeers.some(function (peer) { return peer.diagnostic.snapshot; })) {
        contextParts.push("last successful sample retained");
      }
      context.textContent = contextParts.join(" · ");

      const allResultsOk = peerResults.length > 0 && groupFailedCount === 0;
      const complete = peerResults.length === peers.length && peers.length > 0;
      const badgeKind = allResultsOk && complete ? "success"
        : peerResults.length > 0 || group.sessions.length > 0 ? "warning" : "neutral";
      stateBadge.className = "badge badge--" + badgeKind;
      if (peerResults.length === 0) stateBadge.textContent = "No sample";
      else if (peerResults.length === 1) stateBadge.textContent = titleCase(peerResults[0].result.code);
      else stateBadge.textContent = peerResults.length + " samples";
      if (groupFailedCount > 0) {
        stateBadge.textContent = peers.length === 1
          ? peerRefreshFailure(failedPeers[0].diagnostic) : groupFailedCount + " refreshes failed";
      }
      stateBadge.title = failedPeers.map(function (peer) {
        return peer.diagnostic.error || peerRefreshFailure(peer.diagnostic);
      }).join("; ");

      let pathCount = 0;
      const entries = [];
      peers.forEach(function (peer) {
        const peerResult = peer.result;
        if (!peerResult) return;
        const qualityTableKey = peerTableKey + ":quality:" + String(peer.session.session_id);
        entries.push.apply(
          entries,
          sortedPathEntries(asArray(peerResult.paths), peerResult, qualityTableKey, peerPathSortValue)
        );
      });
      sortTableEntries(entries, peerTableKey, peerPathSortValue).forEach(function (entry) {
        appendPeerPathRow(
          body,
          entry.path,
          entry.result,
          entry.quality
        );
        pathCount += 1;
      });
      empty.hidden = pathCount !== 0;
      if (pathCount === 0) {
        emptyDetail.textContent = group.sessions.length > 0
          ? "No peer path sample has been received for this outbound."
          : "No authenticated peer session is currently connected.";
      }
      if (isNewArticle) {
        bindSortableTable(body, peerTableKey, PEER_PATH_SORT_COLUMNS, function () {
          if (state.status) renderSelectedPeerResult();
        });
      }
      elements.overviewPeerPathsList.append(article);
    });

    Array.from(overviewPeerGroupNodes.entries()).forEach(function (entry) {
      const key = entry[0];
      const article = entry[1];
      if (activeGroupKeys.has(key)) return;
      const tableKey = "overview-peer-outbound:" + key;
      unbindSortableTable(tableKey, article.querySelector("table"));
      overviewPeerGroupNodes.delete(key);
      state.tableSorts.delete(tableKey);
    });

    elements.overviewPeerPathsEmpty.hidden = groups.length !== 0;
    if (groups.length === 0) {
      elements.overviewPeerContext.textContent = "No configured MPP outbound";
      elements.overviewPeerState.className = "badge badge--neutral";
      elements.overviewPeerState.textContent = "No outbounds";
      return;
    }

    const retainedAfterFailure = groups.some(function (group) {
      return group.peers.some(function (peer) {
        return peerRefreshFailure(peer.diagnostic) && peer.diagnostic.snapshot;
      });
    });
    elements.overviewPeerContext.textContent =
      formatCount(groups.length) + " configured MPP outbounds · " +
      formatCount(connectedCount) + " connected sessions · " +
      formatCount(sampleCount) + " peer samples" +
      (failedCount > 0 ? " · " + failedCount + " refreshes failed" : "") +
      (retainedAfterFailure ? "; last successful samples retained" : "");
    const allConnectedSampled = connectedCount > 0 && sampleCount === connectedCount && failedCount === 0;
    const someSampled = sampleCount > 0;
    elements.overviewPeerState.className = "badge " + (
      allConnectedSampled ? "badge--success" : someSampled || connectedCount > 0 ? "badge--warning" : "badge--neutral"
    );
    elements.overviewPeerState.textContent = connectedCount === 0
      ? "No connected peers"
      : failedCount > 0 ? (connectedCount === 1
        ? peerRefreshFailure(groups.flatMap(function (group) { return group.peers; })[0].diagnostic)
        : failedCount + " refreshes failed")
      : sampleCount + "/" + connectedCount + " sampled";
  }

  function renderPeerResult(result) {
    if (!result) {
      elements.peerResult.hidden = true;
      elements.peerResultSummary.replaceChildren();
      elements.peerPathsBody.replaceChildren();
      return;
    }
    elements.peerResult.hidden = false;
    elements.peerResultSummary.replaceChildren();
    appendMetric(elements.peerResultSummary, "Result", titleCase(result.code));
    appendMetric(elements.peerResultSummary, "Service", serviceLabel(result));
    appendMetric(elements.peerResultSummary, "Session", formatSessionId(result.session_id));
    appendMetric(elements.peerResultSummary, "Request", formatIdentifier(result.request_id));
    appendMetric(
      elements.peerResultSummary,
      "Received",
      formatResidenceRelative(peerResultResidenceMs(result))
    );

    renderPeerPaths(elements.peerPathsBody, elements.peerPathsEmpty, result, "peer-path-status");
  }

  async function requestPeerStatusForSession(session) {
    const key = peerSessionKey(session);
    const peer = state.peerDiagnostics.get(key);
    if (!peer || performance.now() < peer.nextRequestAt) return null;
    const authenticationGeneration = state.authenticationGeneration;
    // Object identity also fences retirement/restart followed by the same key.
    const current = function () {
      return authenticationGeneration === state.authenticationGeneration && state.peerDiagnostics.get(key) === peer;
    };
    const payload = {
      service: session.service,
      service_name: session.service_name,
      session_id: session.session_id
    };
    try {
      const result = await requestJson(PEER_ENDPOINT, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload)
      });
      if (!current()) return null;
      if (peerSessionKey(result) !== key) {
        throw new Error("Peer diagnostics response does not match the requested outbound session");
      }
      ingestPeerResult(result, Date.now(), 0);
      return result;
    } catch (error) {
      if (!current()) return null;
      peer.error = error && error.message ? error.message : "Peer diagnostics request failed";
      throw error;
    } finally {
      // Completion-based spacing also covers slow replies and failed requests.
      if (current()) peer.nextRequestAt = performance.now() + PEER_REQUEST_MIN_INTERVAL_MS;
    }
  }

  async function requestPeerStatuses(source, coordinated) {
    if (state.peerFetching || state.fetching || (state.refreshCycleRunning && !coordinated)) return;
    const sessions = asArray(asObject(asObject(state.status).diagnostics).peer_sessions)
      .map(asObject)
      .filter(function (session) { return String(session.service || "") === "mpp_outbound"; });
    const uniqueSessions = Array.from(new Map(sessions.map(function (session) {
      return [peerSessionKey(session), session];
    })).values());
    if (uniqueSessions.length === 0) return;

    state.peerFetching = true;
    elements.peerRequestState.setAttribute("aria-live", source === "manual" ? "polite" : "off");
    updateRefreshControls();
    elements.peerRequestState.className = "inline-status is-loading";
    elements.peerRequestState.textContent = "Refreshing " + uniqueSessions.length + " outbound peer sessions";
    const authenticationGeneration = state.authenticationGeneration;
    let received = 0;
    let failed = 0;
    try {
      // Requests remain serialized; each live session owns its own cooldown.
      for (const session of uniqueSessions) {
        if (state.authenticationRequired || authenticationGeneration !== state.authenticationGeneration) break;
        try {
          const result = await requestPeerStatusForSession(session);
          if (!result) continue;
          received += 1;
          renderSelectedPeerResult();
        } catch (error) {
          failed += 1;
          if (error instanceof HttpError && error.status === 401 && authenticationGeneration === state.authenticationGeneration) {
            handleUnauthorized("Authentication required for peer diagnostics");
            break;
          }
        }
      }
      elements.peerRequestState.className = failed > 0 ? "inline-status is-error" : "inline-status";
      elements.peerRequestState.textContent = received + "/" + uniqueSessions.length + " outbound peer sessions refreshed" +
        (received === 0 && failed === 0 ? "; current sample retained" : "");
      if (source === "manual") announce(elements.peerRequestState.textContent);
    } finally {
      state.peerFetching = false;
      if (state.status) renderDiagnostics();
      updateRefreshControls();
      runPendingAuthenticationRefresh();
    }
  }

  async function requestPeerStatus(source, coordinated) {
    if (state.peerFetching || state.fetching || (state.refreshCycleRunning && !coordinated)) return;
    const session = selectedPeerSession();
    if (!session) return;
    state.peerFetching = true;
    elements.peerRequestState.setAttribute("aria-live", source === "manual" ? "polite" : "off");
    updateRefreshControls();
    elements.peerRequestState.className = "inline-status is-loading";
    elements.peerRequestState.textContent = "Requesting current peer path status";
    const authenticationGeneration = state.authenticationGeneration;
    try {
      const result = await requestPeerStatusForSession(session);
      if (!result) {
        if (authenticationGeneration === state.authenticationGeneration) {
          elements.peerRequestState.className = "inline-status";
          elements.peerRequestState.textContent = "Current peer sample retained";
        }
        return;
      }
      elements.peerRequestState.className = "inline-status";
      elements.peerRequestState.textContent = "Peer response received " +
        formatResidenceRelative(peerResultResidenceMs(result));
      renderSelectedPeerResult();
      if (source === "manual") announce("Peer path status received");
    } catch (error) {
      if (
        error instanceof HttpError &&
        error.status === 401 &&
        authenticationGeneration === state.authenticationGeneration
      ) {
        handleUnauthorized("Authentication required for peer diagnostics");
      }
      elements.peerRequestState.className = "inline-status is-error";
      elements.peerRequestState.textContent = error && error.message ? error.message : "Peer diagnostics request failed";
      if (source === "manual") announce(elements.peerRequestState.textContent);
    } finally {
      state.peerFetching = false;
      if (state.status) renderDiagnostics();
      updateRefreshControls();
      runPendingAuthenticationRefresh();
    }
  }

  function switchTab(tabName, focusTab) {
    const tabs = Array.from(document.querySelectorAll("[role='tab'][data-tab]"));
    const selected = tabs.find(function (tab) { return tab.dataset.tab === tabName; }) || tabs[0];
    if (!selected) return;
    state.selectedTab = selected.dataset.tab;
    tabs.forEach(function (tab) {
      const active = tab === selected;
      tab.classList.toggle("is-active", active);
      tab.setAttribute("aria-selected", active ? "true" : "false");
      tab.tabIndex = active ? 0 : -1;
      const panel = byId(tab.getAttribute("aria-controls"));
      if (panel) panel.hidden = !active;
    });
    if (focusTab) selected.focus();
    if (state.selectedTab === "overview") {
      window.requestAnimationFrame(drawCharts);
    }
  }

  function handleTabKeydown(event) {
    const tabs = Array.from(document.querySelectorAll("[role='tab'][data-tab]"));
    const currentIndex = tabs.indexOf(event.currentTarget);
    if (currentIndex < 0) return;
    let nextIndex = null;
    if (event.key === "ArrowRight") nextIndex = (currentIndex + 1) % tabs.length;
    if (event.key === "ArrowLeft") nextIndex = (currentIndex - 1 + tabs.length) % tabs.length;
    if (event.key === "Home") nextIndex = 0;
    if (event.key === "End") nextIndex = tabs.length - 1;
    if (nextIndex === null) return;
    event.preventDefault();
    switchTab(tabs[nextIndex].dataset.tab, true);
  }

  function niceMaximum(value, integerOnly) {
    const maximum = Math.max(integerOnly ? 1 : 0.001, value);
    const exponent = Math.floor(Math.log10(maximum));
    const magnitude = Math.pow(10, exponent);
    const normalized = maximum / magnitude;
    let step;
    if (normalized <= 1) step = 1;
    else if (normalized <= 2) step = 2;
    else if (normalized <= 5) step = 5;
    else step = 10;
    const result = step * magnitude;
    if (!integerOnly) return result;
    // Four equal grid intervals need an integer multiple of four; otherwise
    // rounded flow labels can repeat even though the grid lines differ.
    return Math.ceil(Math.max(4, result) / 4) * 4;
  }

  function prepareCanvas(canvas) {
    const frame = canvas.parentElement;
    const rect = frame.getBoundingClientRect();
    const width = Math.max(280, Math.floor(rect.width));
    const height = Math.max(180, Math.floor(rect.height));
    const dpr = Math.min(2, Math.max(1, window.devicePixelRatio || 1));
    const targetWidth = Math.floor(width * dpr);
    const targetHeight = Math.floor(height * dpr);
    if (canvas.width !== targetWidth || canvas.height !== targetHeight) {
      canvas.width = targetWidth;
      canvas.height = targetHeight;
    }
    const context = canvas.getContext("2d");
    context.setTransform(dpr, 0, 0, dpr, 0, 0);
    context.clearRect(0, 0, width, height);
    return { context: context, width: width, height: height };
  }

  function drawLineChart(canvas, samples, series, options) {
    const surface = prepareCanvas(canvas);
    const context = surface.context;
    const width = surface.width;
    const height = surface.height;
    let maximumValue = 0;
    series.forEach(function (line) {
      samples.forEach(function (sample) {
        maximumValue = Math.max(maximumValue, Math.max(0, finiteNumber(line.value(sample))));
      });
    });
    const maximum = niceMaximum(maximumValue, options.integerOnly);
    context.font = "11px ui-sans-serif, system-ui, sans-serif";
    const axisWidth = Math.ceil(context.measureText(options.axisLabel(maximum)).width);
    const padding = { top: 14, right: 12, bottom: 29, left: Math.max(50, axisWidth + 10) };
    const plotWidth = Math.max(1, width - padding.left - padding.right);
    const plotHeight = Math.max(1, height - padding.top - padding.bottom);

    context.fillStyle = "#ffffff";
    context.fillRect(0, 0, width, height);
    context.textBaseline = "middle";
    context.lineWidth = 1;

    for (let grid = 0; grid <= 4; grid += 1) {
      const ratio = grid / 4;
      const y = padding.top + plotHeight * ratio;
      const axisValue = maximum * (1 - ratio);
      context.beginPath();
      context.strokeStyle = grid === 4 ? "#b8c3ce" : "#e4e9ee";
      context.moveTo(padding.left, Math.round(y) + 0.5);
      context.lineTo(width - padding.right, Math.round(y) + 0.5);
      context.stroke();
      context.fillStyle = "#6b7885";
      context.textAlign = "right";
      context.fillText(options.axisLabel(axisValue), padding.left - 7, y);
    }

    const firstTime = samples.length > 0 ? finiteNumber(samples[0].timestamp_unix_ms) : 0;
    const lastTime = samples.length > 0 ? finiteNumber(samples[samples.length - 1].timestamp_unix_ms) : 0;
    context.fillStyle = "#6b7885";
    context.textBaseline = "bottom";
    context.textAlign = "left";
    context.fillText(firstTime ? formatWallTime(firstTime) : "--", padding.left, height - 3);
    context.textAlign = "right";
    context.fillText(lastTime ? formatWallTime(lastTime) : "--", width - padding.right, height - 3);

    const layout = {
      width: width,
      height: height,
      plotLeft: padding.left,
      plotRight: width - padding.right,
      firstTime: firstTime,
      lastTime: lastTime
    };
    if (samples.length === 0) return layout;
    const timeSpan = Math.max(1, lastTime - firstTime);
    function sampleX(sample) {
      const timestamp = finiteNumber(sample.timestamp_unix_ms);
      const ratio = samples.length === 1 ? 1 : (timestamp - firstTime) / timeSpan;
      return padding.left + Math.max(0, Math.min(1, ratio)) * plotWidth;
    }
    function sampleY(line, sample) {
      const value = Math.max(0, finiteNumber(line.value(sample)));
      return padding.top + plotHeight - Math.min(1, value / maximum) * plotHeight;
    }
    series.forEach(function (line) {
      context.beginPath();
      context.lineWidth = 2;
      context.lineJoin = "round";
      context.lineCap = "round";
      context.strokeStyle = line.color;
      samples.forEach(function (sample, index) {
        const x = sampleX(sample);
        const y = sampleY(line, sample);
        if (index === 0) context.moveTo(x, y);
        else context.lineTo(x, y);
      });
      context.stroke();
      if (samples.length === 1) {
        context.beginPath();
        context.fillStyle = line.color;
        context.arc(sampleX(samples[0]), sampleY(line, samples[0]), 3, 0, Math.PI * 2);
        context.fill();
      }
    });
    if (options.selectedTimestamp !== null && options.selectedTimestamp !== undefined) {
      const selectedIndex = nearestChartSampleIndex(samples, options.selectedTimestamp);
      if (selectedIndex >= 0) {
        const selected = samples[selectedIndex];
        const x = sampleX(selected);
        context.beginPath();
        context.lineWidth = 1;
        context.strokeStyle = "#425466";
        context.setLineDash([3, 3]);
        context.moveTo(Math.round(x) + 0.5, padding.top);
        context.lineTo(Math.round(x) + 0.5, padding.top + plotHeight);
        context.stroke();
        context.setLineDash([]);
        series.forEach(function (line) {
          context.beginPath();
          context.fillStyle = "#ffffff";
          context.strokeStyle = line.color;
          context.lineWidth = 2;
          context.arc(x, sampleY(line, selected), 4, 0, Math.PI * 2);
          context.fill();
          context.stroke();
        });
      }
    }
    return layout;
  }

  function compactTrendSample(sample) {
    const value = asObject(sample);
    const timestamp = finiteNumber(value.timestamp_unix_ms);
    if (timestamp <= 0) return null;
    return {
      timestamp_unix_ms: timestamp,
      to_peer_bps: unsignedDecimal(value.to_peer_bps),
      from_peer_bps: unsignedDecimal(value.from_peer_bps),
      to_peer_bytes: unsignedDecimal(value.to_peer_bytes),
      from_peer_bytes: unsignedDecimal(value.from_peer_bytes),
      active_flows: unsignedDecimal(value.active_flows)
    };
  }

  function totalTrafficPlot(samples) {
    if (samples.length === 0) {
      return { samples: [], axisLabel: formatChartBytes };
    }
    let baseline = null;
    samples.forEach(function (sample) {
      [sample.to_peer_bytes, sample.from_peer_bytes].forEach(function (value) {
        const amount = unsignedBigInt(value);
        baseline = baseline === null || amount < baseline ? amount : baseline;
      });
    });
    let maximumOffset = 0n;
    samples.forEach(function (sample) {
      [sample.to_peer_bytes, sample.from_peer_bytes].forEach(function (value) {
        const offset = unsignedBigInt(value) - baseline;
        if (offset > maximumOffset) maximumOffset = offset;
      });
    });
    let scale = 1n;
    const maximumPlotInteger = 1000000000000n;
    while (maximumOffset / scale > maximumPlotInteger) scale *= 1024n;
    const scaleNumber = Number(scale);
    function plottedOffset(value) {
      const offset = unsignedBigInt(value) - baseline;
      return Number(offset / scale) + Number(offset % scale) / scaleNumber;
    }
    return {
      samples: samples.map(function (sample) {
        return {
          timestamp_unix_ms: sample.timestamp_unix_ms,
          to_peer_bytes: plottedOffset(sample.to_peer_bytes),
          from_peer_bytes: plottedOffset(sample.from_peer_bytes)
        };
      }),
      axisLabel: function (value) {
        const plotted = BigInt(Math.max(0, Math.round(finiteNumber(value))));
        return formatBytes((baseline + plotted * scale).toString());
      }
    };
  }

  function nearestChartSampleIndex(samples, timestamp) {
    if (samples.length === 0) return -1;
    const target = finiteNumber(timestamp);
    let low = 0;
    let high = samples.length - 1;
    while (low < high) {
      const middle = Math.floor((low + high) / 2);
      if (finiteNumber(samples[middle].timestamp_unix_ms) < target) low = middle + 1;
      else high = middle;
    }
    if (low === 0) return 0;
    const before = finiteNumber(samples[low - 1].timestamp_unix_ms);
    const after = finiteNumber(samples[low].timestamp_unix_ms);
    return target - before <= after - target ? low - 1 : low;
  }

  function reconcileChartSelection() {
    const samples = state.chartSamples;
    if (samples.length === 0) {
      state.selectedChartTimestamp = null;
      return;
    }
    if (!state.chartSelectionTouched || state.selectedChartTimestamp === null) {
      state.selectedChartTimestamp = samples[samples.length - 1].timestamp_unix_ms;
      return;
    }
    const index = nearestChartSampleIndex(samples, state.selectedChartTimestamp);
    if (samples[index].timestamp_unix_ms !== state.selectedChartTimestamp) {
      state.selectedChartTimestamp = samples[samples.length - 1].timestamp_unix_ms;
      state.chartSelectionTouched = false;
    }
  }

  function selectChartSample(index, touched) {
    if (index < 0 || index >= state.chartSamples.length) return;
    const timestamp = state.chartSamples[index].timestamp_unix_ms;
    const changed = state.selectedChartTimestamp !== timestamp;
    state.selectedChartTimestamp = timestamp;
    if (touched) state.chartSelectionTouched = index !== state.chartSamples.length - 1;
    if (changed) window.requestAnimationFrame(drawCharts);
  }

  function selectedChartSample() {
    const index = nearestChartSampleIndex(state.chartSamples, state.selectedChartTimestamp);
    return index < 0 ? null : state.chartSamples[index];
  }

  function renderChartDetails(speedMode) {
    const sample = selectedChartSample();
    if (!sample) {
      replaceText(elements.trafficChartDetail, "Waiting for a traffic sample");
      replaceText(elements.flowsChartDetail, "Waiting for a flow sample");
      return;
    }
    const timestamp = formatChartTimestamp(sample.timestamp_unix_ms);
    const trafficDetail = speedMode
      ? timestamp + " · Upload " + sample.to_peer_bps + " bps (" + formatByteSpeed(sample.to_peer_bps) +
        ") · Download " + sample.from_peer_bps + " bps (" + formatByteSpeed(sample.from_peer_bps) + ")"
      : timestamp + " · Uploaded " + sample.to_peer_bytes + " B (" + formatBytes(sample.to_peer_bytes) +
        ") · Downloaded " + sample.from_peer_bytes + " B (" + formatBytes(sample.from_peer_bytes) + ")";
    replaceText(elements.trafficChartDetail, trafficDetail);
    replaceText(elements.flowsChartDetail, timestamp + " · Active flows " + sample.active_flows);
  }

  function selectChartSampleAtPointer(canvas, event) {
    const layout = state.chartLayouts.get(canvas.id);
    if (!layout || state.chartSamples.length === 0) return;
    const rect = canvas.getBoundingClientRect();
    if (rect.width <= 0) return;
    const cssX = (event.clientX - rect.left) * (layout.width / rect.width);
    const plotWidth = Math.max(1, layout.plotRight - layout.plotLeft);
    const ratio = Math.max(0, Math.min(1, (cssX - layout.plotLeft) / plotWidth));
    const timestamp = layout.firstTime + ratio * Math.max(0, layout.lastTime - layout.firstTime);
    selectChartSample(nearestChartSampleIndex(state.chartSamples, timestamp), true);
  }

  function bindChartInteraction(canvas) {
    let touchStart = null;
    canvas.addEventListener("pointermove", function (event) {
      if (event.pointerType === "mouse" || event.pointerType === "pen") {
        selectChartSampleAtPointer(canvas, event);
      }
    });
    canvas.addEventListener("pointerleave", function (event) {
      if (
        (event.pointerType === "mouse" || event.pointerType === "pen") &&
        state.chartSamples.length > 0
      ) {
        state.chartSelectionTouched = false;
        selectChartSample(state.chartSamples.length - 1, false);
      }
    });
    canvas.addEventListener("pointerdown", function (event) {
      if (event.pointerType === "mouse") {
        selectChartSampleAtPointer(canvas, event);
        return;
      }
      touchStart = { pointerId: event.pointerId, x: event.clientX, y: event.clientY };
    });
    canvas.addEventListener("pointerup", function (event) {
      if (
        touchStart && touchStart.pointerId === event.pointerId &&
        Math.hypot(event.clientX - touchStart.x, event.clientY - touchStart.y) <= 10
      ) {
        selectChartSampleAtPointer(canvas, event);
      }
      touchStart = null;
    });
    canvas.addEventListener("pointercancel", function () { touchStart = null; });
    canvas.addEventListener("focus", function () {
      if (state.selectedChartTimestamp === null && state.chartSamples.length > 0) {
        selectChartSample(state.chartSamples.length - 1, false);
      }
    });
    canvas.addEventListener("keydown", function (event) {
      const samples = state.chartSamples;
      if (samples.length === 0) return;
      let index = nearestChartSampleIndex(samples, state.selectedChartTimestamp);
      if (event.key === "ArrowLeft") index = Math.max(0, index - 1);
      else if (event.key === "ArrowRight") index = Math.min(samples.length - 1, index + 1);
      else if (event.key === "Home") index = 0;
      else if (event.key === "End") index = samples.length - 1;
      else return;
      event.preventDefault();
      selectChartSample(index, true);
    });
  }

  function trimChartSamples() {
    if (state.chartWindowMs === 0 || state.chartSamples.length === 0) return;
    const newest = state.chartSamples[state.chartSamples.length - 1].timestamp_unix_ms;
    const cutoff = newest - state.chartWindowMs;
    let removeCount = 0;
    while (
      removeCount < state.chartSamples.length &&
      state.chartSamples[removeCount].timestamp_unix_ms < cutoff
    ) {
      removeCount += 1;
    }
    if (removeCount > 0) {
      state.chartSamples.slice(0, removeCount).forEach(function (sample) {
        state.chartSampleTimestamps.delete(sample.timestamp_unix_ms);
      });
      state.chartSamples.splice(0, removeCount);
    }
    reconcileChartSelection();
  }

  function mergeChartSamples(samples) {
    let requiresSort = false;
    let newest = state.chartSamples.length > 0
      ? state.chartSamples[state.chartSamples.length - 1].timestamp_unix_ms
      : 0;
    asArray(samples).forEach(function (sample) {
      const compact = compactTrendSample(sample);
      if (!compact || state.chartSampleTimestamps.has(compact.timestamp_unix_ms)) return;
      if (compact.timestamp_unix_ms < newest) requiresSort = true;
      newest = Math.max(newest, compact.timestamp_unix_ms);
      state.chartSamples.push(compact);
      state.chartSampleTimestamps.add(compact.timestamp_unix_ms);
    });
    if (requiresSort) {
      state.chartSamples.sort(function (left, right) {
        return left.timestamp_unix_ms - right.timestamp_unix_ms;
      });
    }
    trimChartSamples();
    reconcileChartSelection();
  }

  function chartWindowName() {
    if (state.chartWindowMs === 0) return "all retained history";
    if (state.chartWindowMs === 900000) return "15 minutes";
    if (state.chartWindowMs === 3600000) return "1 hour";
    if (state.chartWindowMs === 21600000) return "6 hours";
    return "24 hours";
  }

  function chartWindowAdjective() {
    if (state.chartWindowMs === 900000) return "15-minute";
    if (state.chartWindowMs === 3600000) return "1-hour";
    if (state.chartWindowMs === 21600000) return "6-hour";
    return "24-hour";
  }

  function renderChartWindowLabel() {
    const samples = state.chartSamples;
    const count = samples.length;
    let label;
    if (state.chartWindowMs === 0) {
      label = "All retained history";
    } else {
      const span = count > 1
        ? samples[count - 1].timestamp_unix_ms - samples[0].timestamp_unix_ms
        : 0;
      label = span >= state.chartWindowMs * 0.99
        ? "Last " + chartWindowName()
        : "Building " + chartWindowAdjective() + " history";
    }
    const detail = label + " · " + formatCount(count) + (count === 1 ? " point" : " points");
    replaceText(elements.trafficChartWindow, detail);
    replaceText(elements.flowsChartWindow, detail);
  }

  function drawCharts() {
    if (!state.status || state.selectedTab !== "overview") return;
    const trends = state.chartSamples;
    renderChartWindowLabel();
    const speedMode = state.trafficChartMode === "speed";
    const totalPlot = speedMode ? null : totalTrafficPlot(trends);
    const trafficTrends = speedMode ? trends : totalPlot.samples;
    const trafficHasData = trends.length > 0;
    elements.trafficChartEmpty.hidden = trafficHasData;
    elements.flowsChartEmpty.hidden = trends.length > 0;
    replaceText(elements.trafficChartTitle, speedMode ? "Transfer speed" : "Total traffic");
    elements.chartModeSpeed.classList.toggle("is-active", speedMode);
    elements.chartModeSpeed.setAttribute("aria-pressed", speedMode ? "true" : "false");
    elements.chartModeTotal.classList.toggle("is-active", !speedMode);
    elements.chartModeTotal.setAttribute("aria-pressed", speedMode ? "false" : "true");
    const trafficLayout = drawLineChart(
      elements.trafficChart,
      trafficTrends,
      [
        {
          color: "#2563b9",
          value: function (sample) { return speedMode ? sample.to_peer_bps : sample.to_peer_bytes; }
        },
        {
          color: "#198754",
          value: function (sample) { return speedMode ? sample.from_peer_bps : sample.from_peer_bytes; }
        }
      ],
      {
        integerOnly: false,
        axisLabel: speedMode ? formatChartSpeed : totalPlot.axisLabel,
        selectedTimestamp: state.selectedChartTimestamp
      }
    );
    const flowsLayout = drawLineChart(
      elements.flowsChart,
      trends,
      [{ color: "#a45b08", value: function (sample) { return sample.active_flows; } }],
      {
        integerOnly: true,
        axisLabel: function (value) { return Math.round(value).toString(); },
        selectedTimestamp: state.selectedChartTimestamp
      }
    );
    state.chartLayouts.set(elements.trafficChart.id, trafficLayout);
    state.chartLayouts.set(elements.flowsChart.id, flowsLayout);
    renderChartDetails(speedMode);
    const rates = asObject(asObject(state.status.traffic).rates);
    const total = asObject(asObject(state.status.traffic).total);
    elements.trafficChart.setAttribute("aria-label", speedMode
      ? "Transfer speed history. Current upload " + formatByteSpeed(rates.to_peer_bps) +
        ", download " + formatByteSpeed(rates.from_peer_bps) + "."
      : "Total traffic history. Uploaded " + formatBytes(total.to_peer_bytes) +
        ", downloaded " + formatBytes(total.from_peer_bytes) + ".");
    elements.flowsChart.setAttribute(
      "aria-label",
      "Active flow history. Current active flows " + formatCount(asObject(state.status.summary).active_flows) + "."
    );
  }

  function cancelAutoRefresh() {
    if (state.refreshTimer !== null) {
      window.clearTimeout(state.refreshTimer);
      state.refreshTimer = null;
    }
  }

  function scheduleAutoRefresh() {
    cancelAutoRefresh();
    if (state.refreshIntervalMs === 0) return;
    state.refreshTimer = window.setTimeout(async function () {
      state.refreshTimer = null;
      if (!document.hidden && !state.authenticationRequired) {
        await refreshDashboard("poll");
      }
      scheduleAutoRefresh();
    }, state.refreshIntervalMs);
  }

  async function refreshNow(source) {
    cancelAutoRefresh();
    try {
      await refreshDashboard(source);
    } finally {
      scheduleAutoRefresh();
    }
  }

  async function requestPeerStatusNow() {
    cancelAutoRefresh();
    try {
      await requestPeerStatus("manual", false);
    } finally {
      scheduleAutoRefresh();
    }
  }

  function selectRefreshInterval(value) {
    state.refreshIntervalMs = normalizeRefreshInterval(value);
    elements.refreshInterval.value = String(state.refreshIntervalMs);
    storeRefreshInterval(state.refreshIntervalMs);
    scheduleAutoRefresh();
    updateConnectionState();
    announce(
      state.refreshIntervalMs === 0
        ? "Auto refresh disabled"
        : "Auto refresh set to " + String(state.refreshIntervalMs / 1000) + " seconds"
    );
  }

  function selectChartWindow(value) {
    state.chartWindowMs = normalizeChartWindow(value);
    elements.chartWindow.value = String(state.chartWindowMs);
    storeChartWindow(state.chartWindowMs);
    trimChartSamples();
    window.requestAnimationFrame(drawCharts);
    announce(
      state.chartWindowMs === 0
        ? "Chart history set to retain all available samples"
        : "Chart history set to " + chartWindowName()
    );
  }

  function selectTrafficChartMode(mode) {
    state.trafficChartMode = mode === "total" ? "total" : "speed";
    window.requestAnimationFrame(drawCharts);
    announce(state.trafficChartMode === "speed" ? "Showing transfer speed" : "Showing total traffic");
  }

  function bindPathTableSorting() {
    bindSortableTable(
      elements.pathsBody,
      "path-inventory",
      LOCAL_PATH_SORT_COLUMNS,
      function () { if (state.status) renderPaths(); }
    );
    bindSortableTable(
      elements.peerPathsBody,
      "peer-path-status",
      PEER_PATH_SORT_COLUMNS,
      function () { if (state.status) renderSelectedPeerResult(); }
    );
  }

  function bindEvents() {
    bindPathTableSorting();
    [
      [elements.trafficBreakdownBody, "traffic-breakdown", renderTrafficBreakdown],
      [elements.admissionBody, "admission", renderAdmission],
      [elements.inboundServicesBody, "inbound-services", renderServiceInventories],
      [elements.tunL3ServicesBody, "tun-l3-services", renderServiceInventories],
      [elements.outboundServicesBody, "outbound-services", renderServiceInventories],
      [elements.overviewConnectionsBody, "overview-connections", renderOverviewConnections],
      [elements.overviewBalancersBody, "overview-balancers", renderOverviewBalancers],
      [elements.overviewSessionsBody, "overview-sessions", renderOverviewSessions],
      [elements.sessionsBody, "sessions", renderSessions],
      [elements.flowsBody, "connections", renderSessions]
    ].forEach(function (entry) {
      bindDataTable(entry[0], entry[1], function () { if (state.status) entry[2](); });
    });
    Array.from(document.querySelectorAll("[role='tab'][data-tab]")).forEach(function (tab) {
      tab.addEventListener("click", function () { switchTab(tab.dataset.tab, false); });
      tab.addEventListener("keydown", handleTabKeydown);
    });
    elements.refreshButton.addEventListener("click", function () { refreshNow("manual"); });
    elements.refreshInterval.addEventListener("change", function () {
      selectRefreshInterval(elements.refreshInterval.value);
    });
    elements.chartWindow.addEventListener("change", function () {
      selectChartWindow(elements.chartWindow.value);
    });
    elements.chartModeSpeed.addEventListener("click", function () {
      selectTrafficChartMode("speed");
    });
    elements.chartModeTotal.addEventListener("click", function () {
      selectTrafficChartMode("total");
    });
    bindChartInteraction(elements.trafficChart);
    bindChartInteraction(elements.flowsChart);
    elements.accessButton.addEventListener("click", function () {
      showAuthDialog(state.bearerToken ? "Replace the bearer token saved for this dashboard address." : "Enter the token configured for this endpoint.");
    });
    elements.sidebarToggle.addEventListener("click", toggleNavigation);
    elements.pathUnderlayFilter.addEventListener("change", renderPaths);
    elements.pathStateFilter.addEventListener("change", renderPaths);
    elements.balancerList.addEventListener("click", function (event) {
      const button = event.target.closest("button[data-balancer-action]");
      if (button && elements.balancerList.contains(button)) applyBalancerAction(button);
    });
    elements.sessionFilter.addEventListener("input", renderSessions);
    elements.peerSessionSelect.addEventListener("change", function () {
      state.selectedPeerSessionKey = elements.peerSessionSelect.value;
      renderSelectedPeerResult();
    });
    elements.peerRequestButton.addEventListener("click", requestPeerStatusNow);

    elements.authForm.addEventListener("submit", function (event) {
      event.preventDefault();
      const token = elements.tokenInput.value;
      if (!token) {
        elements.authError.textContent = "A token is required.";
        elements.tokenInput.focus();
        return;
      }
      state.bearerToken = token;
      state.tokenPersistencePending = true;
      state.authenticationGeneration += 1;
      state.authenticationRefreshPending = true;
      state.authenticationRequired = false;
      state.peerDiagnostics.clear();
      state.trafficSamples = null;
      if (state.status) renderSelectedPeerResult();
      closeAuthDialog();
      runPendingAuthenticationRefresh();
    });
    elements.forgetTokenButton.addEventListener("click", function () {
      clearToken();
      state.authenticationRequired = false;
      closeAuthDialog();
      announce("Stored management token removed");
      refreshNow("manual");
    });
    elements.authCancelButton.addEventListener("click", closeAuthDialog);
    elements.authDialog.addEventListener("close", function () {
      elements.tokenInput.value = "";
      elements.authError.textContent = "";
    });
    elements.authDialog.addEventListener("cancel", function () {
      elements.tokenInput.value = "";
      elements.authError.textContent = "";
    });

    document.addEventListener("visibilitychange", function () {
      if (
        state.refreshIntervalMs !== 0 &&
        !document.hidden &&
        !state.authenticationRequired
      ) {
        refreshNow("visibility");
      }
    });

    if ("ResizeObserver" in window) {
      const observer = new ResizeObserver(function () {
        if (state.selectedTab === "overview") window.requestAnimationFrame(drawCharts);
      });
      observer.observe(elements.trafficChart.parentElement);
      observer.observe(elements.flowsChart.parentElement);
    } else {
      window.addEventListener("resize", function () { window.requestAnimationFrame(drawCharts); });
    }
  }

  function startClock() {
    window.setInterval(function () {
      if (!document.hidden) {
        updateConnectionState();
        if (state.status) {
          document.querySelectorAll("[data-traffic-speed]").forEach(updateTrafficSpeedCell);
          elements.overviewTimestamp.textContent = "Sample " + formatWallTime(state.status.generated_unix_ms) + " / " + formatResidenceRelative(statusResidenceMs());
          if (state.selectedTab === "overview") renderOverviewPaths();
          if (state.selectedTab === "paths") renderPaths();
        }
        if (state.status && !elements.peerResult.hidden) {
          renderSelectedPeerResult();
        }
      }
    }, 1000);
  }

  function initialize() {
    bindEvents();
    renderNavigationState();
    elements.refreshInterval.value = String(state.refreshIntervalMs);
    elements.chartWindow.value = String(state.chartWindowMs);
    switchTab("overview", false);
    updateConnectionState();
    refreshNow("initial");
    startClock();
  }

  initialize();
})();

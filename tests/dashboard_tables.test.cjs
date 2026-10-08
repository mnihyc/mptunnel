"use strict";

// Exercise production sampling, grouping and table rendering without copying
// their implementations. Browser checks cover real headers, focus and layout.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const { test } = require("node:test");

class Element {
  constructor() { this.children = []; this.dataset = {}; this.value = ""; this.classList = { add() {}, remove() {}, toggle() {} }; }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.children = nodes; this.text = ""; }
  set textContent(value) { this.text = String(value); this.children = []; }
  get textContent() { return (this.text || "") + this.children.map(node => node.textContent).join(""); }
  setAttribute() {}
  removeAttribute() {}
}

function harness() {
  const clock = { now: 100000 };
  const elements = new Map();
  const source = fs.readFileSync("assets/dashboard/dashboard.js", "utf8");
  const end = "  initialize();\n})();";
  assert.ok(source.includes(end));
  const context = vm.createContext({
    document: {
      getElementById(id) { if (!elements.has(id)) elements.set(id, new Element()); return elements.get(id); },
      createElement() { return new Element(); }
    }, Node: Element,
    window: { localStorage: { getItem() { return null; } }, sessionStorage: { getItem() { return null; } }, setTimeout(fn) { fn(); } },
    Date: { now: () => clock.now }, performance: { now: () => clock.now }
  });
  vm.runInContext(source.replace(end, `  globalThis.app = {
    state, elements, ingestTrafficSamples, flowTrafficRates, flowTrafficKey,
    createConnectionRow, overviewLocalPathGroups, renderOverviewConnections,
    renderServiceInventories, renderTrafficBreakdown, cycleTableSort, updateTrafficSpeedCell
  };\n})();`), context);
  return {
    ...context.app, clock,
    sample(status) { this.state.status = status; this.state.lastReceivedAt = clock.now; this.ingestTrafficSamples(status); },
    rates(flow) { return Array.from(this.state.trafficSamples.rates.get(this.flowTrafficKey(flow))); }
  };
}

function flow(id, upload, download, extra = {}) {
  return { flow_id: id, flow_kind: "reliable", network: "tcp", inbound: "socks", inbound_kind: "local",
    source: "127.0.0.1:1234", source_kind: "local_peer", outbound: "north", age_ms: 1000, idle_ms: 0,
    io: { to_peer_bytes: String(upload), from_peer_bytes: String(download), to_peer_packets: "10", from_peer_packets: "20" }, ...extra };
}

function status(uptime, flows, extra = {}) {
  return { started_unix_ms: 1, uptime_ms: uptime, flows, diagnostics: {},
    traffic: { reliable: { io: { to_peer_bytes: "0", from_peer_bytes: "0" }, flows: {} }, datagram: { io: { to_peer_bytes: "0", from_peer_bytes: "0" }, flows: {} } },
    local_inbounds: [{ name: "socks", protocol: "socks5", listen: [] }],
    outbounds: [{ name: "north", protocol: "mpp" }], summary: {}, ...extra };
}

function cell(row, label) { return row.children.find(child => child.dataset.label === label); }

test("traffic deltas retain u64 precision and separate direction, packets and speed", () => {
  const h = harness();
  const large = 18446744073700000000n;
  const first = flow("1", large, large);
  h.sample(status(1000, [first]));
  assert.deepEqual(h.rates(first), [null, null]);
  const second = flow("1", large + 125n, large + 250n);
  h.sample(status(2000, [second]));
  assert.deepEqual(h.rates(second), [1000, 2000]);
  const row = h.createConnectionRow(second);
  assert.equal(row.children.length, 12);
  assert.equal(cell(row, "Upload").sortValue[0], large + 125n);
  assert.match(cell(row, "Upload").textContent, /10 pkt$/);
  assert.match(cell(row, "Download").textContent, /20 pkt$/);
  assert.equal(cell(row, "Upload speed").textContent, "125 B/s");
  assert.equal(cell(row, "Download speed").textContent, "250 B/s");
});

test("duplicate snapshots, wall-clock jumps and rerenders cannot renew or consume speeds", () => {
  const h = harness();
  h.sample(status(1000, [flow("1", 100, 100)]));
  const sample = status(2000, [flow("1", 225, 350)]);
  h.sample(sample);
  const observation = h.state.trafficSamples;
  h.clock.now += 10000;
  h.sample({ ...sample, generated_unix_ms: 999999999 });
  assert.equal(h.state.trafficSamples, observation);
  const row = h.createConnectionRow(sample.flows[0]);
  h.updateTrafficSpeedCell(cell(row, "Upload speed"));
  assert.equal(cell(row, "Upload speed").textContent, "~125 B/s");
  for (let i = 0; i < 3; i++) {
    h.cycleTableSort("overview-connections", 10, "Upload speed");
    h.renderOverviewConnections();
    assert.equal(h.state.trafficSamples, observation);
  }
  assert.equal(h.state.tableSorts.has("overview-connections"), false);
  h.state.trafficSamples = null; // Authentication changes discard the owner.
  h.updateTrafficSpeedCell(cell(row, "Upload speed"));
  assert.equal(cell(row, "Upload speed").textContent, "-", "detached cells cannot revive a discarded sample");
});

test("resets and missing directions are unknown, runtime restart and departure discard baselines", () => {
  const h = harness();
  h.sample(status(1000, [flow("1", 1000, 1000), flow("2", 500, 500)]));
  const current = flow("1", 50, 1250);
  h.sample(status(2000, [current]));
  assert.deepEqual(h.rates(current), [null, 2000]);
  assert.equal(h.state.trafficSamples.counters.has(h.flowTrafficKey(flow("2", 0, 0))), false);
  const missing = flow("1", 100, 1500);
  delete missing.io.from_peer_bytes;
  h.sample(status(3000, [missing]));
  assert.deepEqual(h.rates(missing), [400, null]);
  h.sample(status(4000, [flow("1", 200, 1600)]));
  assert.deepEqual(h.rates(current), [800, null], "an absent prior counter cannot fabricate a delta");
  h.sample(status(100, [current], { started_unix_ms: 2 }));
  assert.deepEqual(h.rates(current), [null, null]);
  h.sample(status(50, [current], { started_unix_ms: 2 }));
  assert.deepEqual(h.rates(current), [null, null], "backward sample time cannot produce speed");
});

test("service speed sums matched flows without subtracting departed totals and marks partial coverage", () => {
  const h = harness();
  h.sample(status(1000, [flow("1", 1000, 1000), flow("2", 100000, 100000)]));
  h.sample(status(2000, [flow("1", 1250, 1500), flow("3", 999, 999)]));
  h.renderServiceInventories();
  for (const body of [h.elements.inboundServicesBody, h.elements.outboundServicesBody]) {
    assert.equal(cell(body.children[0], "Upload speed").textContent, "250 B/s*");
    assert.equal(cell(body.children[0], "Download speed").textContent, "500 B/s*");
    assert.match(cell(body.children[0], "Upload speed").title, /Matched flows: 1\/2/);
  }
  h.sample(status(3000, [flow("1", 1250, 1500)]));
  h.renderServiceInventories();
  assert.equal(cell(h.elements.inboundServicesBody.children[0], "Upload speed").textContent, "0 B/s");
  h.state.status.diagnostics.active_flow_detail_overflow = "1";
  h.renderServiceInventories();
  assert.equal(cell(h.elements.inboundServicesBody.children[0], "Upload speed").textContent, "0 B/s*");
});

test("numeric total and speed sorts keep unknowns last and preserve default order on third click", () => {
  const h = harness();
  h.sample(status(1000, [flow("10", 0, 0), flow("2", 0, 0)]));
  h.sample(status(2000, [flow("10", 1000, 100), flow("2", 100, 1000), flow("1", 10000, 0)]));
  const ids = () => Array.from(h.elements.overviewConnectionsBody.children, row => cell(row, "Connection").sortValue[0]);
  h.cycleTableSort("overview-connections", 11, "Download speed");
  h.renderOverviewConnections();
  assert.deepEqual(ids(), ["10", "2", "1"]);
  h.cycleTableSort("overview-connections", 11, "Download speed");
  h.renderOverviewConnections();
  assert.deepEqual(ids(), ["2", "10", "1"]);
  h.renderOverviewConnections();
  assert.deepEqual(ids(), ["2", "10", "1"], "refresh retains independent table sort state");
  h.cycleTableSort("overview-connections", 11, "Download speed");
  h.renderOverviewConnections();
  assert.deepEqual(ids(), ["10", "2", "1"]);
  h.cycleTableSort("overview-connections", 3, "Connection");
  h.renderOverviewConnections();
  assert.deepEqual(ids(), ["1", "2", "10"]);
  h.sample(status(3000, [flow("10", 9007199254740993n, 0), flow("2", 9007199254740992n, 0)]));
  h.cycleTableSort("overview-connections", 8, "Upload");
  h.renderOverviewConnections();
  assert.deepEqual(ids(), ["2", "10"], "adjacent counters beyond Number precision remain ordered");
});

test("local grouping chooses largest MPP membership then first tie without duplicating carrier rows", () => {
  const h = harness();
  const outbounds = ["north", "direct", "south", "west", "unused"].map(name => ({ name, protocol: name === "direct" ? "direct" : "mpp" }));
  const balancer = (name, members) => ({ name, members: members.map(outbound => ({ outbound })) });
  const path = (service_index, id, extra = {}) => ({ service: "mpp_outbound", service_index, path_instance_id: id, state: "failed", ...extra });
  const paths = [path(0, "1"), path(0, "2"), path(1, "3"), path(2, "4"), path(0, "5", { service: "mpp_inbound", service_name: "listener" })];
  h.state.status = status(1000, [], { outbounds, paths, balancers: [balancer("small", ["north", "direct"]),
    balancer("large", ["north", "south", "south"]), balancer("tie", ["north", "unused"])] });
  const groups = () => Array.from(h.overviewLocalPathGroups(), group => [group.name, Array.from(group.paths, path => path.path_instance_id)]);
  assert.deepEqual(groups(), [["large", ["1", "2", "3"]], ["west", ["4"]], ["listener", ["5"]]]);
  h.state.status.diagnostics = { peer_results: [{ paths: [{ path: "wrong" }] }] };
  assert.deepEqual(groups(), [["large", ["1", "2", "3"]], ["west", ["4"]], ["listener", ["5"]]]);
  h.state.status.balancers = [];
  assert.deepEqual(groups(), [["north", ["1", "2"]], ["south", ["3"]], ["west", ["4"]], ["listener", ["5"]]]);
});

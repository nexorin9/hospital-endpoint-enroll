/*
 * list.js — 终端列表页 Alpine 组件（无构建链，直接浏览器加载）
 * 依赖 Alpine.js CDN；CDN 不可达时按钮/模板不解析，页面退化为 noscript 静态快照。
 *
 * 契约：GET /api/v1/endpoints -> EndpointListResponse
 *   { groups: {pending,connected,checking,disconnected,disabled: EndpointSummary[]}, total }
 * SSE：GET /api/v1/events -> 断流显示重连横幅并自动重连。
 */
(function () {
  'use strict';

  var STATE_META = [
    { key: 'pending', label: '待确认' },
    { key: 'connected', label: '已接入' },
    { key: 'checking', label: '校验中' },
    { key: 'disconnected', label: '已失联' },
    { key: 'disabled', label: '已撤除' }
  ];

  function emptyGroups() {
    return {
      pending: [], connected: [], checking: [], disconnected: [], disabled: []
    };
  }

  function readFiltersFromURL() {
    var qs = new URLSearchParams(window.location.search);
    return {
      dept: qs.get('dept') || '',
      endpointClass: qs.get('class') || '',
      state: qs.get('state') || '',
      alert: qs.get('alert') || '',
      q: qs.get('q') || '',
      sort: qs.get('sort') || 'heartbeat-desc'
    };
  }

  function writeFiltersToURL(f) {
    var qs = new URLSearchParams();
    Object.keys(f).forEach(function (k) {
      if (f[k]) qs.set(k, f[k]);
    });
    var search = qs.toString();
    var url = window.location.pathname + (search ? '?' + search : '');
    try { window.history.replaceState(null, '', url); } catch (e) { /* old browser */ }
  }

  window.endpointListPanel = function endpointListPanel() {
    return {
      loading: true,
      error: null,
      total: 0,
      totalVisible: 0,
      states: STATE_META,
      rawGroups: emptyGroups(),
      visibleGroups: emptyGroups(),
      departments: [],
      categories: [],
      filters: readFiltersFromURL(),
      sseDisconnected: false,
      es: null,
      reconnectTimer: null,
      reconnectDelay: 1000,

      init: function () {
        var self = this;
        this.applyFilters();
        this.load();
        this.openSSE();
        // 浏览器标签重新可见时补一次拉取，避免长时间挂后台后列表过期。
        document.addEventListener('visibilitychange', function () {
          if (!document.hidden && !self.loading) self.load();
        });
      },

      load: function () {
        var self = this;
        this.loading = true;
        this.error = null;
        fetch('/api/v1/endpoints', { cache: 'no-store' })
          .then(function (r) {
            if (!r.ok) {
              var err = new Error('HTTP ' + r.status);
              err.code = 'HTTP_' + r.status;
              throw err;
            }
            return r.json();
          })
          .then(function (body) {
            var groups = emptyGroups();
            var want = ['pending', 'connected', 'checking', 'disconnected', 'disabled'];
            var all = [];
            want.forEach(function (k) {
              groups[k] = Array.isArray(body.groups && body.groups[k]) ? body.groups[k] : [];
              all = all.concat(groups[k]);
            });
            self.rawGroups = groups;
            self.total = typeof body.total === 'number' ? body.total : all.length;
            // 科室 / 类别选项从数据归纳，不硬编码；无数据时选项为空。
            var depts = {}, classes = {};
            all.forEach(function (row) {
              if (row.department) depts[row.department] = true;
              if (row.endpoint_class) classes[row.endpoint_class] = true;
            });
            self.departments = Object.keys(depts).sort();
            self.categories = Object.keys(classes).sort();
            self.applyFilters();
          })
          .catch(function (e) {
            self.error = {
              code: e && e.code ? e.code : 'NETWORK_ERROR',
              reason: '无法读取终端台账，请确认面板服务已启动后重试。'
            };
          })
          .finally(function () { self.loading = false; });
      },

      retry: function () { this.load(); },

      applyFilters: function () {
        var f = this.filters;
        var q = (f.q || '').trim().toLowerCase();
        var out = emptyGroups();
        var count = 0;
        var self = this;
        this.states.forEach(function (meta) {
          var list = self.rawGroups[meta.key] || [];
          list = list.filter(function (row) {
            if (f.dept && (row.department || '未分配') !== f.dept) return false;
            if (f.endpointClass && row.endpoint_class !== f.endpointClass) return false;
            if (f.state && row.current_state !== f.state) return false;
            if (f.alert === 'yes' && !row.alert) return false;
            if (f.alert === 'no' && row.alert) return false;
            if (q) {
              var hay = ((row.endpoint_id || '') + ' ' + (row.serial_no || '') + ' ' + (row.asset_no || '')).toLowerCase();
              if (hay.indexOf(q) === -1) return false;
            }
            return true;
          });
          out[meta.key] = sortRows(list, f.sort);
          count += out[meta.key].length;
        });
        this.visibleGroups = out;
        this.totalVisible = count;
        writeFiltersToURL(f);
      },

      resetFilters: function () {
        this.filters = { dept: '', endpointClass: '', state: '', alert: '', q: '', sort: 'heartbeat-desc' };
        this.applyFilters();
      },

      openSSE: function () {
        var self = this;
        if (typeof EventSource === 'undefined') {
          // 极旧浏览器 / 沙箱：不显示永久断线横幅（没有会自动恢复的通道），
          // 退化为仅靠定时 load() 刷新。
          return;
        }
        try {
          if (this.es) this.es.close();
          var es = new EventSource('/api/v1/events');
          this.es = es;
          es.onopen = function () {
            self.sseDisconnected = false;
            self.reconnectDelay = 1000;
          };
          es.onmessage = function () { self.load(); };
          ['enroll_started', 'reading_fingerprint', 'classified', 'transformed',
            'registered', 'heartbeat', 'config_applied', 'ack_confirmed'].forEach(function (name) {
            es.addEventListener(name, function () { self.load(); });
          });
          es.onerror = function () {
            self.sseDisconnected = true;
            es.close();
            self.es = null;
            // 指数退避自动重连，上限 30s；避免断网时高频打服务端。
            if (self.reconnectTimer) clearTimeout(self.reconnectTimer);
            self.reconnectTimer = setTimeout(function () {
              self.reconnectDelay = Math.min(self.reconnectDelay * 2, 30000);
              self.openSSE();
            }, self.reconnectDelay);
          };
        } catch (e) {
          this.sseDisconnected = true;
        }
      },

      reconnectNow: function () {
        if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
        this.reconnectDelay = 1000;
        this.openSSE();
        this.load();
      }
    };
  };

  function sortRows(rows, sort) {
    var by = (sort || 'heartbeat-desc');
    return rows.slice().sort(function (a, b) {
      if (by === 'id-asc') return String(a.endpoint_id || '').localeCompare(String(b.endpoint_id || ''));
      if (by === 'version-desc') {
        return (Number(b.endpoint_config_version || b.config_version) || 0) -
          (Number(a.endpoint_config_version || a.config_version) || 0);
      }
      if (by === 'heartbeat-asc') return String(a.last_seen_at || '').localeCompare(String(b.last_seen_at || ''));
      return String(b.last_seen_at || '').localeCompare(String(a.last_seen_at || ''));
    });
  }
})();

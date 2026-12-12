/*
 * detail.js — 终端详情页 Alpine 组件（无构建链）
 *
 * 数据：GET /api/v1/endpoints/{id}（EndpointDetailResponse）
 *      GET /api/v1/endpoints/{id}/history.yaml（倒序，YAML 文档流）
 * 回写：POST /api/v1/endpoints/{id}/config，携带 Idempotency-Key 与
 *      expected_event_id；409 走冲突分支（查看差异 / 重新提交）。
 * 心跳：POST /api/v1/endpoints/{id}/heartbeat
 * 导出：GET /api/v1/endpoints/{id}/history.yaml（blob 下载）
 *
 * 破坏性操作只走自定义 <dialog> + toast，不调用浏览器原生弹窗 API。
 */
(function () {
  'use strict';

  var STATE_LABELS = {
    pending: '待确认', connected: '已接入', checking: '校验中',
    disconnected: '已失联', disabled: '已撤除'
  };

  function newIdempotencyKey() {
    try {
      if (window.crypto && typeof window.crypto.randomUUID === 'function') {
        return window.crypto.randomUUID();
      }
    } catch (e) { /* 非安全上下文 */ }
    return 'wb-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2);
  }

  function endpointIdFromURL() {
    var qs = new URLSearchParams(window.location.search);
    var id = qs.get('id') || '';
    if (id) return id;
    var parts = window.location.pathname.split('/');
    var idx = parts.indexOf('detail.html');
    if (idx >= 0 && parts[idx + 1]) return decodeURIComponent(parts[idx + 1]);
    return '';
  }

  // 极简 YAML 解析：history.yaml 只产出顶层标量键与 `key: |` 块标量，
  // 结构稳定（见 internal/api/handlers_history.go renderEventYAML）。
  function parseYamlDocs(text) {
    var docs = [];
    var current = [];
    String(text || '').split(/\r?\n/).forEach(function (line) {
      if (line.trim() === '---') {
        if (current.length) docs.push(current.join('\n'));
        current = [];
      } else {
        current.push(line);
      }
    });
    if (current.length) docs.push(current.join('\n'));
    return docs.map(parseFlatYaml).filter(function (d) { return d && d.event_id; });
  }

  function parseFlatYaml(block) {
    var out = {};
    var lines = String(block).split(/\r?\n/);
    var blockKey = '';
    var blockLines = [];
    function flush() {
      if (blockKey) { out[blockKey] = blockLines.join('\n'); blockKey = ''; blockLines = []; }
    }
    lines.forEach(function (line) {
      if (blockKey) {
        if (/^\s+/.test(line)) { blockLines.push(line.replace(/^\s+/, '')); return; }
        flush();
      }
      var m = line.match(/^([a-z_][a-z0-9_]*):\s*(.*)$/);
      if (!m) return;
      var key = m[1], val = m[2].trim();
      if (val === '|') { blockKey = key; blockLines = []; return; }
      if (val === 'null') { out[key] = ''; return; }
      if ((val.charAt(0) === '"' && val.charAt(val.length - 1) === '"') ||
          (val.charAt(0) === "'" && val.charAt(val.length - 1) === "'")) {
        val = val.slice(1, -1);
      }
      out[key] = val;
    });
    flush();
    return out;
  }

  // 把 YAML 块解析成字段表，供字段级 diff 使用。
  function flattenYAML(yaml) {
    var fields = {};
    String(yaml || '').split(/\r?\n/).forEach(function (line) {
      if (!line.trim() || /^\s/.test(line)) return;
      var idx = line.indexOf(':');
      if (idx <= 0) return;
      fields[line.slice(0, idx).trim()] = line.slice(idx + 1).trim();
    });
    return fields;
  }

  window.endpointDetail = function endpointDetail() {
    return {
      endpointId: endpointIdFromURL(),
      loading: true,
      error: null,
      detail: {},
      history: [],
      timeline: [],
      selectedIds: [],
      diffRows: [],
      diffNotice: '',
      showAllDiff: false,
      expectedEventId: 0,
      form: { next_yaml: '', requires_v: '1.4.0', operator: 'info-tech-panel', reason: '' },
      errors: { next_yaml: '', requires_v: '', operator: '' },
      submitting: false,
      conflict: null,
      refreshing: false,
      rollbackTarget: {},
      rollbackTyped: '',
      rollingBack: false,
      rollbackTrigger: null,
      toast: { visible: false, kind: 'success', message: '' },
      toastTimer: null,

      init: function () {
        var self = this;
        this.loadAll();
        // 原生 dialog 的 close 事件负责把焦点还给触发按钮；Esc 也走这条路径。
        this.$nextTick(function () {
          var dlg = self.$refs.rollbackDialog;
          if (dlg) dlg.addEventListener('close', function () {
            if (self.rollbackTrigger && typeof self.rollbackTrigger.focus === 'function') {
              self.rollbackTrigger.focus();
            }
            self.rollbackTrigger = null;
          });
        });
      },

      onEscape: function () {
        // <dialog> 原生处理 Esc（cancel -> close），此处不重复关闭以免破坏焦点回收。
      },

      loadAll: function () {
        var self = this;
        this.loading = true;
        this.error = null;
        if (!this.endpointId) {
          this.error = { code: 'MISSING_ENDPOINT_ID', reason: 'URL 缺少 id 参数，请从列表页进入。' };
          this.loading = false;
          return;
        }
        Promise.all([
          fetch('/api/v1/endpoints/' + encodeURIComponent(this.endpointId), { cache: 'no-store' })
            .then(function (r) { if (!r.ok) throw new Error('HTTP_' + r.status); return r.json(); }),
          fetch('/api/v1/endpoints/' + encodeURIComponent(this.endpointId) + '/history.yaml', { cache: 'no-store' })
            .then(function (r) { if (!r.ok) throw new Error('HTTP_' + r.status); return r.text(); })
        ])
          .then(function (res) {
            self.detail = res[0] || {};
            self.history = parseYamlDocs(res[1]).sort(function (a, b) {
              return (Number(b.event_id) || 0) - (Number(a.event_id) || 0);
            });
            self.expectedEventId = self.history.length ? Number(self.history[0].event_id) || 0 : 0;
            self.selectedIds = [];
            self.diffRows = [];
            self.buildTimeline();
            if (self.history.length >= 2) {
              self.selectedIds = [self.history[0].event_id, self.history[1].event_id];
              self.computeDiff();
            }
          })
          .catch(function (e) {
            self.error = {
              code: (e && e.message) || 'NETWORK_ERROR',
              reason: '读取终端详情或配置历史失败，请确认服务可用后重试。'
            };
          })
          .finally(function () { self.loading = false; });
      },

      buildTimeline: function () {
        var d = this.detail;
        var items = [];
        if (d.created_at) items.push({ tone: 'info', label: '终端登记', at: d.created_at, detail: '端点写入 endpoint_registry（serial_no=' + (d.serial_no || '—') + '）' });
        if (d.last_seen_at) items.push({ tone: 'success', label: '最近心跳', at: d.last_seen_at, detail: 'agent 上报心跳，状态=' + this.stateLabel(d.current_state) });
        if (d.ack_at) items.push({ tone: 'success', label: '接入守则已确认', at: d.ack_at, detail: 'operator 已记录 ack_at，一次性确认生效' });
        this.history.slice(0, 8).forEach(function (ev) {
          var tone = ev.state_after === 'disconnected' ? 'danger' : (ev.state_after === 'checking' ? 'warning' : 'info');
          items.push({
            tone: tone,
            label: '配置事件 #' + ev.event_id,
            at: ev.applied_at && ev.applied_at !== 'null' ? ev.applied_at : ev.ack_at,
            detail: 'requires_v=' + (ev.requires_v || '—') + ' · 操作人=' + (ev.operator || '—') + ' · ' + (ev.state_after || '—')
          });
        });
        this.timeline = items;
      },

      stateLabel: function (s) { return STATE_LABELS[s] || s || '未知'; },

      diffStat: function (ev) {
        var prev = flattenYAML(ev.prev_yaml), next = flattenYAML(ev.next_yaml);
        var keys = Object.keys(prev).concat(Object.keys(next));
        var changed = 0;
        keys.forEach(function (k) { if (prev[k] !== next[k]) changed++; });
        return '+' + changed;
      },

      toggleSelect: function (eventId) {
        var i = this.selectedIds.indexOf(eventId);
        if (i >= 0) {
          this.selectedIds.splice(i, 1);
        } else {
          if (this.selectedIds.length >= 2) this.selectedIds.shift();
          this.selectedIds.push(eventId);
        }
        this.diffNotice = '';
        if (this.selectedIds.length === 2) this.computeDiff();
        else this.diffRows = [];
      },

      computeDiff: function () {
        this.diffRows = [];
        this.diffNotice = '';
        if (this.selectedIds.length !== 2) return;
        var self = this;
        var positions = this.selectedIds.map(function (id) {
          return self.history.findIndex(function (h) { return h.event_id === id; });
        });
        if (positions[0] < 0 || positions[1] < 0) return;
        var lo = Math.min(positions[0], positions[1]);
        var hi = Math.max(positions[0], positions[1]);
        if (hi - lo !== 1) {
          this.diffNotice = '所选两条记录不相邻（中间还有 ' + (hi - lo - 1) + ' 条变更）。请选择列表中紧挨着的两条，或先收起中间记录。';
          return;
        }
        var older = this.history[hi]; // 数组倒序：索引大者时间更早
        var newer = this.history[lo];
        var prev = flattenYAML(older.next_yaml ? older.next_yaml : older.prev_yaml);
        var next = flattenYAML(newer.next_yaml);
        var fields = {};
        Object.keys(prev).forEach(function (k) { fields[k] = true; });
        Object.keys(next).forEach(function (k) { fields[k] = true; });
        this.diffRows = Object.keys(fields).sort().map(function (k) {
          var type;
          if (!(k in prev)) type = 'add';
          else if (!(k in next)) type = 'remove';
          else if (prev[k] !== next[k]) type = 'change';
          else type = 'same';
          return { field: k, before: prev[k] || '—', after: next[k] || '—', type: type };
        });
      },

      diffTypeLabel: function (t) {
        return { add: '新增', remove: '删除', change: '变更', same: '未变' }[t] || '—';
      },

      truncate: function (s) {
        var v = String(s == null ? '' : s);
        return v.length > 80 ? v.slice(0, 80) + '…' : v;
      },

      viewConflictDiff: function () {
        if (this.history.length >= 2) {
          this.selectedIds = [this.history[0].event_id, this.history[1].event_id];
          this.computeDiff();
        }
        var panel = this.$refs.writebackCard;
        if (panel && typeof panel.scrollIntoView === 'function') panel.scrollIntoView({ block: 'nearest' });
        this.showToast('已定位到最近两条配置差异，请根据差异调整后重新提交。', 'success');
      },

      validateForm: function () {
        var e = this.errors;
        e.next_yaml = this.form.next_yaml.trim() ? '' : '请填写目标配置 YAML（至少一行 key: value）。';
        e.requires_v = /^\d+\.\d+(\.\d+)?$/.test(this.form.requires_v.trim()) ? '' : '请填写合法版本号，如 1.4.0。';
        e.operator = this.form.operator.trim() ? '' : '请填写操作人，便于审计追溯。';
        return !e.next_yaml && !e.requires_v && !e.operator;
      },

      writeBack: function () {
        var self = this;
        if (!this.validateForm()) return;
        this.submitting = true;
        this.conflict = null;
        var key = newIdempotencyKey();
        fetch('/api/v1/endpoints/' + encodeURIComponent(this.endpointId) + '/config', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'Idempotency-Key': key,
            'expected_event_id': String(this.expectedEventId)
          },
          body: JSON.stringify({
            next_yaml: this.form.next_yaml.trim(),
            requires_v: this.form.requires_v.trim(),
            operator: this.form.operator.trim(),
            reason: (this.form.reason || '').trim()
          })
        })
          .then(function (r) {
            if (r.status === 409) {
              return r.json().catch(function () { return {}; }).then(function (b) {
                self.conflict = { reason: b.error || '期望事件编号已变化，配置链已被他人更新。' };
                self.showToast('提交冲突：配置链已更新，请查看差异后处理。', 'error');
              });
            }
            if (!r.ok) return r.json().catch(function () { return {}; }).then(function (b) {
              throw new Error((b && b.error) || ('HTTP_' + r.status));
            });
            return r.json().then(function (b) {
              self.showToast('已写入待覆盖事件 #' + (b.event_id || '?') + '，等待审批。', 'success');
              self.form.next_yaml = '';
              self.form.reason = '';
              self.loadAll();
            });
          })
          .catch(function (e) {
            self.showToast('提交失败：' + ((e && e.message) || '网络错误'), 'error');
          })
          .finally(function () { self.submitting = false; });
      },

      resubmit: function () {
        // 重新生成 Idempotency-Key 并刷新 expected_event_id，再走同一提交路径。
        this.conflict = null;
        this.loadAll();
        this.showToast('已刷新期望事件编号与幂等键，请核对内容后再次提交。', 'success');
      },

      refreshHeartbeat: function () {
        var self = this;
        this.refreshing = true;
        fetch('/api/v1/endpoints/' + encodeURIComponent(this.endpointId) + '/heartbeat', {
          method: 'POST', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ source: 'panel' })
        })
          .then(function (r) { if (!r.ok) throw new Error('HTTP_' + r.status); self.loadAll(); self.showToast('心跳已刷新。', 'success'); })
          .catch(function (e) { self.showToast('刷新心跳失败：' + ((e && e.message) || '网络错误'), 'error'); })
          .finally(function () { self.refreshing = false; });
      },

      exportHistory: function () {
        var self = this;
        fetch('/api/v1/endpoints/' + encodeURIComponent(this.endpointId) + '/history.yaml', { cache: 'no-store' })
          .then(function (r) { if (!r.ok) throw new Error('HTTP_' + r.status); return r.blob(); })
          .then(function (blob) {
            var url = URL.createObjectURL(blob);
            var a = document.createElement('a');
            a.href = url;
            a.download = 'history-' + self.endpointId + '.yaml';
            document.body.appendChild(a);
            a.click();
            document.body.removeChild(a);
            URL.revokeObjectURL(url);
            self.showToast('history.yaml 已导出。', 'success');
          })
          .catch(function (e) { self.showToast('导出失败：' + ((e && e.message) || '网络错误'), 'error'); });
      },

      filterToEndpoint: function () {
        window.location.href = '/templates/list.html?q=' + encodeURIComponent(this.endpointId);
      },

      markOverwrite: function () {
        var card = this.$refs.writebackCard;
        if (card && typeof card.scrollIntoView === 'function') card.scrollIntoView({ block: 'center' });
        this.showToast('已定位到回写表单；填写配置后提交即可新增待覆盖事件。', 'success');
      },

      openRollback: function (ev) {
        this.rollbackTarget = ev || {};
        this.rollbackTyped = '';
        this.rollbackTrigger = document.activeElement;
        var dlg = this.$refs.rollbackDialog;
        if (dlg && typeof dlg.showModal === 'function') dlg.showModal();
      },

      closeRollback: function () {
        var dlg = this.$refs.rollbackDialog;
        if (dlg && typeof dlg.close === 'function') dlg.close();
      },

      confirmRollback: function () {
        var self = this;
        if (this.rollbackTyped !== this.endpointId) return;
        this.rollingBack = true;
        var key = newIdempotencyKey();
        fetch('/api/v1/endpoints/' + encodeURIComponent(this.endpointId) + '/config', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'Idempotency-Key': key,
            'expected_event_id': String(this.expectedEventId)
          },
          body: JSON.stringify({
            next_yaml: this.rollbackTarget.next_yaml || '',
            requires_v: this.rollbackTarget.requires_v || '1.4.0',
            operator: this.form.operator.trim() || 'info-tech-panel',
            reason: '回滚到事件 #' + (this.rollbackTarget.event_id || '?') + '（requires_v=' + (this.rollbackTarget.requires_v || '—') + '）'
          })
        })
          .then(function (r) {
            if (!r.ok) return r.json().catch(function () { return {}; }).then(function (b) {
              throw new Error((b && b.error) || ('HTTP_' + r.status));
            });
            return r.json().then(function (b) {
              self.showToast('回滚事件 #' + (b.event_id || '?') + ' 已写入审批链。', 'success');
              self.closeRollback();
              self.loadAll();
            });
          })
          .catch(function (e) { self.showToast('回滚失败：' + ((e && e.message) || '网络错误'), 'error'); })
          .finally(function () { self.rollingBack = false; });
      },

      showToast: function (message, kind) {
        var self = this;
        if (this.toastTimer) clearTimeout(this.toastTimer);
        this.toast = { visible: true, kind: kind || 'success', message: message };
        this.toastTimer = setTimeout(function () { self.toast.visible = false; }, 4000);
      }
    };
  };
})();

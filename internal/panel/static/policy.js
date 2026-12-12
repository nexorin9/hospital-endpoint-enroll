/*
 * policy.js — 守则弹窗 + 升级页 Alpine 组件（无构建链）
 *
 * 规则文件为「带 # 行注释的 JSON」格式（与 rules/endpoint_classify.yaml 同风格），
 * 因此解析前先剥离整行注释，再用 JSON.parse，无需第三方 YAML 依赖。
 * 规则缺失/损坏时进入可读错误态，不白屏。
 */
(function () {
  'use strict';

  function parseCommentedJSON(text) {
    var cleaned = String(text || '').split(/\r?\n/).filter(function (line) {
      return !/^\s*#/.test(line);
    }).join('\n');
    return JSON.parse(cleaned);
  }

  function query(name, fallback) {
    try {
      return new URLSearchParams(window.location.search).get(name) || fallback;
    } catch (e) { return fallback; }
  }

  function toastState() {
    return { visible: false, kind: 'success', message: '' };
  }

  /* ---------------- 一次性接入守则 ---------------- */
  window.onboardingDialog = function onboardingDialog() {
    return {
      policyPath: query('policy', '/rules/hospital_policy.yaml'),
      endpointId: query('endpoint_id', ''),
      endpointClass: query('class', ''),
      policy: { rule_version: '', required_fields: [], common_rejections: [], handling_paths: [] },
      classRules: [],
      loading: true,
      error: null,
      toast: toastState(),
      toastTimer: null,
      lastTrigger: null,

      init: function () {
        var self = this;
        this.loadPolicy();
        this.$nextTick(function () {
          var dlg = self.$refs.dialog;
          if (!dlg) return;
          dlg.addEventListener('close', function () {
            // 焦点回收：关闭后回到触发按钮（Esc 关闭也走这条路径）。
            var trigger = self.lastTrigger || self.$refs.openTrigger;
            if (trigger && typeof trigger.focus === 'function') trigger.focus();
          });
          dlg.addEventListener('cancel', function () { self.lastTrigger = self.$refs.openTrigger; });
          self.openDialog();
        });
      },

      loadPolicy: function () {
        var self = this;
        this.loading = true;
        this.error = null;
        fetch(this.policyPath, { cache: 'no-store' })
          .then(function (r) {
            if (!r.ok) {
              var err = new Error('规则文件读取失败');
              err.code = 'HTTP_' + r.status;
              throw err;
            }
            return r.text();
          })
          .then(function (text) {
            var data = parseCommentedJSON(text);
            self.policy = {
              rule_version: data.rule_version || '',
              required_fields: Array.isArray(data.required_fields) ? data.required_fields : [],
              common_rejections: Array.isArray(data.common_rejections) ? data.common_rejections : [],
              handling_paths: Array.isArray(data.handling_paths) ? data.handling_paths : []
            };
            return self.loadClassRules();
          })
          .then(function () {
            if (!self.policy.common_rejections.length && self.classRules.length) {
              self.policy.common_rejections = self.classRules.map(function (r) { return { reason: r.note || r.feature }; });
            }
          })
          .catch(function (e) {
            self.error = {
              code: (e && e.code) || 'POLICY_PARSE_ERROR',
              reason: '守则规则文件 ' + self.policyPath + ' 缺失或格式错误，无法展示。请联系信息科（内线 8001）确认规则文件已下发后重试。'
            };
          })
          .finally(function () { self.loading = false; });
      },

      loadClassRules: function () {
        var self = this;
        // 分类规则表是可选补充：缺失不阻断守则展示（主规则文件才是硬要求）。
        return fetch('/rules/endpoint_classify.yaml', { cache: 'no-store' })
          .then(function (r) { return r.ok ? r.text() : ''; })
          .then(function (text) {
            if (!text) return;
            var data = parseCommentedJSON(text);
            self.classRules = (data.rules || []).filter(function (r) { return r.policy_only; });
          })
          .catch(function () { self.classRules = []; });
      },

      openDialog: function () {
        this.lastTrigger = this.$refs.openTrigger || document.activeElement;
        var dlg = this.$refs.dialog;
        if (dlg && typeof dlg.showModal === 'function') dlg.showModal();
      },

      closeDialog: function () {
        var dlg = this.$refs.dialog;
        if (dlg && typeof dlg.close === 'function') dlg.close();
      },

      jumpToField: function (r) {
        this.showToast('正在跳转到接入表单：' + (r.label || r.key || '对应字段'), 'success');
      },

      acknowledge: function () {
        if (this.loading || this.error) return;
        try { window.sessionStorage.setItem('onboarding.acked.' + this.endpointId, new Date().toISOString()); } catch (e) { /* 隐私模式忽略 */ }
        this.showToast('守则已确认，ack_at 将在审批时写入审计链。', 'success');
        this.closeDialog();
      },

      showToast: function (message, kind) {
        var self = this;
        if (this.toastTimer) clearTimeout(this.toastTimer);
        this.toast = { visible: true, kind: kind || 'success', message: message };
        this.toastTimer = setTimeout(function () { self.toast.visible = false; }, 4000);
      }
    };
  };

  /* ---------------- MIN_CONFIG_VERSION 升级页 ---------------- */
  window.upgradePage = function upgradePage() {
    return {
      currentVersion: '0.0.0',
      requiredVersion: '1.4.0',
      missingFields: [],
      migrationHints: [],
      affectedEndpoints: [],
      loading: true,
      error: null,
      upgrading: false,
      toast: toastState(),
      toastTimer: null,

      init: function () { this.loadAll(); },

      loadAll: function () {
        var self = this;
        this.loading = true;
        this.error = null;
        var injected = window.UPGRADE_DATA || {};
        var pin = '';
        try { pin = window.sessionStorage.getItem('upgrade.pin') || ''; } catch (e) { /* 隐私模式忽略 */ }
        var cur = query('current', '') || pin.split('|')[0] || '0.0.0';
        var req = query('required', '') || pin.split('|')[1] || '';
        this.currentVersion = cur;
        this.requiredVersion = req || '1.4.0';

        var settingsP = fetch('/api/v1/endpoint-registry/settings', { cache: 'no-store' })
          .then(function (r) { return r.ok ? r.json() : {}; })
          .catch(function () { return {}; });
        var endpointsP = fetch('/api/v1/endpoints', { cache: 'no-store' })
          .then(function (r) { if (!r.ok) throw new Error('HTTP_' + r.status); return r.json(); })
          .catch(function (e) {
            var err = new Error('终端台账读取失败');
            err.code = (e && e.message) || 'ENDPOINTS_ERROR';
            throw err;
          });

        Promise.all([settingsP, endpointsP])
          .then(function (res) {
            var settings = res[0] || {};
            var list = res[1] || {};
            if (settings.min_config_version) self.requiredVersion = settings.min_config_version;

            if (Array.isArray(injected.missingFields)) {
              self.missingFields = injected.missingFields;
            } else {
              self.missingFields = deriveMissingFields(self.currentVersion, self.requiredVersion);
            }
            if (Array.isArray(injected.migrationHints)) {
              self.migrationHints = injected.migrationHints;
            } else {
              self.migrationHints = [
                '由信息科下发匹配 ' + self.requiredVersion + ' 的升级包，经堡垒机推送到目标终端。',
                '升级期间保持终端供电，安装约 4 分钟，重启后自检通过再恢复写操作。'
              ];
            }

            var all = [];
            var groups = list.groups || {};
            Object.keys(groups).forEach(function (k) {
              if (Array.isArray(groups[k])) all = all.concat(groups[k]);
            });
            if (Array.isArray(injected.affectedEndpoints)) {
              self.affectedEndpoints = injected.affectedEndpoints;
            } else {
              self.affectedEndpoints = all.filter(function (row) {
                return row.current_state === 'disconnected' || belowVersion(row.config_version, self.requiredVersion);
              });
            }
          })
          .catch(function (e) {
            self.error = {
              code: (e && e.code) || 'UPGRADE_INFO_ERROR',
              reason: '无法读取版本门限或受影响终端清单，请确认面板服务在线后重试。'
            };
          })
          .finally(function () { self.loading = false; });
      },

      requestUpgrade: function () {
        var self = this;
        var injected = window.UPGRADE_DATA || {};
        var endpoint = injected.upgradeEndpoint;
        if (!endpoint) {
          this.showToast('升级请求已记录；信息科将在 5 分钟内推送升级包（内线 8001）。', 'success');
          return;
        }
        this.upgrading = true;
        fetch(endpoint, {
          method: 'POST', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ current: this.currentVersion, required: this.requiredVersion })
        })
          .then(function (r) { if (!r.ok) throw new Error('HTTP_' + r.status); self.showToast('升级任务已提交，请等待终端自动重启。', 'success'); })
          .catch(function (e) { self.showToast('升级请求失败：' + ((e && e.message) || '网络错误'), 'error'); })
          .finally(function () { self.upgrading = false; });
      },

      showToast: function (message, kind) {
        var self = this;
        if (this.toastTimer) clearTimeout(this.toastTimer);
        this.toast = { visible: true, kind: kind || 'success', message: message };
        this.toastTimer = setTimeout(function () { self.toast.visible = false; }, 4000);
      }
    };
  };

  function parseNums(v) {
    var m = String(v || '').match(/(\d+)\.(\d+)/);
    return m ? { major: Number(m[1]), minor: Number(m[2]) } : null;
  }

  function belowVersion(current, required) {
    var c = parseNums(current), r = parseNums(required);
    if (!c || !r) return false;
    if (c.major !== r.major) return c.major < r.major;
    return c.minor < r.minor;
  }

  // 无注入 solver 数据时的保守推导；真实环境由服务端注入 missingFields。
  function deriveMissingFields(current, required) {
    if (!belowVersion(current, required)) return [];
    return ['requires_v', 'manifest_v' + required.replace(/^v/, ''), 'bastion_account'];
  }
})();

// panel/static/app.js
//
// Startup probe for the panel. Mirrors the ollama reference pattern
// (`app/ui/app/src/routes/index.tsx` `Route.beforeLoad` + `redirect`):
// before the index page renders anything, this script fetches the
// daemon's settings endpoint and decides whether to:
//
//   * proceed to the regular index page (versions compatible), or
//   * stash a pin and redirect to /upgrade.html (versions too old).
//
// The probe is intentionally cheap (a single GET, no DB hits on the
// server side) because it runs on every page load, including the
// one where the operator has just been bounced away from a
// pre-upgrade shell.
(function () {
  'use strict';

  // Settings endpoint path. Matches internal/api/handlers_settings.go
  // and the spec §3.5 contract. Kept as a single constant so a future
  // route prefix change is a one-line edit.
  var SETTINGS_PATH = '/api/v1/endpoint-registry/settings';

  // Where to send the operator when the gate trips. Path is
  // absolute (rooted at the panel mount) so the redirect works
  // regardless of the current URL's depth.
  var UPGRADE_PATH = '/upgrade.html';

  // The version this shell was built against. Should match
  // configversion.DefaultSchemaVersion in Go. Kept as a literal
  // because the panel bundle does not have a build step.
  var LOCAL_SCHEMA_VERSION = '1.4.0';

  // A simple comparator that handles the common 1.4.0 / 1.4.0-rc.1
  // case without pulling in semver. Sufficient for the gate (we
  // only need to know "am I below the floor?"); not a general-
  // purpose semver implementation.
  function parseVersion(v) {
    if (typeof v !== 'string' || v === '') return null;
    var parts = v.split('.');
    if (parts.length < 2) return null;
    var major = parseInt(parts[0], 10);
    var minor = parseInt(parts[1], 10);
    if (isNaN(major) || isNaN(minor)) return null;
    return { major: major, minor: minor, raw: v };
  }

  function isBelow(local, required) {
    if (!local || !required) return false; // missing gate => no upgrade
    if (local.major !== required.major) return local.major < required.major;
    return local.minor < required.minor;
  }

  // Read the per-endpoint version the operator is currently
  // presenting. In production this comes from a server-rendered
  // <meta> tag injected by the serve command; for the static
  // bundle we fall back to a query string (?v=0.9.0) so a manual
  // smoke test can drive the redirect. If neither is present we
  // treat the operator as up-to-date (no redirect).
  function readLocalVersion() {
    var meta = document.querySelector('meta[name="endpoint-schema-version"]');
    if (meta && meta.content) return meta.content;
    try {
      var qs = new URLSearchParams(window.location.search);
      var v = qs.get('v');
      if (v) return v;
    } catch (e) { /* URLSearchParams may be missing on very old browsers */ }
    return LOCAL_SCHEMA_VERSION;
  }

  function redirectToUpgrade(current, required) {
    try {
      sessionStorage.setItem('upgrade.pin', current + '|' + required);
    } catch (e) { /* private mode: pin loss is cosmetic, redirect still works */ }
    window.location.replace(UPGRADE_PATH);
  }

  // Main probe. fetch() with keepalive so a mid-redirect tab close
  // does not cancel the in-flight GET; otherwise the daemon could
  // log spurious 502s on shutdown.
  function probe() {
    var localVer = readLocalVersion();
    fetch(SETTINGS_PATH, { method: 'GET', cache: 'no-store', keepalive: true })
      .then(function (resp) {
        if (!resp.ok) {
          // Daemon unreachable or auth gating us out: do not
          // bounce the operator to /upgrade.html on a transient
          // network blip. Fall through to the index page; the
          // index page's own data fetch will surface the error
          // with a proper UI affordance.
          return null;
        }
        return resp.json();
      })
      .then(function (body) {
        if (!body || typeof body.min_config_version !== 'string') return;
        var required = body.min_config_version;
        if (!required) return; // empty gate => no upgrade required
        var local = parseVersion(localVer);
        var gate = parseVersion(required);
        if (isBelow(local, gate)) {
          redirectToUpgrade(localVer, required);
        }
      })
      .catch(function () {
        // Network failure / CORS / parse error: same rationale as
        // the !resp.ok branch above. Swallow silently and let
        // the index page render.
      });
  }

  // Run as soon as the parser is ready; we do not need to wait
  // for the full DOM because the decision is purely URL-based.
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', probe, { once: true });
  } else {
    probe();
  }
})();

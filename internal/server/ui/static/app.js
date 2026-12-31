/*
 * amrelay WEB UI page script.
 *
 * Reads the status endpoints of the telemetry server and renders the
 * targets and config pages. Strictly read-only (FR-W7): the script only
 * fetches and renders. Every dynamic value is written through
 * createElement and textContent, never through innerHTML, so an error text
 * from Alertmanager or Keep can never be interpreted as markup.
 *
 * The auto-refresh interval (FR-W5) comes from the amrelay-refresh meta
 * tag the server renders from telemetry.refresh_interval. A refresh runs
 * only while the page is visible; one is scheduled again after every
 * completed refresh, and a refresh missed while the tab was hidden happens
 * at once when the page becomes visible again. A failed fetch shows a
 * banner and keeps the last data on screen.
 */
'use strict';

(function () {
  var RUNTIME_URL = '/api/v1/status/runtimeinfo';
  var BUILD_URL = '/api/v1/status/buildinfo';
  var TARGETS_URL = '/api/v1/status/targets';
  var CONFIG_URL = '/api/v1/status/config';

  var page = document.body.dataset.page;
  var versionEl = document.getElementById('version');
  var factsEl = document.getElementById('header-facts');
  var updatedEl = document.getElementById('updated');
  var bannerEl = document.getElementById('error-banner');

  var refreshMeta = document.querySelector('meta[name="amrelay-refresh"]');
  var refreshMs = parseRefreshMs(refreshMeta ? refreshMeta.getAttribute('content') : '');

  var timer = null;
  var refreshing = false;
  var lastUpdated = null;

  /*
   * Parses a Go duration string like "5s" into milliseconds; falls back to
   * 5000 when the meta tag is missing or unreadable.
   */
  function parseRefreshMs(value) {
    var match = /^(\d+(?:\.\d+)?)(ms|s|m|h)$/.exec(String(value || '').trim());
    if (!match) {
      return 5000;
    }
    var n = Number(match[1]);
    if (!Number.isFinite(n) || n <= 0) {
      return 5000;
    }
    if (match[2] === 'ms') { return n; }
    if (match[2] === 's') { return n * 1000; }
    if (match[2] === 'm') { return n * 60000; }
    if (match[2] === 'h') { return n * 3600000; }
    return 5000;
  }

  /* Creates an element with an optional class and text content. */
  function el(name, className, text) {
    var node = document.createElement(name);
    if (className) {
      node.className = className;
    }
    if (text !== undefined && text !== null) {
      node.textContent = String(text);
    }
    return node;
  }

  /* Creates a state badge span; the caller decides the color class. */
  function badge(kind, text, title) {
    var b = el('span', 'badge badge-' + kind, text);
    if (title) {
      b.title = title;
    }
    return b;
  }

  /*
   * Short duration for "ago" texts: 45s, 12m, 3h, 2d.
   */
  function shortDuration(seconds) {
    var s = Math.floor(Math.max(0, seconds));
    if (s < 60) { return s + 's'; }
    var m = Math.floor(s / 60);
    if (m < 60) { return m + 'm'; }
    var h = Math.floor(m / 60);
    if (h < 24) { return h + 'h'; }
    return Math.floor(h / 24) + 'd';
  }

  /*
   * Relative time for an RFC3339 timestamp: "5s ago"; "never" for a null
   * timestamp (no event yet). Unknown shapes render as "unknown".
   */
  function agoText(rfc3339) {
    if (rfc3339 === null || rfc3339 === undefined || rfc3339 === '') {
      return 'never';
    }
    var t = Date.parse(rfc3339);
    if (!Number.isFinite(t)) {
      return 'unknown';
    }
    return shortDuration((Date.now() - t) / 1000) + ' ago';
  }

  /* A span with the relative time and the absolute value as the title. */
  function agoSpan(rfc3339) {
    var span = el('span', 'ago', agoText(rfc3339));
    span.title = (rfc3339 === null || rfc3339 === undefined) ? 'never' : String(rfc3339);
    return span;
  }

  /* Uptime from the runtime start time, e.g. "3d 4h 5m". */
  function uptimeText(rfc3339) {
    var t = Date.parse(rfc3339 || '');
    if (!Number.isFinite(t)) {
      return 'unknown';
    }
    var s = Math.max(0, Math.floor((Date.now() - t) / 1000));
    var d = Math.floor(s / 86400); s -= d * 86400;
    var h = Math.floor(s / 3600); s -= h * 3600;
    var m = Math.floor(s / 60); s -= m * 60;
    var parts = [];
    if (d) { parts.push(d + 'd'); }
    if (h) { parts.push(h + 'h'); }
    if (m) { parts.push(m + 'm'); }
    if (s || parts.length === 0) { parts.push(s + 's'); }
    return parts.join(' ');
  }

  /* Last poll duration arrives in seconds; the page shows milliseconds. */
  function msText(seconds) {
    var n = Number(seconds);
    if (!Number.isFinite(n) || n < 0) {
      return 'unknown';
    }
    var ms = n * 1000;
    return (ms < 10 ? ms.toFixed(1) : String(Math.round(ms))) + ' ms';
  }

  function showBanner(message) {
    if (!bannerEl) {
      return;
    }
    bannerEl.textContent = message;
    bannerEl.classList.remove('hidden');
  }

  function hideBanner() {
    if (!bannerEl) {
      return;
    }
    bannerEl.classList.add('hidden');
    bannerEl.textContent = '';
  }

  /*
   * Fetches one status endpoint and unwraps the Prometheus-style envelope.
   * Throws with the envelope's error text on an error answer so the banner
   * shows what the server said, and with the HTTP status otherwise.
   */
  function fetchStatus(url) {
    return fetch(url, { headers: { 'Accept': 'application/json' } }).then(function (resp) {
      return resp.json().catch(function () { return null; }).then(function (body) {
        if (resp.ok && body && body.status === 'success') {
          return body.data;
        }
        var detail = (body && body.status === 'error' && body.error)
          ? body.error
          : 'HTTP ' + resp.status;
        throw new Error(url + ': ' + detail);
      });
    });
  }

  /* Adds one "key: value" fact span to the header line. */
  function addFact(text, title) {
    var f = el('span', 'fact', text);
    if (title) {
      f.title = title;
    }
    factsEl.appendChild(f);
  }

  /*
   * Renders the header facts (FR-W4): mode, uptime, the Keep address with
   * its connection state and last error as the title, and the coordination
   * description. Missing fields degrade to "unknown", never to markup.
   */
  function renderHeader(runtime, build) {
    if (build && build.version && versionEl) {
      versionEl.textContent = String(build.version);
    }
    if (!factsEl) {
      return;
    }
    factsEl.textContent = '';
    var rt = runtime || {};
    addFact('mode: ' + (rt.mode || 'unknown'));
    addFact('uptime: ' + uptimeText(rt.startTime));

    var keep = rt.keep || {};
    var keepFact = el('span', 'fact');
    keepFact.appendChild(document.createTextNode('keep: ' + (keep.url || 'not configured') + ' '));
    keepFact.appendChild(badge(keep.state || 'unknown', keep.state || 'unknown', keep.lastError || ''));
    factsEl.appendChild(keepFact);

    var coord = rt.coordination || {};
    var coordText = 'coordination: ' + (coord.type || 'none');
    if (coord.identity) {
      coordText += ' (' + coord.identity + ')';
    }
    addFact(coordText, coord.namespace ? 'namespace ' + coord.namespace : '');
  }

  function renderUpdated() {
    if (!updatedEl) {
      return;
    }
    if (lastUpdated === null) {
      updatedEl.textContent = 'updated: never';
      return;
    }
    updatedEl.textContent = 'updated ' + shortDuration((Date.now() - lastUpdated) / 1000) + ' ago';
  }

  /* The endpoints cell: one badge line per URL, the error below it. */
  function endpointsCell(urls) {
    var cell = el('td', 'cell-endpoints');
    var list = Array.isArray(urls) ? urls : [];
    if (list.length === 0) {
      cell.appendChild(el('span', 'muted', 'none'));
      return cell;
    }
    list.forEach(function (u) {
      var line = el('div', 'endpoint');
      line.appendChild(badge(u.state || 'unknown', u.state || 'unknown', ''));
      line.appendChild(el('span', 'endpoint-url', u.url || ''));
      cell.appendChild(line);
      if (u.error) {
        cell.appendChild(el('div', 'endpoint-error', u.error));
      }
    });
    return cell;
  }

  /*
   * The reconcile cell: the result badge with the reason as the title and
   * the last attempt as a relative time. A target whose reconciliation is
   * switched off shows "disabled" with the reason.
   */
  function reconcileCell(rc) {
    var cell = el('td');
    var r = rc || {};
    if (!r.enabled) {
      cell.appendChild(el('span', 'muted', 'disabled'));
      if (r.disabledReason) {
        cell.appendChild(el('div', 'muted small', r.disabledReason));
      }
      return cell;
    }
    var kind = 'unknown';
    if (r.result === 'ok' || r.result === 'skipped' || r.result === 'error') {
      kind = r.result;
    }
    cell.appendChild(badge(kind, r.result || 'pending', r.reason || ''));
    if (r.lastAttempt) {
      cell.appendChild(document.createTextNode(' '));
      cell.appendChild(agoSpan(r.lastAttempt));
    }
    return cell;
  }

  /* One row of the targets table (FR-W2). */
  function targetRow(t) {
    var tr = document.createElement('tr');
    var target = t || {};

    var nameCell = el('td');
    nameCell.appendChild(el('span', 'target-name', target.name || '?'));
    nameCell.appendChild(document.createTextNode(' '));
    nameCell.appendChild(badge(target.owned ? 'owned' : 'unowned', target.owned ? 'owned' : 'unowned', ''));
    tr.appendChild(nameCell);

    tr.appendChild(endpointsCell(target.urls));

    var pollCell = el('td');
    pollCell.appendChild(agoSpan(target.lastPoll));
    pollCell.appendChild(el('div', 'muted small', msText(target.lastPollDuration)));
    tr.appendChild(pollCell);

    tr.appendChild(el('td', 'cell-error', target.lastError || ''));

    tr.appendChild(el('td', 'count', target.firing));
    tr.appendChild(el('td', 'count', target.suppressed));
    tr.appendChild(el('td', 'count', target.sent));
    tr.appendChild(el('td', 'count', target.failed));
    tr.appendChild(el('td', 'count', target.dropped));
    tr.appendChild(el('td', 'count', target.queueDepth));

    var sendCell = el('td');
    sendCell.appendChild(agoSpan(target.lastSend));
    if (target.lastSendError) {
      sendCell.appendChild(el('div', 'endpoint-error', target.lastSendError));
    }
    tr.appendChild(sendCell);

    tr.appendChild(reconcileCell(target.reconcile));
    return tr;
  }

  function renderTargets(data) {
    var tbody = document.getElementById('targets-body');
    if (!tbody) {
      return;
    }
    var targets = (data && Array.isArray(data.targets)) ? data.targets : [];
    tbody.textContent = '';
    targets.forEach(function (t) {
      tbody.appendChild(targetRow(t));
    });
    var emptyEl = document.getElementById('no-targets');
    if (emptyEl) {
      emptyEl.classList.toggle('hidden', targets.length !== 0);
    }
  }

  /* The config page: the redacted YAML as plain text (FR-W3). */
  function renderConfig(data) {
    var pre = document.getElementById('config-yaml');
    if (!pre) {
      return;
    }
    pre.textContent = (data && typeof data.yaml === 'string') ? data.yaml : '';
  }

  /*
   * One refresh: the header facts and the page data come from three
   * endpoints. All three must succeed before anything is rendered, so a
   * failure keeps the last complete data on screen.
   */
  function runRefresh() {
    refreshing = true;
    var pageUrl = (page === 'config') ? CONFIG_URL : TARGETS_URL;
    return Promise.all([
      fetchStatus(RUNTIME_URL),
      fetchStatus(BUILD_URL),
      fetchStatus(pageUrl),
    ]).then(function (results) {
      renderHeader(results[0], results[1]);
      if (page === 'config') {
        renderConfig(results[2]);
      } else {
        renderTargets(results[2]);
      }
      hideBanner();
      lastUpdated = Date.now();
    }).catch(function (err) {
      showBanner((err && err.message) ? err.message : String(err));
    }).then(function () {
      refreshing = false;
      renderUpdated();
    });
  }

  function schedule() {
    if (timer !== null) {
      clearTimeout(timer);
    }
    timer = setTimeout(tick, refreshMs);
  }

  function tick() {
    timer = null;
    if (document.hidden) {
      /* While the tab is hidden no refresh runs (FR-W5): the timer is
       * dropped and the visibilitychange handler runs the refresh as soon
       * as the page shows again. */
      return;
    }
    runRefresh().then(schedule);
  }

  document.addEventListener('visibilitychange', function () {
    if (document.hidden || refreshing) {
      return;
    }
    /* Becoming visible always refreshes at once: drop the pending timer,
     * whatever the loop was waiting for is stale now. The loop continues
     * with a fresh schedule after the refresh completes. */
    if (timer !== null) {
      clearTimeout(timer);
      timer = null;
    }
    runRefresh().then(schedule);
  });

  /* First refresh: skipped in a hidden tab, the visibility handler runs it
   * as soon as the page shows. */
  if (document.hidden) {
    renderUpdated();
  } else {
    runRefresh().then(schedule);
  }
})();

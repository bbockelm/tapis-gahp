// TACC Annex: launch HTCondor glideins on TACC's clusters (Stampede3,
// Vista) through tapis_gahp, from the access point's HTTP API.
//
// Plain JavaScript, no build step. The page is served at /site/<id>/ with
// an injected <base href>, so files of this app (glidein.sh) are fetched by
// relative URL; the API is at /api/v1 on the same origin, authenticated by
// the session cookie. CSP forbids eval and external scripts.
(function () {
  'use strict';

  var API = '/api/v1';
  var STORE_KEY = 'tapis-annex.form.v1';
  var MARKER = 'TapisAnnex';
  // Authorization levels the glidein's token needs at this access point:
  // READ to find the schedd in the collector, WRITE for DIRECT_ATTACH,
  // ADVERTISE_STARTD for the startd's ads and CCB registration.
  var TOKEN_SCOPES = ['READ', 'WRITE', 'ADVERTISE_STARTD'];
  // A glidein may wait in Slurm's queue before it first uses its token.
  var QUEUE_WAIT_ALLOWANCE = 3 * 24 * 3600;
  // HTTP_API_JOB_IDTOKEN_MAX_LIFETIME's default; a server with a lower
  // limit says so and the request is repeated with it.
  var MAX_TOKEN_LIFETIME = 7 * 24 * 3600;
  var TOKEN_FILE = 'idtoken';
  var LOG_FILE = 'glidein-logs.tar.gz';
  var MAX_NODES = 32;

  // The clusters, each with the public Tapis system the user's own is
  // copied from, and HTCondor's Arch for its nodes. Queue limits are
  // those of that Tapis system, which Tapis enforces: cores is its
  // maxCoresPerNode (the glidein takes the whole node whatever it asks
  // for), hours its maxMinutes, and jobs its maxJobsPerUser, a cap on
  // nodes since each node is one job.
  var CLUSTERS = [
    {
      id: 'stampede3',
      name: 'Stampede3',
      from: 'stampede3-tapis',
      arch: 'X86_64',
      queue: 'skx',
      queues: [
        { name: 'skx', cores: 48, hours: 24, jobs: 20, label: 'skx: Skylake, 48 cores' },
        { name: 'skx-dev', cores: 48, hours: 2, jobs: 3, label: 'skx-dev: Skylake, 48 cores, at most 2 hours, starts quickly' },
        { name: 'icx', cores: 80, hours: 24, jobs: 20, label: 'icx: Ice Lake, 80 cores' },
        { name: 'spr', cores: 112, hours: 24, jobs: 36, label: 'spr: Sapphire Rapids, 112 cores' },
        { name: 'pvc', cores: 96, hours: 48, jobs: 4, label: 'pvc: 96 cores and 4 Intel GPUs' },
      ],
    },
    {
      id: 'vista',
      name: 'Vista',
      from: 'vista-tapis',
      arch: 'aarch64',
      queue: 'gh',
      queues: [
        { name: 'gh', cores: 72, hours: 48, jobs: 20, label: 'gh: Grace Hopper, 72 Arm cores and an NVIDIA GPU' },
        { name: 'gh-dev', cores: 16, hours: 2, jobs: 60, label: 'gh-dev: Grace Hopper, at most 2 hours, starts quickly' },
        { name: 'gg', cores: 144, hours: 48, jobs: 20, label: 'gg: Grace Grace, 144 Arm cores' },
      ],
    },
  ];
  // Jobs from before there was a choice ran on Stampede3.
  var FIRST_CLUSTER = 'stampede3';

  function clusterOf(id) {
    return (
      CLUSTERS.filter(function (c) {
        return c.id === (id || FIRST_CLUSTER);
      })[0] || null
    );
  }

  // Global fields, and fields each cluster keeps its own value of.
  var FIELDS = ['nodes', 'idle', 'tenant', 'annex', 'ccb'];
  var CLUSTER_FIELDS = ['scratch', 'project', 'queue', 'hours', 'from', 'cores', 'tarball'];
  var CHECKS = ['require-target', 'gridtype'];

  var state = { me: null, owner: '', connectors: [], connector: null, schedds: [], home: '', glideinErrors: {}, cluster: FIRST_CLUSTER, probing: {}, annexNames: [] };

  function $(id) {
    return document.getElementById(id);
  }

  // ---- API ----

  function ApiError(status, message, body) {
    this.name = 'ApiError';
    this.status = status;
    this.message = message;
    this.body = body || {};
  }
  ApiError.prototype = Object.create(Error.prototype);

  function redirectToLogin() {
    var back = window.location.pathname + window.location.search;
    window.location.href = '/login?return_to=' + encodeURIComponent(back);
  }

  function request(path, init) {
    init = init || {};
    var headers = init.headers || {};
    if (init.body && !(init.body instanceof FormData)) headers['Content-Type'] = 'application/json';
    return fetch(API + path, {
      method: init.method || 'GET',
      body: init.body,
      headers: headers,
      credentials: 'include',
    }).then(function (res) {
      if (res.status === 401) {
        redirectToLogin();
        throw new ApiError(401, 'Your session has expired.');
      }
      return res.text().then(function (text) {
        var body = {};
        try {
          body = text ? JSON.parse(text) : {};
        } catch (e) {
          body = {};
        }
        if (!res.ok) {
          var msg = body.message || body.error || res.statusText || 'HTTP ' + res.status;
          throw new ApiError(res.status, msg, body);
        }
        return body;
      });
    });
  }

  // A connector id is "namespace:name"; the colon stays as it is, as the
  // server writes connect_url.
  function connectorPath(id) {
    return '/connect/' + encodeURIComponent(id).replace(/%3A/gi, ':');
  }

  function query(params) {
    var parts = [];
    Object.keys(params).forEach(function (k) {
      parts.push(encodeURIComponent(k) + '=' + encodeURIComponent(params[k]));
    });
    return parts.join('&');
  }

  // ---- messages ----

  // The banner is at the top of the page and Launch is near the bottom,
  // so a message is scrolled into view: one shown off screen reads as a
  // button that did nothing.
  // The message goes where the user is looking: after near, the part of
  // the page they just used, or under the header for the page as a
  // whole.
  function showBanner(text, kind, near) {
    var b = $('banner');
    var after = near || document.querySelector('header');
    if (after && after.nextElementSibling !== b) after.insertAdjacentElement('afterend', b);
    b.textContent = text;
    b.className = 'banner ' + (kind || 'error');
    b.hidden = !text;
    if (text && b.scrollIntoView) b.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
  }

  // What a failed call means, in words the user can act on. The server's
  // own message is kept: it is written to be read.
  function explain(err, what) {
    if (!(err instanceof ApiError)) return what + ': ' + (err && err.message ? err.message : String(err));
    var b = err.body || {};
    switch (err.status) {
      case 409:
        if (b.needs_consent) return 'TACC wants you to approve this access point again: click Connect TACC.';
        if (b.connected === false) return 'Your TACC account is not connected yet: click Connect TACC.';
        return what + ': ' + err.message;
      case 403:
        if (/HTTP_API_JOB_IDTOKEN_SCOPES|IDTOKEN/i.test(err.message)) {
          return what + ': ' + err.message + ' The administrator of this access point has to allow glidein tokens (see the annex documentation).';
        }
        return what + ': ' + err.message;
      case 501:
        return what + ': this access point does not offer it (' + err.message + ').';
      case 502:
        return what + ': TACC or the credential service failed; try again. (' + err.message + ')';
      case 503:
        return what + ": the access point's credential service (credd) is not running; tell its administrator. (" + err.message + ')';
      default:
        return what + ': ' + err.message;
    }
  }

  // ---- form memory (per browser; never required) ----

  function readStore() {
    try {
      return JSON.parse(window.localStorage.getItem(STORE_KEY) || '{}') || {};
    } catch (e) {
      return {};
    }
  }

  function loadForm() {
    var saved = readStore();
    FIELDS.forEach(function (f) {
      if (typeof saved[f] === 'string' && saved[f] !== '') $(f).value = saved[f];
    });
    CHECKS.forEach(function (f) {
      if (typeof saved[f] === 'boolean') $(f).checked = saved[f];
    });
    return saved;
  }

  // A cluster's own stored values. Before there was a choice of cluster,
  // they were stored with the others and were Stampede3's, and "from"
  // was always stored, as its default.
  function clusterValues(saved, id) {
    if (saved.clusters && saved.clusters[id]) return saved.clusters[id];
    var v = {};
    if (id !== FIRST_CLUSTER) return v;
    CLUSTER_FIELDS.forEach(function (f) {
      if (typeof saved[f] === 'string') v[f] = saved[f];
    });
    if (v.from === clusterOf(FIRST_CLUSTER).from) v.from = '';
    return v;
  }

  // Fills the cluster's own fields; the queue is chosen with the list.
  function showClusterValues(v) {
    CLUSTER_FIELDS.forEach(function (f) {
      if (f !== 'queue') $(f).value = typeof v[f] === 'string' ? v[f] : '';
    });
    if (!$('hours').value) $('hours').value = '4';
  }

  // Called on every edit, so a value is kept on top of what was stored
  // before: the access point and connector lists may not have loaded yet.
  function saveForm() {
    var v = readStore();
    FIELDS.forEach(function (f) {
      v[f] = $(f).value;
    });
    CHECKS.forEach(function (f) {
      v[f] = $(f).checked;
    });
    var mine = {};
    CLUSTER_FIELDS.forEach(function (f) {
      mine[f] = $(f).value;
    });
    v.clusters = v.clusters || {};
    v.clusters[state.cluster] = mine;
    v.cluster = state.cluster;
    if ($('schedd').value) v.schedd = $('schedd').value;
    if (state.connector) v.connector = state.connector.id;
    try {
      window.localStorage.setItem(STORE_KEY, JSON.stringify(v));
    } catch (e) {
      /* private window or storage disabled: nothing to remember */
    }
  }

  // ---- TACC connection ----

  // A connector whose tokens may be kept in the credd names the credd
  // service they go under.
  function isTapisConnector(c) {
    return !!c.credd_service;
  }

  function loadConnectors(preferred) {
    return request('/connect')
      .then(function (list) {
        var all = Array.isArray(list) ? list : [];
        state.connectors = all.filter(isTapisConnector);
        var pick = $('connector');
        pick.textContent = '';
        state.connectors.forEach(function (c) {
          var o = document.createElement('option');
          o.value = c.id;
          o.textContent = c.id;
          pick.appendChild(o);
        });
        $('connector-pick').hidden = state.connectors.length < 2;
        var want = preferred || (state.connector && state.connector.id);
        var chosen = state.connectors.filter(function (c) {
          return c.id === want;
        })[0];
        if (!chosen) {
          chosen = state.connectors.filter(function (c) {
            return /tacc|tapis/i.test(c.id);
          })[0] || state.connectors[0] || null;
        }
        state.connector = chosen;
        if (chosen) pick.value = chosen.id;
        return showConnection().then(accountAfterConnect);
      })
      .catch(function (err) {
        setPill('Unknown', 'warn');
        showBanner(explain(err, 'Could not list your connected accounts'));
      });
  }

  function setPill(text, kind) {
    var p = $('tacc-status');
    p.textContent = text;
    p.className = 'pill ' + (kind || '');
  }

  function showConnection() {
    var c = state.connector;
    $('btn-connect').hidden = false;
    $('btn-store').disabled = !c || !c.connected;
    if (!c) {
      setPill('No TACC connector on this access point', 'bad');
      $('btn-connect').hidden = true;
      showBanner('This access point has no TACC connector. Its administrator configures one (a site connector with TOKEN_FORMAT = tapis and CREDD = true); see the annex documentation.', 'warn');
      return Promise.resolve();
    }
    if (!c.connected) {
      setPill('Not connected', 'bad');
      return Promise.resolve();
    }
    $('btn-connect').textContent = 'Reconnect TACC';
    return request(connectorPath(c.id) + '/credd')
      .then(function (s) {
        var who = c.provider_subject ? ' as ' + c.provider_subject : '';
        if (s.stored) {
          var until = s.expires_at ? ' (token good until ' + new Date(s.expires_at).toLocaleString() + ')' : '';
          setPill('Connected' + who + until, 'ok');
        } else {
          setPill('Connected' + who + '; no token stored yet', 'ok');
        }
      })
      .catch(function (err) {
        if (err instanceof ApiError && err.status === 409 && err.body && err.body.connected === false) {
          setPill(err.body.needs_consent ? 'Needs your approval again' : 'Not connected', 'bad');
          return;
        }
        setPill('Connected', 'ok');
        showBanner(explain(err, 'Could not read your stored TACC token'), 'warn');
      });
  }

  function connect() {
    var c = state.connector;
    if (!c || !c.connect_url) return;
    // A new window: the OAuth flow ends on the access point's own
    // connectors page, not back here. Coming back to this tab re-checks.
    window.open(c.connect_url, '_blank', 'noopener');
    setPill('Waiting for TACC…', 'warn');
  }

  function storeToken() {
    var c = state.connector;
    if (!c) return Promise.reject(new Error('no TACC connector'));
    return request(connectorPath(c.id) + '/credd', { method: 'POST' }).then(function (r) {
      showConnection();
      return r;
    });
  }

  // ---- your TACC account: $SCRATCH and allocations ----
  //
  // probe.sh runs as a Tapis FORK job on a login node of the chosen
  // cluster, outside Slurm, so it charges nothing. Submitting it also sets
  // up the user's Tapis system there, so the first launch afterwards
  // needs nothing typed. Each cluster has its own $SCRATCH, allocations
  // and system.

  var ACCOUNT_KEY = 'tapis-annex.account.v1';
  var PROBE_MARKER = 'TapisAnnexProbe';
  var PROBE_FILE = 'probe.out';
  var PROBE_TIMEOUT = 10 * 60 * 1000;

  // What probe.sh prints: scratch=<path> and
  // allocation=<name>|<SUs>|<expires>. Anything else, or a value of the
  // wrong shape, is ignored.
  function parseProbe(text) {
    var out = { scratch: '', allocations: [] };
    String(text || '')
      .split(/\r?\n/)
      .forEach(function (line) {
        var m = /^scratch=(.*)$/.exec(line);
        if (m) {
          var s = m[1].trim().replace(/\/+$/, '');
          if (SHAPES.scratch.test(s)) out.scratch = s;
          return;
        }
        m = /^allocation=([^|]*)\|([^|]*)\|(.*)$/.exec(line);
        if (!m) return;
        var name = m[1].trim();
        if (!name || !SHAPES.project.test(name)) return;
        if (out.allocations.some(function (a) { return a.name === name; })) return;
        out.allocations.push({ name: name, sus: m[2].trim(), expires: m[3].trim() });
      });
    return out;
  }

  function buildProbeSubmit(f, service) {
    var cl = clusterOf(f.cluster);
    var lines = [
      '# Looks up your ' + cl.name + ' $SCRATCH and allocations, for the TACC Annex site app.',
      '# A Tapis FORK job: it runs on a login node and charges no allocation.',
      'universe = grid',
      f.gridtype ? 'grid_resource = tapis ' + f.tenant : 'grid_resource = batch tapis',
      'executable = probe.sh',
      'output = ' + PROBE_FILE,
      'error = probe.err',
      'log = probe.log',
      'batch_name = tacc-account',
      'batch_runtime = 300',
      '+remote_TapisJobType = "FORK"',
      '+remote_TapisBaseUrl = ' + adString(f.tenant),
      '+remote_TapisCreddService = ' + adString(service),
      '+remote_TapisSetupFrom = ' + adString(f.from),
    ];
    if (f.scratch) lines.push('+remote_TapisSetupRoot = ' + adString(f.scratch));
    lines.push('+' + PROBE_MARKER + ' = true', '+TapisAnnexCluster = ' + adString(cl.id), 'queue', '');
    return lines.join('\n');
  }

  // Before there was a choice of cluster, the key had none: Stampede3's.
  function accountKey(cluster) {
    var key = state.owner + ' ' + (state.connector ? state.connector.id : '');
    return cluster === FIRST_CLUSTER ? key : key + ' ' + cluster;
  }

  function loadAccount(cluster) {
    try {
      var all = JSON.parse(window.localStorage.getItem(ACCOUNT_KEY) || '{}') || {};
      return all[accountKey(cluster)] || null;
    } catch (e) {
      return null;
    }
  }

  function saveAccount(acc, cluster) {
    try {
      var all = JSON.parse(window.localStorage.getItem(ACCOUNT_KEY) || '{}') || {};
      all[accountKey(cluster)] = acc;
      window.localStorage.setItem(ACCOUNT_KEY, JSON.stringify(all));
    } catch (e) {
      /* private window or storage disabled: looked up again next time */
    }
  }

  function setAccountStatus(text) {
    $('account-status').textContent = text;
  }

  function allocationLabel(a) {
    var parts = [];
    if (a.sus !== '') parts.push(a.sus + ' SUs');
    if (a.expires !== '') parts.push('expires ' + a.expires);
    return a.name + (parts.length ? ' — ' + parts.join(', ') : '');
  }

  // The account fields as they are before a lookup, for a cluster that
  // has had none.
  function resetAccountView() {
    $('scratch-hint').textContent = 'Read from your account once TACC is connected; your first launch makes your Tapis system there.';
    $('main-grid').insertBefore($('scratch-field'), $('project-field'));
    $('project-choice').textContent = '';
    $('project-choice').hidden = true;
    $('project').hidden = false;
    $('project-hint').textContent = 'Read from your account once TACC is connected. Optional with only one.';
    setAccountStatus('');
  }

  // Shows what the probe found: $SCRATCH in its field, and the
  // allocations as a choice, preselected when there is one.
  function applyAccount(acc) {
    if (!acc) return;
    var name = currentCluster().name;
    if (acc.scratch) {
      if (!$('scratch').value) $('scratch').value = acc.scratch;
      $('scratch-hint').textContent = 'Your $SCRATCH on ' + name + ', read from your account.';
      // Found, it is one thing fewer to look at.
      if ($('scratch').value === acc.scratch) $('advanced-grid').insertBefore($('scratch-field'), $('advanced-grid').firstChild);
    }
    var sel = $('project-choice');
    // From taccinfo, with a balance and an expiry, names are spelled as
    // TACC's sbatch check wants them. From Slurm's list alone they are
    // lowercase, which that check refuses: offer none of those.
    var allocs = (acc.allocations || []).filter(function (a) {
      return a.sus || a.expires;
    });
    var slurm = (acc.allocations || []).filter(function (a) {
      return !a.sus && !a.expires;
    });
    if (!allocs.length) {
      if (slurm.length) slurmOnly(slurm);
      return;
    }
    sel.textContent = '';
    var current = $('project').value;
    var known = allocs.some(function (a) { return a.name.toLowerCase() === current.toLowerCase(); });
    if (allocs.length > 1 && !known) {
      var none = document.createElement('option');
      none.value = '';
      none.textContent = 'Choose the allocation to charge…';
      sel.appendChild(none);
    }
    allocs.forEach(function (a) {
      var o = document.createElement('option');
      o.value = a.name;
      o.textContent = allocationLabel(a);
      sel.appendChild(o);
    });
    var other = document.createElement('option');
    other.value = '\u0000other';
    other.textContent = 'Another charge code…';
    sel.appendChild(other);
    if (known) {
      sel.value = allocs.filter(function (a) { return a.name.toLowerCase() === current.toLowerCase(); })[0].name;
    } else if (current) {
      sel.value = '\u0000other';
    } else {
      sel.value = allocs.length === 1 ? allocs[0].name : '';
    }
    sel.hidden = false;
    syncAllocation();
    $('project-hint').textContent =
      allocs.length === 1 ? 'Your only allocation on ' + name + '.' : 'Your allocations on ' + name + ', with what is left.';
  }

  function slurmOnly(slurm) {
    var names = slurm.map(function (a) {
      return a.name;
    });
    // An earlier lookup may have filled in Slurm's spelling.
    if (names.indexOf($('project').value) >= 0) $('project').value = '';
    $('project-choice').hidden = true;
    $('project').hidden = false;
    $('project-hint').textContent =
      names.length === 1 && !$('project').value
        ? 'Left blank, TACC charges your only allocation (' + names[0] + ' in Slurm).'
        : 'Slurm lists ' + names.join(', ') + '; give the project as taccinfo spells it, e.g. TG-ABC123456.';
  }

  function syncAllocation() {
    var sel = $('project-choice');
    if (sel.hidden) return;
    var other = sel.value === '\u0000other';
    $('project').hidden = !other;
    if (!other) $('project').value = sel.value;
  }

  function getText(path) {
    return fetch(API + path, { credentials: 'include' }).then(function (res) {
      return res.text().then(function (text) {
        if (!res.ok) throw new ApiError(res.status, text || 'HTTP ' + res.status);
        return text;
      });
    });
  }

  function probeJobs() {
    var params = {
      constraint: PROBE_MARKER + ' =?= true',
      projection: 'ClusterId,ProcId,JobStatus,HoldReason,HoldReasonCode,QDate,TapisAnnexCluster',
      limit: '20',
    };
    return request('/jobs?' + query(params)).then(function (r) {
      return (r.jobs || []).slice().sort(function (a, b) {
        return (b.QDate || 0) - (a.QDate || 0);
      });
    });
  }

  function waitForProbe(id, started) {
    return probeJobs().then(function (jobs) {
      var j = jobs.filter(function (x) { return x.ClusterId + '.' + x.ProcId === id; })[0];
      if (!j) throw new Error('the lookup job ' + id + ' left the queue');
      if (j.JobStatus === 4) return id;
      if (j.JobStatus === 5 && j.HoldReasonCode !== 16) throw new Error(glideinStatus(j).replace(/^Stopped: /, ''));
      if (j.JobStatus === 3) throw new Error('the lookup job was removed');
      if (Date.now() - started > PROBE_TIMEOUT) throw new Error('it took more than ' + PROBE_TIMEOUT / 60000 + ' minutes');
      return new Promise(function (resolve) {
        window.setTimeout(resolve, 5000);
      }).then(function () {
        return waitForProbe(id, started);
      });
    });
  }

  function probeForm(cl) {
    var f = {
      cluster: cl.id,
      tenant: ($('tenant').value.trim() || 'https://tacc.tapis.io').replace(/\/+$/, ''),
      from: $('from').value.trim() || cl.from,
      scratch: $('scratch').value.trim().replace(/\/+$/, ''),
      gridtype: $('gridtype').checked,
    };
    need('tenant', f.tenant, 'The Tapis tenant');
    need('from', f.from, 'The system to copy');
    if (f.scratch) need('scratch', f.scratch, 'The $SCRATCH directory');
    return f;
  }

  // Looks the chosen cluster's account up: picks up a lookup still
  // running from an earlier visit, or submits one. What it says is shown
  // only while that cluster is still the one chosen.
  function probeAccount() {
    var cl = currentCluster();
    if (state.probing[cl.id]) return state.probing[cl.id];
    var c = state.connector;
    if (!c || !c.connected || !SHAPES.service.test(c.credd_service || '')) return Promise.resolve();
    var shown = function () {
      return state.cluster === cl.id;
    };
    var status = function (text) {
      if (shown()) setAccountStatus(text);
    };
    $('btn-account').hidden = true;
    status('Looking up your ' + cl.name + ' account (about a minute; no allocation is charged)…');
    var started = Date.now();
    var id;
    state.probing[cl.id] = probeJobs()
      .then(function (jobs) {
        var running = jobs.filter(function (j) {
          return (j.JobStatus === 1 || j.JobStatus === 2 || j.JobStatus === 4) && (j.TapisAnnexCluster || FIRST_CLUSTER) === cl.id;
        })[0];
        if (running) return running.ClusterId + '.' + running.ProcId;
        var f = probeForm(cl);
        return storeToken()
          .catch(function (err) {
            throw new Error(explain(err, 'Could not store your TACC token'));
          })
          .then(function () {
            return fetch('probe.sh', { credentials: 'include' });
          })
          .then(function (res) {
            if (!res.ok) throw new Error('could not read probe.sh from this app (HTTP ' + res.status + ')');
            return res.blob();
          })
          .then(function (blob) {
            return request('/jobs', { method: 'POST', body: JSON.stringify({ submit_file: buildProbeSubmit(f, c.credd_service) }) }).then(function (r) {
              var jid = (r.job_ids || [])[0];
              if (!jid) throw new Error('the access point returned no job');
              var form = new FormData();
              form.append('executable', blob, 'probe.sh');
              return request('/jobs/' + encodeURIComponent(jid) + '/input/multipart', { method: 'POST', body: form })
                .catch(function (err) {
                  return removeJobs([jid]).then(function () {
                    throw err;
                  });
                })
                .then(function () {
                  return jid;
                });
            });
          });
      })
      .then(function (jid) {
        id = jid;
        return waitForProbe(id, started);
      })
      .then(function () {
        return getText('/jobs/' + encodeURIComponent(id) + '/stdout');
      })
      .then(function (text) {
        var acc = parseProbe(text);
        acc.at = Date.now();
        saveAccount(acc, cl.id);
        if (shown()) {
          applyAccount(acc);
          saveForm();
        }
        var n = acc.allocations.length;
        status('Found ' + (acc.scratch ? 'your $SCRATCH and ' : '') + n + ' allocation' + (n === 1 ? '' : 's') + ' on ' + cl.name + '.');
        return removeJobs([id]);
      })
      .catch(function (err) {
        status('Could not look up your ' + cl.name + ' account: ' + (err.message || String(err)));
        if (id) return removeJobs([id]);
      })
      .then(function () {
        state.probing[cl.id] = null;
        if (shown()) $('btn-account').hidden = false;
      });
    return state.probing[cl.id];
  }

  // After the connection is known, or another cluster is chosen: show
  // what was found before, or look it up the first time.
  function accountAfterConnect() {
    var c = state.connector;
    if (!c || !c.connected) return;
    var cl = currentCluster();
    if (state.probing[cl.id]) {
      $('btn-account').hidden = true;
      setAccountStatus('Looking up your ' + cl.name + ' account (about a minute; no allocation is charged)…');
      return;
    }
    var acc = loadAccount(cl.id);
    if (acc) {
      applyAccount(acc);
      if (acc.at) setAccountStatus('Read from your ' + cl.name + ' account on ' + new Date(acc.at).toLocaleDateString() + '.');
      $('btn-account').hidden = false;
      return;
    }
    probeAccount();
  }

  // ---- access point ----

  // The access point this server submits the user's jobs to: the glidein
  // is submitted there, and its token is signed for it. Servers before
  // whoami named it answer nothing, and the user chooses.
  function loadHome() {
    return request('/whoami')
      .then(function (w) {
        return String(w.schedd || (w.assignment && w.assignment.schedd) || '');
      })
      .catch(function () {
        return '';
      });
  }

  function byName(a, b) {
    var x = String(a.Name).toLowerCase(),
      y = String(b.Name).toLowerCase();
    return x < y ? -1 : x > y ? 1 : 0;
  }

  // The access points to offer: this server's own, alone, when the
  // collector lists it; otherwise every usable one, by name.
  function pickSchedds(ads, home) {
    ads = (ads || [])
      .filter(function (a) {
        return a.Name && a.CollectorHost;
      })
      .sort(byName);
    var own = home
      ? ads.filter(function (a) {
          return String(a.Name).toLowerCase() === String(home).toLowerCase();
        })[0]
      : null;
    return { ads: own ? [own] : ads, own: own || null };
  }

  function loadSchedds(preferred, home) {
    var params = { projection: 'Name,Machine,CollectorHost', limit: '200' };
    return request('/collector/ads/schedd?' + query(params))
      .then(function (r) {
        var picked = pickSchedds(r.ads, home);
        var ads = picked.ads,
          own = picked.own;
        state.home = own ? own.Name : '';
        state.schedds = ads;
        var sel = $('schedd');
        sel.textContent = '';
        // No guess means no choice: a pool lists many schedds, and the
        // browser's default, the first, is one the glidein was never meant
        // for.
        var none = document.createElement('option');
        none.value = '';
        none.textContent = 'Choose the access point…';
        sel.appendChild(none);
        ads.forEach(function (a) {
          var o = document.createElement('option');
          o.value = a.Name;
          o.textContent = a.Name;
          sel.appendChild(o);
        });
        var host = window.location.hostname.toLowerCase();
        var guess = ads.filter(function (a) {
          return a.Name === preferred;
        })[0];
        guess = guess || ads.filter(function (a) {
          return String(a.Machine || '').toLowerCase() === host || String(a.Name).toLowerCase().split('@').pop() === host;
        })[0];
        guess = guess || (ads.length === 1 ? ads[0] : null);
        sel.value = guess ? guess.Name : '';
        sel.disabled = Boolean(own);
        $('schedd-hint').textContent = own
          ? 'The access point this page submits to.'
          : home
            ? 'This page submits to ' + home + ', which the collector does not list; choose the access point.'
            : '';
        if (!guess && ads.length) {
          var more = sel.closest('details');
          if (more) more.open = true;
        }
        if (!ads.length) showBanner('No access point (schedd) is advertised to the collector; launching needs one.', 'warn');
        scheddChanged();
      })
      .catch(function (err) {
        showBanner(explain(err, 'Could not list the access points'), 'warn');
      });
  }

  // The collectors the schedd reports to, as the glidein's --pool. A
  // schedd advertises them space- or comma-separated; the glidein gets a
  // comma-separated list.
  function poolOf(schedd) {
    return String(schedd.CollectorHost || '')
      .split(/[\s,]+/)
      .filter(Boolean)
      .join(',');
  }

  // HTCondor's feature:HPC_ANNEX adds the access point's annex collector
  // (ANNEX_COLLECTOR) to the collectors its schedd reports to, and always
  // names it with ?sock=ap_collector.
  function annexCollectorOf(schedd) {
    return (
      poolOf(schedd)
        .split(',')
        .filter(function (c) {
          return /[?&]sock=ap_collector(&|$)/.test(c);
        })[0] || ''
    );
  }

  // The glidein's --pool and --ccb. An annex collector accepts the glidein's
  // token, so it is both; without one, the glidein uses the schedd's
  // collectors.
  function glideinCollectors(f, schedd) {
    var ccb = f.ccb || annexCollectorOf(schedd);
    return { pool: ccb || poolOf(schedd), ccb: ccb };
  }

  function scheddChanged() {
    var schedd = chosenSchedd();
    var found = schedd ? annexCollectorOf(schedd) : '';
    $('ccb').placeholder = found || "the access point's collector";
    var hint = $('ccb-hint');
    if (!schedd) {
      hint.textContent = "The access point's ANNEX_COLLECTOR, found from the access point you choose.";
    } else if (found) {
      hint.textContent = 'Blank uses ' + found + ', the annex collector ' + schedd.Name + ' reports to.';
    } else {
      hint.textContent =
        schedd.Name +
        ' reports to no annex collector (HTCondor\'s feature:HPC_ANNEX). Give one here, or the glidein uses the pool\'s collectors, which must accept your token.';
    }
    // Whether, and where, the glideins' slots can be counted.
    refreshSlots();
  }

  function chosenSchedd() {
    var name = $('schedd').value;
    return state.schedds.filter(function (a) {
      return a.Name === name;
    })[0];
  }

  // ---- clusters and queues ----

  function currentCluster() {
    return clusterOf(state.cluster) || CLUSTERS[0];
  }

  function fillClusters() {
    var sel = $('cluster');
    sel.textContent = '';
    CLUSTERS.forEach(function (c) {
      var o = document.createElement('option');
      o.value = c.id;
      o.textContent = c.name;
      sel.appendChild(o);
    });
    sel.value = state.cluster;
  }

  // Everything on the page that names the cluster, or depends on it.
  function showCluster(values) {
    var cl = currentCluster();
    document.querySelectorAll('.cluster-name').forEach(function (n) {
      n.textContent = cl.name;
    });
    $('from').placeholder = cl.from;
    $('cluster-hint').textContent =
      cl.arch === 'X86_64'
        ? ''
        : cl.name + "'s nodes are Arm (" + cl.arch + '): your jobs need Arm programs, and requirements = (Arch == "' + cl.arch +
          '") in their submit files.';
    showClusterValues(values);
    fillQueues(values.queue);
  }

  function clusterChanged() {
    // The cluster being left keeps what was typed for it.
    saveForm();
    state.cluster = (clusterOf($('cluster').value) || clusterOf(FIRST_CLUSTER)).id;
    showCluster(clusterValues(readStore(), state.cluster));
    resetAccountView();
    $('btn-account').hidden = true;
    accountAfterConnect();
    saveForm();
  }

  function fillQueues(saved) {
    var cl = currentCluster();
    var sel = $('queue');
    sel.textContent = '';
    cl.queues.forEach(function (q) {
      var o = document.createElement('option');
      o.value = q.name;
      o.textContent = q.label;
      sel.appendChild(o);
    });
    if (saved) sel.value = saved;
    if (!sel.value) sel.value = cl.queue;
    queueChanged();
  }

  function currentQueue() {
    var cl = currentCluster();
    var name = $('queue').value;
    return (
      cl.queues.filter(function (q) {
        return q.name === name;
      })[0] || cl.queues[0]
    );
  }

  function maxNodes(q) {
    return Math.min(MAX_NODES, q.jobs || MAX_NODES);
  }

  function queueChanged() {
    var q = currentQueue();
    $('hours').max = String(q.hours);
    $('nodes').max = String(maxNodes(q));
    // What was chosen for a longer or larger queue is the most this one
    // allows.
    if (Number($('hours').value) > q.hours) $('hours').value = String(q.hours);
    if (Number($('nodes').value) > maxNodes(q)) $('nodes').value = String(maxNodes(q));
    var nodes = maxNodes(q) < MAX_NODES ? ', and ' + maxNodes(q) + ' nodes at once' : '';
    $('queue-hint').textContent = 'At most ' + q.hours + ' hours' + nodes + '. Your allocation is charged for whole nodes.';
  }

  // ---- launching ----

  // Values go into a submit file. All of them are checked against these
  // shapes first, so none can carry a quote, a newline or a $ macro.
  var SHAPES = {
    scratch: /^\/[A-Za-z0-9._\/-]+$/,
    project: /^[A-Za-z0-9._-]*$/,
    tenant: /^https:\/\/[A-Za-z0-9.-]+(:[0-9]+)?\/?$/,
    from: /^[A-Za-z0-9][A-Za-z0-9._-]*$/,
    annex: /^[A-Za-z0-9._-]+$/,
    // \[ and \]: an IPv6 address. (In JavaScript, [] is an empty class.)
    ccb: /^[\[\]A-Za-z0-9._:<>?&=,-]*$/,
    tarball: /^(https?:\/\/[A-Za-z0-9._~:\/?#@!&()*+,;=%-]+)?$/,
    schedd: /^[A-Za-z0-9._@:-]+$/,
    pool: /^[\[\]A-Za-z0-9._:<>?&=,-]+$/,
    owner: /^[A-Za-z0-9._-]+$/,
    service: /^[A-Za-z0-9._-]+$/,
  };

  function int(id, min, max, what) {
    var n = Number($(id).value);
    if (!Number.isInteger(n) || n < min || n > max) throw new Error(what + ' must be a whole number from ' + min + ' to ' + max + '.');
    return n;
  }

  function need(shape, value, what) {
    if (!SHAPES[shape].test(value)) throw new Error(what + ' "' + value + '" is not valid.');
    return value;
  }

  function readForm() {
    var cl = currentCluster();
    var q = currentQueue();
    var f = {
      cluster: cl.id,
      scratch: $('scratch').value.trim().replace(/\/+$/, ''),
      project: $('project').value.trim(),
      queue: q.name,
      nodes: int('nodes', 1, maxNodes(q), 'Nodes on ' + q.name),
      hours: int('hours', 1, q.hours, 'Hours on ' + q.name),
      idle: int('idle', 1, 1440, 'Idle shutdown'),
      tenant: ($('tenant').value.trim() || 'https://tacc.tapis.io').replace(/\/+$/, ''),
      from: $('from').value.trim() || cl.from,
      cores: $('cores').value.trim() ? int('cores', 1, 4096, 'Cores per node') : q.cores,
      annex: $('annex').value.trim() || 'tacc-' + state.owner,
      ccb: $('ccb').value.trim(),
      tarball: $('tarball').value.trim(),
      requireTarget: $('require-target').checked,
      gridtype: $('gridtype').checked,
    };
    // Needed only to make the user's Tapis system; once it exists,
    // tapis_gahp reads the directory from it.
    if (f.scratch) need('scratch', f.scratch, 'The $SCRATCH directory');
    if (!$('project-choice').hidden && $('project-choice').value === '') throw new Error('Choose the allocation to charge.');
    need('project', f.project, 'The allocation');
    need('tenant', f.tenant, 'The Tapis tenant');
    need('from', f.from, 'The system to copy');
    need('annex', f.annex, 'The annex name');
    need('ccb', f.ccb, 'The CCB address');
    need('tarball', f.tarball, 'The tarball URL');
    return f;
  }

  // One argument for a submit file's arguments = "..." (the new syntax):
  // single quotes group it. Every value was shape-checked, so none holds
  // a quote.
  function arg(v) {
    return "'" + String(v) + "'";
  }

  function adString(v) {
    return '"' + String(v).replace(/\\/g, '\\\\').replace(/"/g, '\\"') + '"';
  }

  function buildSubmit(f, schedd, service, requestID, owner) {
    var cl = clusterOf(f.cluster);
    var c = glideinCollectors(f, schedd);
    var args = [
      '--schedd', arg(schedd.Name),
      // An annex collector knows the schedd too, as HTCondor's own annex
      // assumes (ANNEX_COLLECTOR).
      '--pool', arg(c.pool),
      '--owner', arg(owner),
      '--token', TOKEN_FILE,
      '--annex-name', arg(f.annex),
      '--request-id', arg(requestID),
      '--idle', String(f.idle * 60),
      '--lifetime', String(f.hours * 3600),
    ];
    if (c.ccb) args.push('--ccb', arg(c.ccb));
    if (f.tarball) args.push('--tarball-url', arg(f.tarball));
    if (f.requireTarget) args.push('--require-target');
    var lines = [
      '# A ' + cl.name + ' annex glidein, from the TACC Annex site app.',
      'universe = grid',
      f.gridtype ? 'grid_resource = tapis ' + f.tenant : 'grid_resource = batch tapis',
      'executable = glidein.sh',
      'arguments = "' + args.join(' ') + '"',
      'transfer_input_files = ' + TOKEN_FILE,
      'transfer_output_files = ' + LOG_FILE,
      'output = glidein.out',
      'error = glidein.err',
      'log = glidein.log',
      'batch_name = ' + f.annex,
      'batch_queue = ' + f.queue,
      'batch_runtime = ' + f.hours * 3600,
    ];
    if (f.project) lines.push('batch_project = ' + f.project);
    lines.push(
      '+remote_RequestCpus = ' + f.cores,
      // Slurm's --mem. The glidein takes the whole node whatever this
      // asks; Vista's Slurm records its nodes' memory as 1 MB and refuses
      // more, and Tapis would otherwise ask for 100.
      '+remote_RequestMemory = 1',
      '+remote_TapisBaseUrl = ' + adString(f.tenant),
      '+remote_TapisCreddService = ' + adString(service),
      '+remote_TapisSetupFrom = ' + adString(f.from)
    );
    if (f.scratch) lines.push('+remote_TapisSetupRoot = ' + adString(f.scratch));
    lines.push(
      '+' + MARKER + ' = true',
      '+TapisAnnexName = ' + adString(f.annex),
      '+TapisAnnexCluster = ' + adString(cl.id),
      'queue ' + f.nodes,
      ''
    );
    return lines.join('\n');
  }

  function fetchGlidein() {
    // Relative: the injected <base href> points it at this app's files.
    return fetch('glidein.sh', { credentials: 'include' }).then(function (res) {
      if (!res.ok) throw new Error('could not read glidein.sh from this app (HTTP ' + res.status + ')');
      return res.blob();
    });
  }

  function uploadGlidein(jobID, glidein, lifetime, retried) {
    var form = new FormData();
    form.append('executable', glidein, 'glidein.sh');
    form.append('htcondor_idtoken', JSON.stringify({ name: TOKEN_FILE, scopes: TOKEN_SCOPES, lifetime: lifetime }));
    return request('/jobs/' + encodeURIComponent(jobID) + '/input/multipart', { method: 'POST', body: form }).catch(function (err) {
      // A lower HTTP_API_JOB_IDTOKEN_MAX_LIFETIME is named in the refusal.
      var m = err instanceof ApiError && err.status === 400 && /limit of ([0-9]+) seconds/.exec(err.message);
      if (m && !retried) {
        var limit = Number(m[1]);
        if (limit >= lifetime - QUEUE_WAIT_ALLOWANCE + 3600) return uploadGlidein(jobID, glidein, limit, true);
      }
      throw err;
    });
  }

  function removeJobs(ids) {
    return Promise.all(
      ids.map(function (id) {
        return request('/jobs/' + encodeURIComponent(id), { method: 'DELETE' }).catch(function () {
          return null;
        });
      })
    );
  }

  // Launch's messages, under the Launch button.
  function say(text, kind) {
    showBanner(text, kind, $('launch-actions'));
  }

  function launch(ev) {
    ev.preventDefault();
    say('');
    var status = $('launch-status');
    var f;
    try {
      f = readForm();
    } catch (e) {
      say(e.message);
      return;
    }
    if (!SHAPES.owner.test(state.owner)) {
      say('Your user name cannot be passed to the glidein.');
      return;
    }
    var schedd = chosenSchedd();
    if (!schedd) {
      say('Choose the access point (schedd) under Advanced.');
      return;
    }
    if (!SHAPES.schedd.test(schedd.Name) || !SHAPES.pool.test(glideinCollectors(f, schedd).pool)) {
      say('The access point ' + schedd.Name + ' advertises a name or collector this app cannot pass to the glidein.');
      return;
    }
    var c = state.connector;
    if (!c) {
      say('This access point has no TACC connector; see the annex documentation.');
      return;
    }
    if (!SHAPES.service.test(c.credd_service)) {
      say('The TACC connector has an unexpected credential name: ' + c.credd_service);
      return;
    }
    saveForm();
    var btn = $('btn-launch');
    btn.disabled = true;
    var lifetime = Math.min(f.hours * 3600 + QUEUE_WAIT_ALLOWANCE, MAX_TOKEN_LIFETIME);
    var requestID = 'tacc-' + Date.now().toString(36);
    var glidein;
    var jobIDs = [];
    status.textContent = 'Storing your TACC token…';
    storeToken()
      .catch(function (err) {
        throw new Error(explain(err, 'Could not store your TACC token'));
      })
      .then(function () {
        status.textContent = 'Reading the glidein…';
        return fetchGlidein();
      })
      .then(function (blob) {
        glidein = blob;
        status.textContent = 'Submitting ' + f.nodes + ' glidein' + (f.nodes > 1 ? 's' : '') + '…';
        return request('/jobs', { method: 'POST', body: JSON.stringify({ submit_file: buildSubmit(f, schedd, c.credd_service, requestID, state.owner) }) }).catch(function (err) {
          throw new Error(explain(err, 'The access point refused the glidein job'));
        });
      })
      .then(function (r) {
        jobIDs = r.job_ids || [];
        var chain = Promise.resolve();
        jobIDs.forEach(function (id, i) {
          chain = chain.then(function () {
            status.textContent = 'Sending the glidein and its token to job ' + id + ' (' + (i + 1) + ' of ' + jobIDs.length + ')…';
            return uploadGlidein(id, glidein, lifetime, false);
          });
        });
        return chain.catch(function (err) {
          // Jobs that never get their input stay held; take them all away.
          return removeJobs(jobIDs).then(function () {
            throw new Error(explain(err, 'Could not give the glidein its token') + ' The glidein jobs were removed.');
          });
        });
      })
      .then(function () {
        status.textContent = '';
        say(
          'Launched ' + jobIDs.length + ' glidein' + (jobIDs.length > 1 ? 's' : '') + ' (' + jobIDs.join(', ') +
            '). Each joins this access point as an Execution Point once ' + clusterOf(f.cluster).name + ' starts it.',
          'ok'
        );
        refreshGlideins();
      })
      .catch(function (err) {
        status.textContent = '';
        say(err.message || String(err));
      })
      .then(function () {
        btn.disabled = false;
      });
  }

  // ---- the list ----

  var ATTRS = ['ClusterId', 'ProcId', 'JobStatus', 'HoldReason', 'HoldReasonCode', 'QDate', 'GridJobId', 'ExitCode', 'TapisAnnexName', 'TapisAnnexCluster', 'BatchQueue', 'EnteredCurrentStatus'];

  // A job's cluster, by name; jobs from before the choice ran on Stampede3.
  function clusterName(id) {
    var cl = clusterOf(id);
    return cl ? cl.name : String(id);
  }

  function glideinStatus(j) {
    var where = clusterName(j.TapisAnnexCluster);
    switch (j.JobStatus) {
      case 1:
        return j.GridJobId ? 'In ' + where + '’s queue' : 'Setting up TACC and submitting';
      case 2:
        return 'Running on ' + where;
      case 3:
        return 'Being removed';
      case 4:
        if (j.ExitCode === 0) return 'Finished';
        var why = state.glideinErrors[j.ClusterId + '.' + j.ProcId];
        return 'Glidein failed (exit ' + j.ExitCode + ')' + (why ? ': ' + why : '');
      case 5:
        if (j.HoldReasonCode === 16) return 'Uploading the glidein';
        var r = j.HoldReason || 'no reason given';
        if (/log in once over SSH/.test(r)) return 'Stopped: log in to ' + where + ' over SSH once, then remove this and launch again. (' + r + ')';
        if (/asking Tapis for your \$SCRATCH/.test(r)) return 'Stopped: your $SCRATCH on ' + where + ' could not be found. Run echo $SCRATCH on a login node, fill it in, then remove this and launch again. (' + r + ')';
        return 'Stopped: ' + r;
      case 6:
        return 'Copying logs back';
      default:
        return 'Unknown';
    }
  }

  function cell(tr, label, text) {
    var td = document.createElement('td');
    td.setAttribute('data-label', label);
    td.textContent = text;
    tr.appendChild(td);
    return td;
  }

  // Why a glidein failed, from its stderr: its last ERROR line, or its
  // last line.
  function glideinError(stderr) {
    var lines = String(stderr || '')
      .split(/\r?\n/)
      .map(function (l) {
        return l.trim();
      })
      .filter(Boolean);
    var errs = lines.filter(function (l) {
      return / ERROR: /.test(l);
    });
    var line = errs.length ? errs[errs.length - 1].replace(/^.*? ERROR: /, '') : lines[lines.length - 1] || '';
    return line.length > 300 ? line.slice(0, 300) + '…' : line;
  }

  function loadGlideinError(id, cellNode, j) {
    if (id in state.glideinErrors) return;
    state.glideinErrors[id] = '';
    getText('/jobs/' + encodeURIComponent(id) + '/stderr')
      .then(function (text) {
        state.glideinErrors[id] = glideinError(text);
        cellNode.textContent = glideinStatus(j);
      })
      .catch(function () {
        /* no stderr to show: the status says it failed */
      });
  }

  function refreshGlideins() {
    var params = { constraint: MARKER + ' =?= true', projection: ATTRS.join(','), limit: '200' };
    return request('/jobs?' + query(params))
      .then(function (r) {
        var jobs = (r.jobs || []).slice().sort(function (a, b) {
          return (b.QDate || 0) - (a.QDate || 0) || b.ClusterId - a.ClusterId || a.ProcId - b.ProcId;
        });
        var body = $('glideins');
        body.textContent = '';
        $('no-glideins').hidden = jobs.length > 0;
        var names = {};
        jobs.forEach(function (j) {
          var id = j.ClusterId + '.' + j.ProcId;
          if (j.TapisAnnexName) names[j.TapisAnnexName] = true;
          var tr = document.createElement('tr');
          cell(tr, 'Job', id);
          cell(tr, 'Annex', j.TapisAnnexName || '');
          cell(tr, 'Cluster', clusterName(j.TapisAnnexCluster));
          cell(tr, 'Queue', j.BatchQueue || '');
          cell(tr, 'Submitted', j.QDate ? new Date(j.QDate * 1000).toLocaleString() : '');
          var statusCell = cell(tr, 'Status', glideinStatus(j));
          if (j.JobStatus === 4 && j.ExitCode !== 0) loadGlideinError(id, statusCell, j);
          var td = cell(tr, '', '');
          if (j.JobStatus !== 3) {
            var b = document.createElement('button');
            b.type = 'button';
            b.className = 'secondary';
            // A finished glidein stays listed until it is cleared.
            b.textContent = j.JobStatus === 4 ? 'Clear' : 'Remove';
            b.addEventListener('click', function () {
              b.disabled = true;
              request('/jobs/' + encodeURIComponent(id), { method: 'DELETE' })
                .then(refreshGlideins)
                .catch(function (err) {
                  b.disabled = false;
                  showBanner(explain(err, 'Could not remove ' + id), '', $('h-glideins'));
                });
            });
            td.appendChild(b);
          }
          body.appendChild(tr);
        });
        return refreshSlots(Object.keys(names));
      })
      .catch(function (err) {
        showBanner(explain(err, 'Could not list your glideins'), 'warn');
      });
  }

  // Whether the annexes' slots are in the collector this server
  // queries. Glideins that report to an annex collector are not; and
  // until the access point is known, neither is where they report.
  function slotsInPool() {
    var schedd = chosenSchedd();
    return Boolean(schedd) && !annexCollectorOf(schedd);
  }

  // How many slots the annexes (names, or the last ones listed) have in
  // the pool right now. Where they cannot be counted, it says nothing
  // rather than "no nodes".
  function refreshSlots(names) {
    if (names) state.annexNames = names;
    names = state.annexNames;
    var p = $('slots');
    if (!names.length || !slotsInPool()) {
      p.textContent = '';
      return Promise.resolve();
    }
    var constraint = names
      .filter(function (n) {
        return SHAPES.annex.test(n);
      })
      .map(function (n) {
        return 'AnnexName == ' + adString(n);
      })
      .join(' || ');
    if (!constraint) return Promise.resolve();
    var params = { constraint: constraint, projection: 'Name,State,Cpus,Memory,AnnexName,PartitionableSlot', limit: '1000' };
    return request('/collector/ads/startd?' + query(params))
      .then(function (r) {
        // The access point may have changed while this was asked.
        if (!slotsInPool()) {
          p.textContent = '';
          return;
        }
        var ads = r.ads || [];
        var cores = 0;
        var machines = {};
        ads.forEach(function (a) {
          machines[String(a.Name).split('@').pop()] = true;
          cores += Number(a.Cpus) || 0;
        });
        var n = Object.keys(machines).length;
        p.textContent = n
          ? n + ' node' + (n > 1 ? 's' : '') + ' in the pool now, ' + cores + ' cores free or busy with your jobs.'
          : 'No nodes in the pool yet.';
      })
      .catch(function () {
        p.textContent = '';
      });
  }

  // ---- test job ----

  // A one-core job only the user's annex, on the chosen cluster's
  // architecture, can run: it reports where it ran and the slot it had.
  var TEST_MARKER = 'TapisAnnexTest';
  var TEST_FILE = 'annex-test.out';
  var TEST_SCRIPT = [
    '#!/bin/sh',
    '# A test job from the TACC Annex site app.',
    'echo "Ran on $(hostname -f 2>/dev/null || hostname) ($(uname -m)) as $(id -un) at $(date -u +%Y-%m-%dT%H:%M:%SZ)."',
    'echo "The node has $(nproc 2>/dev/null || echo some) cores."',
    'if command -v nvidia-smi >/dev/null 2>&1; then',
    '    nvidia-smi -L 2>/dev/null',
    'fi',
    'if [ -r "${_CONDOR_MACHINE_AD:-}" ]; then',
    "    grep -i -E '^(AnnexName|Arch|Cpus|GPUs|Memory) ' \"$_CONDOR_MACHINE_AD\"",
    'fi',
    'exit 0',
    '',
  ].join('\n');

  // It asks for the cluster's Arch, which also stops submit from adding
  // the access point's own.
  function buildTestSubmit(annex, cluster) {
    var cl = clusterOf(cluster);
    return [
      '# A test job for your TACC annex, from the TACC Annex site app.',
      'universe = vanilla',
      'executable = annex-test.sh',
      'output = ' + TEST_FILE,
      'error = annex-test.err',
      'log = annex-test.log',
      'request_cpus = 1',
      'request_memory = 128MB',
      'request_disk = 64MB',
      '+' + TEST_MARKER + ' = true',
      '+TargetAnnexName = ' + adString(annex),
      // Also for an access point without HTCondor's annex job transform.
      'requirements = TARGET.AnnexName =?= ' + adString(annex) + ' && TARGET.Arch == ' + adString(cl.arch),
      '+TapisAnnexCluster = ' + adString(cl.id),
      'batch_name = annex-test',
      'queue',
      '',
    ].join('\n');
  }

  function testJobs() {
    var params = {
      constraint: TEST_MARKER + ' =?= true',
      projection: 'ClusterId,ProcId,JobStatus,HoldReason,HoldReasonCode,QDate,RemoteHost,TargetAnnexName,TapisAnnexCluster',
      limit: '20',
    };
    return request('/jobs?' + query(params)).then(function (r) {
      return (r.jobs || []).slice().sort(function (a, b) {
        return (b.QDate || 0) - (a.QDate || 0);
      });
    });
  }

  function setTest(text) {
    $('test-status').textContent = text;
  }

  function testAnnex() {
    var annex = $('annex').value.trim() || 'tacc-' + state.owner;
    if (!SHAPES.annex.test(annex)) throw new Error('The annex name "' + annex + '" is not valid.');
    return annex;
  }

  // Submits a test job, or follows one already in the queue (resume:
  // only follow), until it finishes, is held or is removed.
  function runTest(resume) {
    if (state.testID) {
      // A second click cancels.
      var id = state.testID;
      state.testID = null;
      setTest('Removing test job ' + id + '…');
      return removeJobs([id]).then(function () {
        setTest('Removed test job ' + id + '.');
        $('btn-test').textContent = 'Run a test job';
      });
    }
    var annex;
    return testJobs()
      .then(function (jobs) {
        var live = jobs.filter(function (j) {
          return j.JobStatus !== 3;
        })[0];
        if (live) return live.ClusterId + '.' + live.ProcId;
        if (resume) return null;
        annex = testAnnex();
        $('test-output').hidden = true;
        setTest('Submitting a test job…');
        return request('/jobs', { method: 'POST', body: JSON.stringify({ submit_file: buildTestSubmit(annex, state.cluster) }) }).then(function (r) {
          var jid = (r.job_ids || [])[0];
          if (!jid) throw new Error('the access point returned no job');
          var form = new FormData();
          form.append('executable', new Blob([TEST_SCRIPT], { type: 'text/x-shellscript' }), 'annex-test.sh');
          return request('/jobs/' + encodeURIComponent(jid) + '/input/multipart', { method: 'POST', body: form })
            .catch(function (err) {
              return removeJobs([jid]).then(function () {
                throw err;
              });
            })
            .then(function () {
              return jid;
            });
        });
      })
      .then(function (jid) {
        if (!jid) return;
        state.testID = jid;
        $('btn-test').textContent = 'Cancel test job';
        return followTest(jid);
      })
      .catch(function (err) {
        setTest(explain(err, 'Could not run a test job'));
      });
  }

  function followTest(id) {
    if (state.testID !== id) return Promise.resolve();
    return testJobs().then(function (jobs) {
      if (state.testID !== id) return;
      var j = jobs.filter(function (x) {
        return x.ClusterId + '.' + x.ProcId === id;
      })[0];
      var done = function (text) {
        state.testID = null;
        $('btn-test').textContent = 'Run a test job';
        setTest(text);
      };
      if (!j || j.JobStatus === 3) return done('Test job ' + id + ' was removed.');
      if (j.JobStatus === 4) {
        return getText('/jobs/' + encodeURIComponent(id) + '/stdout')
          .then(function (text) {
            $('test-output').textContent = text.trim() || '(no output)';
            $('test-output').hidden = false;
            done('Test job ' + id + ' ran on your annex:');
          })
          .catch(function (err) {
            done(explain(err, 'Test job ' + id + ' finished, but its output could not be read'));
          })
          .then(function () {
            return removeJobs([id]);
          });
      }
      if (j.JobStatus === 5 && j.HoldReasonCode !== 16) {
        return removeJobs([id]).then(function () {
          done('Test job ' + id + ' was held, and is removed: ' + (j.HoldReason || 'no reason given'));
        });
      }
      setTest(
        j.JobStatus === 2
          ? 'Test job ' + id + ' is running on ' + (j.RemoteHost || 'your annex') + '…'
          : j.JobStatus === 5
            ? 'Sending test job ' + id + '…'
            : 'Test job ' + id + ' is waiting for a glidein of annex ' + (j.TargetAnnexName || '') + ' on ' + clusterName(j.TapisAnnexCluster) + ' to take it…'
      );
      return new Promise(function (resolve) {
        window.setTimeout(resolve, 5000);
      }).then(function () {
        return followTest(id);
      });
    });
  }

  // ---- start ----

  function init() {
    var saved = loadForm();
    state.cluster = (clusterOf(saved.cluster) || clusterOf(FIRST_CLUSTER)).id;
    fillClusters();
    showCluster(clusterValues(saved, state.cluster));
    $('cluster').addEventListener('change', clusterChanged);
    $('queue').addEventListener('change', queueChanged);
    $('schedd').addEventListener('change', scheddChanged);
    $('form').addEventListener('submit', launch);
    // Remembered as it is typed, not only on a launch that got past every
    // check.
    $('project-choice').addEventListener('change', syncAllocation);
    $('form').addEventListener('input', saveForm);
    $('form').addEventListener('change', saveForm);
    $('btn-account').addEventListener('click', function () {
      probeAccount();
    });
    $('btn-connect').addEventListener('click', connect);
    $('btn-test').addEventListener('click', function () {
      runTest(false);
    });
    $('btn-store').addEventListener('click', function () {
      var near = $('connect-row');
      showBanner('', '', near);
      storeToken()
        .then(function () {
          showBanner('Your TACC token is stored for your glideins.', 'ok', near);
        })
        .catch(function (err) {
          showBanner(explain(err, 'Could not store your TACC token'), '', near);
        });
    });
    $('btn-refresh-connect').addEventListener('click', function () {
      loadConnectors();
    });
    $('connector').addEventListener('change', function () {
      loadConnectors($('connector').value);
    });
    // Back from TACC's page in the other window.
    window.addEventListener('focus', function () {
      loadConnectors();
    });

    request('/auth/me')
      .then(function (me) {
        if (!me.authenticated) {
          redirectToLogin();
          return;
        }
        state.me = me;
        // The job owner's name, as the schedd records it.
        state.owner = String(me.username || '').split('@')[0];
        $('who').textContent = 'Signed in as ' + me.username + '.';
        if (!$('annex').value) $('annex').placeholder = 'tacc-' + state.owner;
        if (!SHAPES.owner.test(state.owner)) {
          showBanner('Your user name "' + me.username + '" cannot be passed to the glidein.');
        }
        return Promise.all([
          loadConnectors(saved.connector),
          loadHome().then(function (home) {
            return loadSchedds(saved.schedd, home);
          }),
          refreshGlideins(),
          runTest(true),
        ]);
      })
      .catch(function (err) {
        showBanner(explain(err, 'Could not reach the access point'));
      });
    window.setInterval(function () {
      if (!document.hidden) refreshGlideins();
    }, 15000);
  }

  if (typeof module === 'object' && module.exports) {
    // Loaded by the bundle's tests under node, not by a browser.
    module.exports = {
      buildSubmit: buildSubmit,
      buildProbeSubmit: buildProbeSubmit,
      parseProbe: parseProbe,
      poolOf: poolOf,
      pickSchedds: pickSchedds,
      glideinError: glideinError,
      buildTestSubmit: buildTestSubmit,
      testScript: function () {
        return TEST_SCRIPT;
      },
      annexCollectorOf: annexCollectorOf,
      SHAPES: SHAPES,
      clusters: function () {
        return CLUSTERS;
      },
      clusterValues: clusterValues,
      TOKEN_SCOPES: TOKEN_SCOPES,
    };
  } else if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();

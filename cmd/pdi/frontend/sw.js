// sw.js — PDI service worker
//
// Network first: try the network, fall back to what was cached on an earlier
// visit. That gives previously visited pages and data an offline copy without
// ever showing stale content while the network is fine.
//
// ADR-012 I7: PWA offline support. Reworked 2026-11-30:
//   - Cache names are built from VERSION. Bump VERSION whenever the shared
//     files change (styles, scripts, the page chrome) so returning visitors get
//     the new chrome: activate deletes every cache that is not in the current
//     set, and the changed file makes the browser install this worker again.
//   - The precache adds files one at a time and tolerates a missing one.
//     cache.addAll() rejects the whole batch if one request fails, which used to
//     mean one stale path precached nothing at all.
//   - Only answers that are 200 OK are stored. The server now answers an unknown
//     address with its 404 page and status 404, and an error page must never be
//     the copy that comes back offline.
//   - Partial responses (status 206, Range requests) and video are never stored
//     or intercepted: a 206 cached as if it were the whole file breaks playback.
//   - API answers carry the time they were stored (sw-cached-date) and an answer
//     older than API_MAX_AGE is not served offline.
//   - A slow network falls back to the cache after NETWORK_TIMEOUT_MS when there
//     is a cached copy, instead of leaving the page waiting.
//
// Do NOT precache og-card.png or apple-touch-icon.png: other tracks add them,
// and nothing here needs them offline. Precache only files that exist.

const VERSION = 3;
const STATIC_CACHE = 'pdi-static-v' + VERSION;
const PAGES_CACHE = 'pdi-pages-v' + VERSION;
const API_CACHE = 'pdi-api-v' + VERSION;
const CURRENT_CACHES = [STATIC_CACHE, PAGES_CACHE, API_CACHE];

const API_MAX_AGE = 24 * 60 * 60 * 1000;   // 24 hours
const NETWORK_TIMEOUT_MS = 6000;           // pages, scripts and API alike

// First-load files that exist today. The home page needs lib/acs.js for its
// county spread cards, so it is here with the rest of lib/.
const PRECACHE_URLS = [
  '/static/tokens.css',
  '/static/motion.css',
  '/static/styles.css',
  '/static/alpine.min.js',
  '/static/motion.js',
  '/static/charts.js',
  '/static/lang-toggle.js',
  '/static/theme-toggle.js',
  '/static/nav.js',
  '/static/lib/acs.js',
  '/static/lib/api.js',
  '/static/lib/domain.js',
  '/static/lib/chat.js',
  '/static/lib/deeplink.js',
  '/static/lib/var-labels.js',
  '/static/pdi-icon.svg',
];

// ── Install: pre-cache what exists ────────────────────────────
self.addEventListener('install', (event) => {
  event.waitUntil(
    // The home page is a navigation, so it goes in the pages cache, the one a
    // later visit refreshes. In the static cache the install-time copy would
    // win every offline lookup and stay frozen until VERSION changes.
    caches.open(PAGES_CACHE).then((cache) =>
      cache.add(new Request('/', { cache: 'reload' })).catch(() => {})
    ).then(() => caches.open(STATIC_CACHE)).then((cache) =>
      Promise.allSettled(
        PRECACHE_URLS.map((url) =>
          // 'reload' skips the HTTP cache, so the copy stored is the server's.
          cache.add(new Request(url, { cache: 'reload' }))
        )
      ).then((results) => {
        const failed = results.filter((r) => r.status === 'rejected').length;
        if (failed) console.warn('[PDI SW] Pre-cache: ' + failed + ' file(s) skipped');
      })
    ).then(() => self.skipWaiting())
  );
});

// ── Activate: drop every cache that is not in the current set ─
self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(keys.filter((k) => !CURRENT_CACHES.includes(k)).map((k) => caches.delete(k)))
    ).then(() => self.clients.claim())
  );
});

// ── Helpers ───────────────────────────────────────────────────

function isAPIRequest(url) {
  return new URL(url).pathname.startsWith('/v1/');
}

function isMedia(request) {
  const path = new URL(request.url).pathname;
  return (
    request.destination === 'video' ||
    request.destination === 'audio' ||
    path.startsWith('/static/videos/') ||
    /\.(mp4|webm|mov|m4v|mp3|ogg)$/i.test(path)
  );
}

function isNavigation(request) {
  if (request.mode === 'navigate') return true;
  const accept = request.headers.get('Accept') || '';
  return accept.includes('text/html');
}

function cacheFor(request) {
  if (isAPIRequest(request.url)) return API_CACHE;
  return isNavigation(request) ? PAGES_CACHE : STATIC_CACHE;
}

// Only a complete, successful, same-origin answer is worth keeping.
function isStorable(request, response) {
  if (request.method !== 'GET') return false;
  if (request.headers.has('range')) return false;
  if (!response || response.type === 'opaque') return false;
  if (response.status !== 200 || !response.ok) return false;   // not 206, not 404
  const ct = response.headers.get('Content-Type') || '';
  if (/^(video|audio)\//i.test(ct)) return false;
  return true;
}

// Store a copy. API answers are rebuilt with the time they were stored, so
// their age can be checked later.
async function store(request, response) {
  const cache = await caches.open(cacheFor(request));
  if (!isAPIRequest(request.url)) {
    await cache.put(request, response);
    return;
  }
  const body = await response.blob();
  const headers = new Headers(response.headers);
  headers.set('sw-cached-date', String(Date.now()));
  await cache.put(request, new Response(body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  }));
}

// A cached API answer older than API_MAX_AGE is refused.
function tooOld(request, cached) {
  if (!isAPIRequest(request.url)) return false;
  const stamp = parseInt(cached.headers.get('sw-cached-date') || '', 10);
  if (!stamp) return true;   // stored without a date: do not trust it
  return Date.now() - stamp > API_MAX_AGE;
}

async function fromCache(request) {
  const cached = await caches.match(request, { ignoreVary: false });
  if (!cached) return null;
  if (tooOld(request, cached)) return null;
  return cached;
}

function offlinePage(request) {
  const path = new URL(request.url).pathname;
  const es = path === '/es' || path.indexOf('/es/') === 0;
  const t = es
    ? { lang: 'es', title: 'Sin conexión', h: 'No tienes conexión',
        p1: 'No pudimos cargar esta página y todavía no tenemos una copia guardada.',
        p2: 'Vuelve a conectarte y recarga la página.' }
    : { lang: 'en', title: 'Offline', h: 'You are offline',
        p1: 'We could not load this page and there is no saved copy of it yet.',
        p2: 'Reconnect to the internet and reload the page.' };
  return new Response(
    '<!DOCTYPE html><html lang="' + t.lang + '"><head><meta charset="UTF-8">' +
    '<meta name="viewport" content="width=device-width, initial-scale=1.0">' +
    '<title>PDI — ' + t.title + '</title>' +
    '<style>body{display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;' +
    'text-align:center;font-family:system-ui,sans-serif;background:#0a0a0f;color:#f0f0f5}' +
    '.c{max-width:420px;padding:32px}h1{font-size:1.5rem;margin:0 0 8px}' +
    'p{color:#c4c4d0;font-size:.95rem;line-height:1.5}</style></head><body><main class="c">' +
    '<h1>' + t.h + '</h1><p>' + t.p1 + '</p><p>' + t.p2 + '</p></main></body></html>',
    { status: 503, statusText: 'Offline', headers: { 'Content-Type': 'text/html; charset=utf-8' } }
  );
}

// ── Network first, with a timeout ─────────────────────────────
// Start the request. If it has not answered after NETWORK_TIMEOUT_MS and a
// cached copy exists, answer with the copy; the request keeps going and refreshes
// the cache when it lands. With no copy, wait for the network.
async function networkFirst(event) {
  const request = event.request;

  const network = fetch(request).then((response) => {
    if (isStorable(request, response)) {
      const copy = response.clone();
      event.waitUntil(store(request, copy).catch(() => {}));
    }
    return response;
  });
  // A rejected promise nobody awaits would log an unhandled rejection.
  network.catch(() => {});

  let timer;
  const timeout = new Promise((resolve) => {
    timer = setTimeout(() => resolve(null), NETWORK_TIMEOUT_MS);
  });

  try {
    const first = await Promise.race([network, timeout]);
    if (first) return first;                     // the network answered in time
    const cached = await fromCache(request);
    if (cached) return cached;                   // slow network: use the saved copy
    return await network;                        // nothing saved: keep waiting
  } catch (err) {
    const cached = await fromCache(request);     // offline or refused
    if (cached) return cached;
    if (isNavigation(request)) return offlinePage(request);
    if (isAPIRequest(request.url)) {
      return new Response(
        JSON.stringify({ error: 'You are offline and there is no saved copy of this.', code: 'offline' }),
        { status: 503, headers: { 'Content-Type': 'application/json' } }
      );
    }
    throw err;
  } finally {
    clearTimeout(timer);
  }
}

// ── Fetch handler ─────────────────────────────────────────────
self.addEventListener('fetch', (event) => {
  const { request } = event;
  const url = new URL(request.url);

  if (request.method !== 'GET') return;                  // never touch POST (chat, queries)
  if (url.origin !== self.location.origin) return;
  if (url.pathname === '/sw.js') return;                 // the worker updates itself
  if (request.headers.has('range')) return;              // partial content: the browser handles it
  if (isMedia(request)) return;                          // video is never cached

  event.respondWith(networkFirst(event));
});

// ── Message channel for client ↔ SW communication ────────────
self.addEventListener('message', (event) => {
  if (event.data === 'SKIP_WAITING') {
    self.skipWaiting();
  }
  if (event.data === 'CHECK_ONLINE') {
    event.ports[0]?.postMessage({ online: self.navigator?.onLine ?? true });
  }
});

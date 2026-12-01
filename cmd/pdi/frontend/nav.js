/* nav.js — the phone menu and the Spanish-aware links (contract sections 8 and 9d).

   Loaded with <script defer src="/static/nav.js"></script> on every page. It has
   no exports: no page calls into it.

   1. SPANISH LINKS. On a Spanish URL (location.pathname is "/es" or starts with
      "/es/") it makes every same-origin link to a page route start with /es.
      This is the only place that adds /es to a link; pages write English-form
      hrefs ("/county?geoid=55025", also in Alpine :href bindings).
        - Idempotent: a path that is already /es or /es/... is left alone, so
          /es/es/... cannot appear.
        - Runs at load, again whenever the document changes (MutationObserver on
          added nodes and on href attribute changes, so links Alpine or the chat
          render later are covered), and at click time through a capture-phase
          handler on document, as the last line of defence.
        - Never touches /static/, /v1/, /health, /readyz, the root files
          (/llms.txt, /robots.txt, /sitemap.xml, /favicon.ico, /sw.js,
          /manifest.json), links to other origins, mailto: and tel: links,
          hash-only links, or an anchor marked data-lang-link (the language
          switch itself).
        - On an English URL it changes no link.

   2. THE MENU. Below 820 px the nine destinations sit behind a Menu button
      (.nav-toggle). With script off, or on a page without the button, the nav
      stays visible. The button toggles aria-expanded, Escape closes the menu and
      returns focus to the button, choosing a link or widening the window past
      820 px closes it, and a tap outside it closes it.

   3. aria-current. A nav link whose page is the current page gets
      aria-current="page" (pages set it themselves; this only fills a gap and
      never removes one).
*/
(function (w, d) {
  'use strict';

  var BREAKPOINT = 820;

  var ROOT_FILES = {
    '/llms.txt': 1, '/robots.txt': 1, '/sitemap.xml': 1, '/favicon.ico': 1,
    '/sw.js': 1, '/manifest.json': 1, '/site-manifest.json': 1
  };
  var SKIP_PREFIXES = ['/static/', '/v1/'];
  var SKIP_EXACT = { '/static': 1, '/v1': 1, '/health': 1, '/readyz': 1 };

  function isEsPath(p) { return p === '/es' || p.indexOf('/es/') === 0; }
  function onSpanishUrl() { return isEsPath(w.location.pathname); }

  /* Should this anchor get the /es prefix? Returns the new href or null. */
  function rewrite(a) {
    if (!onSpanishUrl()) { return null; }   /* English URLs: no link changes */
    if (!a || a.nodeType !== 1 || a.tagName !== 'A') { return null; }
    if (a.hasAttribute('data-lang-link')) { return null; }
    var raw = a.getAttribute('href');
    if (raw === null) { return null; }
    raw = raw.trim();
    if (raw === '' || raw.charAt(0) === '#') { return null; }
    if (/^(mailto|tel|sms|javascript|data|blob):/i.test(raw)) { return null; }
    var u;
    try { u = new URL(raw, w.location.href); } catch (e) { return null; }
    if (u.origin !== w.location.origin) { return null; }
    var path = u.pathname;
    if (isEsPath(path)) { return null; }
    if (ROOT_FILES[path] || SKIP_EXACT[path]) { return null; }
    for (var i = 0; i < SKIP_PREFIXES.length; i++) {
      if (path.indexOf(SKIP_PREFIXES[i]) === 0) { return null; }
    }
    var next = (path === '/' ? '/es/' : '/es' + path) + u.search + u.hash;
    return next;
  }

  function fix(a) {
    var next = rewrite(a);
    if (next !== null && a.getAttribute('href') !== next) { a.setAttribute('href', next); }
  }

  function fixTree(root) {
    if (!onSpanishUrl() || !root) { return; }
    if (root.nodeType === 1) {
      if (root.tagName === 'A') { fix(root); }
      var list = root.querySelectorAll ? root.querySelectorAll('a[href]') : [];
      for (var i = 0; i < list.length; i++) { fix(list[i]); }
    }
  }

  /* ── Spanish links ─────────────────────────────────────────── */
  var observer = null;
  function startObserver() {
    if (observer || typeof w.MutationObserver !== 'function' || !d.body) { return; }
    observer = new w.MutationObserver(function (muts) {
      /* Our own setAttribute('href') triggers a href mutation; the second
         pass finds the link already prefixed and changes nothing, so this
         cannot loop. */
      for (var i = 0; i < muts.length; i++) {
        var m = muts[i];
        if (m.type === 'attributes') {
          if (m.target.tagName === 'A') { fix(m.target); }
        } else {
          for (var j = 0; j < m.addedNodes.length; j++) { fixTree(m.addedNodes[j]); }
        }
      }
    });
    observer.observe(d.body, {
      childList: true, subtree: true, attributes: true, attributeFilter: ['href']
    });
  }

  /* Last line of defence: fix the anchor just before the browser follows it. */
  function onClickCapture(e) {
    if (!onSpanishUrl()) { return; }
    var t = e.target;
    var a = t && t.closest ? t.closest('a[href]') : null;
    if (a) { fix(a); }
  }

  /* ── The menu ──────────────────────────────────────────────── */
  var header, toggle, nav, mq;

  function isOpen() { return !!(nav && nav.hasAttribute('data-open')); }

  function setOpen(open) {
    if (!toggle || !nav) { return; }
    if (open) { nav.setAttribute('data-open', ''); } else { nav.removeAttribute('data-open'); }
    toggle.setAttribute('aria-expanded', open ? 'true' : 'false');
  }

  function wideNow() {
    return mq ? mq.matches : w.innerWidth >= BREAKPOINT;
  }

  function initMenu() {
    w.__tpNavInit = true; d.documentElement.classList.remove('nav-failed');
    toggle = d.querySelector('.site-header .nav-toggle');
    nav = d.querySelector('.site-header .site-nav');
    header = d.querySelector('.site-header');
    if (!toggle || !nav || !header) { return; }

    /* Script is running, so the nav may collapse: CSS only hides it when this
       class is present, which keeps a no-script visitor's menu open. */
    header.classList.add('nav-collapsible');
    if (!nav.id) { nav.id = 'site-nav'; }
    if (!toggle.getAttribute('aria-controls')) { toggle.setAttribute('aria-controls', nav.id); }
    toggle.setAttribute('aria-expanded', 'false');

    try { mq = w.matchMedia('(min-width: ' + BREAKPOINT + 'px)'); } catch (e) { mq = null; }

    toggle.addEventListener('click', function () { setOpen(!isOpen()); });

    d.addEventListener('keydown', function (e) {
      if ((e.key === 'Escape' || e.key === 'Esc') && isOpen() && !wideNow()) {
        setOpen(false);
        toggle.focus();
      }
    });

    nav.addEventListener('click', function (e) {
      var a = e.target && e.target.closest ? e.target.closest('a') : null;
      if (a) { setOpen(false); }
    });

    d.addEventListener('click', function (e) {
      if (!isOpen()) { return; }
      if (header.contains(e.target)) { return; }
      setOpen(false);
    });

    function onWide() { if (wideNow()) { setOpen(false); } }
    if (mq && mq.addEventListener) { mq.addEventListener('change', onWide); }
    else if (mq && mq.addListener) { mq.addListener(onWide); }
    else { w.addEventListener('resize', onWide); }

    /* Closing the menu when focus leaves it by keyboard keeps a tab sequence
       from walking through hidden links on a phone. */
    header.addEventListener('focusout', function (e) {
      if (!isOpen() || wideNow()) { return; }
      var next = e.relatedTarget;
      if (next && !header.contains(next)) { setOpen(false); }
    });
  }

  /* ── aria-current ──────────────────────────────────────────── */
  function stripEs(p) {
    if (p === '/es' || p === '/es/') { return '/'; }
    return p.indexOf('/es/') === 0 ? p.slice(3) : p;
  }
  function markCurrent() {
    var links = d.querySelectorAll('.site-nav a[href]');
    if (!links.length) { return; }
    for (var i = 0; i < links.length; i++) {
      if (links[i].getAttribute('aria-current')) { return; } /* the page already set one */
    }
    var here = stripEs(w.location.pathname).replace(/\/+$/, '') || '/';
    for (var j = 0; j < links.length; j++) {
      var u;
      try { u = new URL(links[j].getAttribute('href'), w.location.href); } catch (e) { continue; }
      if (u.origin !== w.location.origin) { continue; }
      var there = stripEs(u.pathname).replace(/\/+$/, '') || '/';
      if (there === here) { links[j].setAttribute('aria-current', 'page'); break; }
    }
  }

  function init() {
    fixTree(d.body);
    startObserver();
    initMenu();
    markCurrent();
  }

  /* Links already in the document are fixed as soon as the body exists, and
     again at DOMContentLoaded for anything the parser had not reached. */
  d.addEventListener('click', onClickCapture, true);
  d.addEventListener('auxclick', onClickCapture, true);
  if (d.readyState === 'loading') { d.addEventListener('DOMContentLoaded', init); }
  else { init(); }
})(window, document);

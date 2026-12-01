// ═══════════════════════════════════════════════════════════════════
// PDI Deep-Link Utility — ADR-012 I4
// ──────────────────────────────────────────────────────────────────
// Shared helpers for URL state management and Copy Link buttons.
// Every page that uses this gets:
//   1. PDIDeepLink.syncURL(params)         — history.replaceState with given params
//   2. PDIDeepLink.readParams()            — returns current URLSearchParams
//   3. PDIDeepLink.copyLink(buttonEl)      — copies current URL to clipboard
//   4. PDIDeepLink.renderCopyButton(el)    — renders a "Copy Link" button into el
//
// Usage:
//   Load <script src="/static/lib/deeplink.js"></script> before your page script.
//   Call PDIDeepLink.renderCopyButton(containerEl) to insert the button.
//   In Alpine watchers, call PDIDeepLink.syncURL({key: val, ...}) to update the URL.
// ═══════════════════════════════════════════════════════════════════

(function () {
  'use strict';

  var PDIDeepLink = window.PDIDeepLink || {};

  // ── Copy Link SVG icon (inline, no external deps) ──────────────
  var LINK_ICON = '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" style="flex-shrink:0;">' +
    '<path d="M10 13a5 5 0 0 0 7.54.54l3-3a5 5 0 0 0-7.07-7.07l-1.72 1.71"/>' +
    '<path d="M14 11a5 5 0 0 0-7.54-.54l-3 3a5 5 0 0 0 7.07 7.07l1.71-1.71"/>' +
    '</svg>';

  var CHECK_ICON = '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" style="flex-shrink:0;">' +
    '<polyline points="20 6 9 17 4 12"/>' +
    '</svg>';

  // ── Read current URL params ────────────────────────────────────
  PDIDeepLink.readParams = function () {
    return new URLSearchParams(window.location.search);
  };

  // ── Sync URL with given params map (replaceState, no reload) ───
  // Pass an object of {key: value} pairs. Null/undefined/empty-string
  // values are omitted. Pass {} to clear all params.
  PDIDeepLink.syncURL = function (params) {
    var sp = new URLSearchParams();
    if (params) {
      Object.keys(params).forEach(function (k) {
        var v = params[k];
        if (v != null && v !== '') {
          sp.set(k, String(v));
        }
      });
    }
    var qs = sp.toString();
    var newUrl = window.location.pathname + (qs ? '?' + qs : '');
    if (window.location.search !== (qs ? '?' + qs : '')) {
      window.history.replaceState(null, '', newUrl);
    }
  };

  // ── Get a single param value, with default ─────────────────────
  PDIDeepLink.getParam = function (name, defaultVal) {
    var params = new URLSearchParams(window.location.search);
    var val = params.get(name);
    return val != null ? val : (defaultVal !== undefined ? defaultVal : null);
  };

  // ── Copy current page URL to clipboard ─────────────────────────
  PDIDeepLink.copyLink = function (buttonEl) {
    var url = window.location.href;
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(url).then(function () {
        PDIDeepLink._flashCopied(buttonEl);
      }).catch(function () {
        PDIDeepLink._fallbackCopy(url, buttonEl);
      });
    } else {
      PDIDeepLink._fallbackCopy(url, buttonEl);
    }
  };

  /* ── i18n ────────────────────────────────────────────────────────
     This file injects a button into every page, and its five strings
     were hardcoded English — so "Copy Link" stayed English in Spanish
     mode on every page that renders it. The MutationObserver in
     lang-toggle.js cannot rescue this on its own: it applies
     data-en/data-es pairs to added nodes, and it can only translate an
     attribute that exists. It cannot invent one. So the pairs have to
     be authored here, at the point of injection.

     Both halves matter. t() gives the correct string at inject time;
     the data-* pairs let a LATER language toggle re-swap a button that
     is already in the DOM. Doing only the first leaves the button
     frozen in whatever language it was injected with. */
  /* The button's own strings live here too, as a complete pair per key, so the
     button reads right even when lang-toggle.js has not registered them (a page
     that loads this file first) or has not loaded at all. The same five keys
     are in the shared dictionary in lang-toggle.js; both say the same thing. */
  var STR = {
    'deeplink.copy':       { en: 'Copy link',   es: 'Copiar enlace' },
    'deeplink.copied':     { en: 'Copied!',     es: '¡Copiado!' },
    'deeplink.failed':     { en: 'Copy failed', es: 'No se pudo copiar' },
    'deeplink.title':      { en: 'Copy shareable link to clipboard',
                             es: 'Copiar enlace para compartir al portapapeles' },
    'deeplink.title_done': { en: 'Link copied to clipboard',
                             es: 'Enlace copiado al portapapeles' },
    /* The spoken name starts with the visible text (WCAG 2.5.3). */
    'deeplink.aria':       { en: 'Copy link to clipboard',
                             es: 'Copiar enlace al portapapeles' }
  };

  // The URL is the truth for language (contract section 5): /es or /es/... is
  // Spanish. LangToggle.getLang() says the same thing once it has loaded.
  function lang() {
    if (window.LangToggle && typeof window.LangToggle.getLang === 'function') {
      return window.LangToggle.getLang();
    }
    var p = window.location.pathname;
    return (p === '/es' || p.indexOf('/es/') === 0) ? 'es' : 'en';
  }

  function t(key) {
    var e = STR[key];
    return e ? (e[lang()] || e.en) : key;
  }

  // Attribute pairs for a node, so a later swap by lang-toggle.js re-translates
  // a button that is already in the DOM.
  function pair(key) {
    return 'data-en="' + STR[key].en + '" data-es="' + STR[key].es + '"';
  }

  function buttonHTML() {
    return LINK_ICON + ' <span ' + pair('deeplink.copy') + '>' + t('deeplink.copy') + '</span>';
  }

  // ── Flash "Copied!" on the button ──────────────────────────────
  PDIDeepLink._flashCopied = function (el) {
    if (!el) return;
    var origHTML = el.innerHTML;
    var origTitle = el.getAttribute('title') || '';
    el.innerHTML = CHECK_ICON + ' <span ' + pair('deeplink.copied') + '>' +
                   t('deeplink.copied') + '</span>';
    el.setAttribute('title', t('deeplink.title_done'));
    el.classList.add('copy-link--copied');
    el.style.pointerEvents = 'none';
    setTimeout(function () {
      el.innerHTML = origHTML;
      el.setAttribute('title', origTitle);
      el.classList.remove('copy-link--copied');
      el.style.pointerEvents = '';
    }, 1800);
  };

  // ── Fallback copy using textarea (older browsers) ──────────────
  PDIDeepLink._fallbackCopy = function (text, buttonEl) {
    var ta = document.createElement('textarea');
    ta.value = text;
    ta.style.position = 'fixed';
    ta.style.left = '-9999px';
    ta.style.top = '-9999px';
    document.body.appendChild(ta);
    ta.focus();
    ta.select();
    try {
      document.execCommand('copy');
      PDIDeepLink._flashCopied(buttonEl);
    } catch (e) {
      if (buttonEl) {
        buttonEl.innerHTML = '<span ' + pair('deeplink.failed') + '>' + t('deeplink.failed') + '</span>';
        setTimeout(function () {
          buttonEl.innerHTML = buttonHTML();
        }, 2000);
      }
    }
    document.body.removeChild(ta);
  };

  // ── Render a "Copy Link" button into a container element ───────
  // Call once per page, e.g. PDIDeepLink.renderCopyButton(document.getElementById('copy-link-container'))
  PDIDeepLink.renderCopyButton = function (containerEl) {
    if (!containerEl) return;
    var btn = document.createElement('button');
    btn.className = 'copy-link-btn';
    btn.setAttribute('type', 'button');
    btn.setAttribute('title', t('deeplink.title'));
    btn.setAttribute('data-en-title', STR['deeplink.title'].en);
    btn.setAttribute('data-es-title', STR['deeplink.title'].es);
    btn.setAttribute('aria-label', t('deeplink.aria'));
    btn.setAttribute('data-en-aria-label', STR['deeplink.aria'].en);
    btn.setAttribute('data-es-aria-label', STR['deeplink.aria'].es);
    btn.innerHTML = buttonHTML();
    btn.addEventListener('click', function () {
      PDIDeepLink.copyLink(btn);
    });
    containerEl.appendChild(btn);
  };

  // ── Auto-inject a copy-link button into the first .page-actions
  //    or .portrait-actions container found on the page ──────────
  PDIDeepLink.autoInjectCopyButton = function () {
    var container = document.querySelector('.page-actions') ||
                    document.querySelector('.portrait-actions') ||
                    document.querySelector('.map-controls') ||
                    document.querySelector('.compare-toolbar') ||
                    document.querySelector('.filter-bar');
    if (container) {
      PDIDeepLink.renderCopyButton(container);
    }
  };

  // If a page switches language in place (LangToggle.setLang), buttons already in
  // the DOM carry data-en/data-es pairs and are re-swapped by lang-toggle.js.
  // This re-renders the text of a button that is not mid-flash.
  document.addEventListener('tp:langchange', function () {
    var btns = document.querySelectorAll('.copy-link-btn:not(.copy-link--copied)');
    for (var i = 0; i < btns.length; i++) {
      btns[i].innerHTML = buttonHTML();
      btns[i].setAttribute('title', t('deeplink.title'));
      btns[i].setAttribute('aria-label', t('deeplink.aria'));
    }
  });

  window.PDIDeepLink = PDIDeepLink;
})();

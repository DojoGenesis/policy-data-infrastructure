#!/usr/bin/env node
/*
 * pdi-smoke.js: load every PDI page in headless Chrome, in English and Spanish, and report what a
 * visitor would hit. GET only: safe to point at production with --base https://policydatainfrastructure.com
 * (it then waits one second between pages).
 *
 * usage (Playwright must be resolvable from NODE_PATH, with a Chrome it can launch):
 *   node scripts/pdi-smoke.js --base http://127.0.0.1:8340 [--width 375] [--only /county] [--shots DIR]
 */
'use strict';
const path = require('path');
const fs = require('fs');
const { chromium } = require('playwright');

const args = process.argv.slice(2);
const opt = (name, dflt) => { const i = args.indexOf('--' + name); return i >= 0 ? args[i + 1] : dflt; };
const BASE = opt('base', 'http://127.0.0.1:8340').replace(/\/$/, '');
const WIDTH = parseInt(opt('width', '375'), 10);
const ONLY = opt('only', '');
const SHOTS = opt('shots', '');
const LIVE = /policydatainfrastructure\.com/.test(BASE);
const CANON = 'https://policydatainfrastructure.com';

const ROUTES = [
  '/', '/county?geoid=55025', '/county?geoid=55079', '/compare?geoid1=55025&geoid2=55079', '/evidence', '/candidates',
  '/map', '/narrative', '/narrative?geoid=55025', '/about', '/composite', '/chat', '/privacy', '/accessibility', '/data',
];
const PAGE_ROUTES = new Set(['', 'county', 'compare', 'evidence', 'candidates', 'map', 'narrative', 'about', 'composite', 'chat', 'privacy', 'accessibility', 'data']);
const BAD_WORDS = /most privileged|most deprived|\bprivileged\b|\bdeprived\b|better off|worse off|privilegiad[oa]s?|desfavorecid[oa]s?|\b738 (census )?tracts|738 secciones/i;

(async () => {
  const browser = await chromium.launch({ channel: 'chrome', headless: true });
  if (SHOTS) fs.mkdirSync(SHOTS, { recursive: true });
  let bad = 0;
  let beaconBlocked = 0;
  const rows = [];
  const titles = {};
  const list = [];
  for (const r of ROUTES) { list.push([r, 'en']); list.push(['/es' + (r === '/' ? '/' : r), 'es']); }
  list.push(['/no-such-page', 'en']); list.push(['/es/no-such-page', 'es']);
  for (const [p, lang] of list) {
    if (ONLY && !p.includes(ONLY)) continue;
    const ctx = await browser.newContext({ viewport: { width: WIDTH, height: WIDTH < 600 ? 800 : 900 } });
    const page = await ctx.newPage();
    await page.addInitScript(() => {
      window.__csp = [];
      document.addEventListener('securitypolicyviolation', e => window.__csp.push((e.violatedDirective || '') + ' ' + (e.blockedURI || '')));
    });
    const errs = [], failed = [];
    page.on('pageerror', e => errs.push('pageerror: ' + String(e.message).slice(0, 150)));
    page.on('console', m => { if (m.type() === 'error' && !(p.includes('no-such-page') && /status of 404/.test(m.text())) && !/ERR_NAME_NOT_RESOLVED/.test(m.text())) errs.push('console: ' + m.text().slice(0, 150)); });
    page.on('requestfailed', r => {
      const why = (r.failure() || {}).errorText || '';
      // this machine's DNS filter does not resolve Cloudflare's analytics host: an environment fact, reported once at the end
      if (/cloudflareinsights\.com/.test(r.url()) && /ERR_NAME_NOT_RESOLVED/.test(why)) { beaconBlocked++; return; }
      // a video still buffering when the page closes is aborted by the browser, not broken
      if (r.resourceType() === 'media' && /ERR_ABORTED/.test(why)) return;
      failed.push('FAILED ' + r.url().replace(BASE, '').slice(0, 100) + ' ' + why);
    });
    page.on('response', r => {
      const u = r.url();
      if (r.status() >= 400 && u !== BASE + p && u.startsWith(BASE)) failed.push(r.status() + ' ' + u.replace(BASE, '').slice(0, 100));
    });
    const is404 = p.includes('no-such-page');
    let status = 0, info = {};
    try {
      const resp = await page.goto(BASE + p, { waitUntil: 'load', timeout: 60000 });
      status = resp ? resp.status() : 0;
      await page.waitForTimeout(2500);
      info = await page.evaluate(([routes]) => {
        const pageRoutes = new Set(routes);
        const es = location.pathname === '/es' || location.pathname.indexOf('/es/') === 0;
        const unprefixed = [];
        for (const a of document.querySelectorAll('a[href]')) {
          const raw = a.getAttribute('href');
          if (!raw || raw[0] === '#' || /^(mailto:|tel:)/.test(raw)) continue;
          let u; try { u = new URL(raw, location.href); } catch (e) { continue; }
          if (u.origin !== location.origin) continue;
          if (/lang/i.test(a.className + ' ' + a.id) || a.closest('[class*="lang-"]') || a.hasAttribute('hreflang') || a.hasAttribute('data-lang-toggle')) continue;
          const seg = u.pathname.replace(/^\/+|\/+$/g, '').split('/');
          const first = seg[0] === 'es' ? (seg[1] || '') : seg[0];
          if (!pageRoutes.has(first)) continue;
          if (es && seg[0] !== 'es') unprefixed.push(raw);
          if (!es && seg[0] === 'es') unprefixed.push('EN page links to ' + raw);
          if (u.pathname.indexOf('/es/es') === 0) unprefixed.push('double prefix ' + raw);
        }
        // The corrections log on /data quotes the retired wording on purpose, so it is left out of
        // the banned-wording check. Everything else on the page is still read.
        let text = '';
        if (document.body) {
          const clone = document.body.cloneNode(true);
          clone.querySelectorAll('ul.corrections').forEach(n => n.remove());
          const holder = document.createElement('div');
          holder.style.cssText = 'position:absolute;left:-99999px;top:0;width:1000px';
          holder.appendChild(clone);
          document.documentElement.appendChild(holder);
          text = clone.innerText || '';
          holder.remove();
        }
        return {
          lang: document.documentElement.getAttribute('lang'),
          h1: Array.from(document.querySelectorAll('h1')).filter(h => h.getClientRects().length > 0).length,
          overflow: document.documentElement.scrollWidth - window.innerWidth,
          title: document.title,
          canonical: (document.querySelector('link[rel=canonical]') || {}).href || null,
          desc: (document.querySelector('meta[name=description]') || {}).content || '',
          unprefixed: unprefixed.slice(0, 4), unprefixedCount: unprefixed.length,
          csp: (window.__csp || []).slice(0, 4),
          text: text.slice(0, 200000),
          navToggle: !!document.querySelector('.nav-toggle'),
          skip: !!document.querySelector('a.skip-link'),
          footerLinks: Array.from(document.querySelectorAll('footer a[href]')).map(a => a.getAttribute('href')).join(' '),
        };
      }, [Array.from(PAGE_ROUTES)]);
      if (SHOTS) await page.screenshot({ path: path.join(SHOTS, (lang + p).replace(/[^a-z0-9]+/gi, '_') + '_' + WIDTH + '.png'), fullPage: false });
    } catch (e) { errs.push('load: ' + String(e.message).slice(0, 140)); }
    await ctx.close();
    const problems = [];
    if (is404) {
      if (status !== 404) problems.push('status ' + status + ' (want 404)');
    } else if (status !== 200) problems.push('status ' + status);
    if (status === 200 || is404) {
      if (info.lang !== lang && !is404) problems.push('html lang=' + info.lang + ' want ' + lang);
      if (info.overflow > 1) problems.push('sideways scroll ' + info.overflow + 'px at ' + WIDTH);
      if (info.h1 !== 1) problems.push('h1 count ' + info.h1);
      if (!info.title) problems.push('empty title');
      if (!is404) {
        // Three routes name their county or counties in the canonical when the address carries known
        // five-digit geoids; every other route keeps the bare path (the query string is dropped).
        //   /county?geoid=G                 -> ?geoid=G
        //   /narrative?geoid=G              -> ?geoid=G when G has a county brief, else the bare path
        //                                      (this test cannot know which counties have one: both pass)
        //   /compare?geoid1=A&geoid2=B      -> ?geoid1=<smaller>&geoid2=<larger> for two different counties
        const query = p.split('?')[1] || '';
        const five = (k) => ((query.match(new RegExp('(?:^|&)' + k + '=(\\d{5})(?:&|$)')) || [])[1]) || null;
        const bare = CANON + p.replace(/\?.*$/, '').replace(/\/$/, p === '/' || p === '/es/' ? '/' : '');
        let wants = [bare];
        if (/^\/(es\/)?county\?/.test(p) && five('geoid')) wants = [bare + '?geoid=' + five('geoid')];
        else if (/^\/(es\/)?narrative\?/.test(p) && five('geoid')) wants = [bare, bare + '?geoid=' + five('geoid')];
        else if (/^\/(es\/)?compare\?/.test(p) && five('geoid1') && five('geoid2') && five('geoid1') !== five('geoid2')) {
          const pair = [five('geoid1'), five('geoid2')].sort();
          wants = [bare + '?geoid1=' + pair[0] + '&geoid2=' + pair[1]];
        }
        const got = (info.canonical || '').replace(/\/$/, '');
        if (!wants.some((w) => got === w.replace(/\/$/, ''))) problems.push('canonical ' + info.canonical + ' want ' + wants.join(' or '));
        if (lang === 'en') titles[p] = info.title;
        else if (titles[p.replace(/^\/es/, '') || '/'] && titles[p.replace(/^\/es/, '') || '/'] === info.title) problems.push('Spanish page has the English title');
      }
      if (info.unprefixedCount) problems.push(info.unprefixedCount + ' wrong-language links, e.g. ' + info.unprefixed.join(' '));
      if (info.csp && info.csp.length) problems.push('CSP violations: ' + info.csp.join(' | '));
      const m = (info.text || '').match(BAD_WORDS);
      if (m) problems.push('banned wording: "' + m[0] + '"');
      if (!info.navToggle) problems.push('no menu button');
      if (!info.skip) problems.push('no skip link');
      for (const need of ['/data', '/privacy', '/accessibility']) if (!(info.footerLinks || '').includes(need)) { problems.push('footer lacks ' + need); break; }
    }
    for (const e of errs.slice(0, 3)) problems.push(e);
    for (const f of [...new Set(failed)].slice(0, 4)) problems.push(f);
    if (problems.length) bad++;
    rows.push((problems.length ? 'PROBLEM ' : 'ok      ') + p.padEnd(42) + ' ' + String(status).padEnd(4) + ' ' + (info.title || '').slice(0, 46) + (problems.length ? '\n          ' + problems.join('\n          ') : ''));
    if (LIVE) await new Promise(r => setTimeout(r, 1000));
  }
  await browser.close();
  console.log(rows.join('\n'));
  if (beaconBlocked) console.log('note: Cloudflare\'s analytics script was requested on ' + beaconBlocked + ' page loads and could not be resolved by this machine\'s DNS (not a site fault; the security policy allows that host)');
  console.log(bad ? ('SMOKE: ' + bad + ' page(s) with problems at width ' + WIDTH) : ('SMOKE-OK: every page loaded clean at width ' + WIDTH));
  process.exit(bad ? 1 : 0);
})().catch(e => { console.error('smoke crashed: ' + e.message); process.exit(2); });

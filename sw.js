// Radici service worker: keeps the app shell and photos available offline.
// Family data and messages always come live from Supabase (never cached here).
const CACHE = 'radici-v136';
const BADGE = 'radici-badge'; // keeps the number shown on the app icon
const SHELL = ['./', 'index.html', 'radici-data.js?v=136', 'i18n.js?v=136', 'manifest.webmanifest', 'icons/icon-192.png', 'icons/icon-512.png'];
self.addEventListener('install', e => {
  e.waitUntil(caches.open(CACHE).then(c => c.addAll(SHELL)).then(() => self.skipWaiting()));
});
self.addEventListener('activate', e => {
  e.waitUntil(caches.keys().then(ks => Promise.all(ks.filter(k => k !== CACHE && k !== BADGE).map(k => caches.delete(k)))).then(() => self.clients.claim()));
});
self.addEventListener('fetch', e => {
  const u = new URL(e.request.url);
  if (e.request.method !== 'GET' || u.origin !== location.origin) return; // Supabase + CDN go straight to network
  if (u.pathname.includes('/photos/') || u.pathname.includes('/icons/')) {
    // photos: cache first
    e.respondWith(caches.match(e.request).then(r => r || fetch(e.request).then(res => {
      if (res.ok) { const copy = res.clone(); caches.open(CACHE).then(c => c.put(e.request, copy)); } return res; // never keep a failed photo
    })));
    return;
  }
  // app files: network first (always asking the server if there is something newer), fall back to cache when offline
  e.respondWith(fetch(e.request, { cache: 'no-cache' }).then(res => {
    const copy = res.clone(); caches.open(CACHE).then(c => c.put(e.request, copy)); return res;
  }).catch(() => caches.match(e.request).then(r => r || caches.match('index.html'))));
});

// ---------- phone notifications (Web Push) + number on the app icon ----------
async function badgeGet() { const c = await caches.open(BADGE); const r = await c.match('n'); return r ? (parseInt(await r.text(), 10) || 0) : 0; }
async function badgeSet(n) { const c = await caches.open(BADGE); await c.put('n', new Response(String(n))); try { if (n > 0) { if (self.navigator.setAppBadge) await self.navigator.setAppBadge(n); } else if (self.navigator.clearAppBadge) await self.navigator.clearAppBadge(); } catch (x) {} }
self.addEventListener('push', e => {
  let d = {};
  try { d = e.data ? e.data.json() : {}; } catch (x) { d = { title: 'Radici', body: e.data ? e.data.text() : '' }; }
  e.waitUntil((async () => {
    try { await badgeSet((await badgeGet()) + 1); } catch (x) {}
    await self.registration.showNotification(d.title || 'Radici', {
      body: d.body || '', icon: 'icons/icon-192.png', badge: 'icons/icon-192.png',
      tag: d.tag || undefined, renotify: !!d.tag, data: { open: d.open || '' }
    });
  })());
});
self.addEventListener('notificationclick', e => {
  e.notification.close();
  const open = (e.notification.data && e.notification.data.open) || '';
  e.waitUntil((async () => {
    const list = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    for (const c of list) { if ('focus' in c) { c.postMessage({ type: 'open', view: open }); return c.focus(); } }
    return self.clients.openWindow('./' + (open ? '?open=' + open : ''));
  })());
});
self.addEventListener('message', e => { if (e.data && e.data.type === 'clearBadge') e.waitUntil(badgeSet(0)); });

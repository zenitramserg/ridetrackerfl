const CACHE_NAME = 'ridetrackerfl-v9';
const RUNTIME_CACHE = 'ridetrackerfl-runtime-v9';

// Assets to cache immediately on install
const STATIC_ASSETS = [
  '/',
  '/index.html',
  '/manifest.json',
  '/icons/icon-192x192.png',
  '/icons/icon-512x512.png'
];

// Install event - cache static assets
self.addEventListener('install', (event) => {
  console.log('[Service Worker] Installing...');
  event.waitUntil(
    caches.open(CACHE_NAME)
      .then((cache) => {
        console.log('[Service Worker] Caching static assets');
        // cache: 'reload' makes each precache fetch bypass the HTTP cache. Without
        // it addAll() may be served a copy the browser already holds from the old
        // version, so a cache-name bump can precache the PREVIOUS release's icons
        // and manifest and then serve them cache-first until the next bump. It was
        // reproduced locally on a server that sends no Cache-Control; production
        // sends max-age=0, must-revalidate, which hides it. This removes the
        // dependency on response headers entirely.
        return cache.addAll(STATIC_ASSETS.map((url) => new Request(url, { cache: 'reload' })));
      })
      .then(() => self.skipWaiting())
  );
});

// Activate event - cleanup old caches
self.addEventListener('activate', (event) => {
  console.log('[Service Worker] Activating...');
  event.waitUntil(
    caches.keys().then((cacheNames) => {
      return Promise.all(
        cacheNames
          .filter((name) => name !== CACHE_NAME && name !== RUNTIME_CACHE)
          .map((name) => {
            console.log('[Service Worker] Deleting old cache:', name);
            return caches.delete(name);
          })
      );
    }).then(() => self.clients.claim())
  );
});

// Fetch event - Network First for API, Cache First for assets
self.addEventListener('fetch', (event) => {
  const { request } = event;
  const url = new URL(request.url);

  // Skip non-GET requests
  if (request.method !== 'GET') return;

  // Live weather API (Open-Meteo) - Network only, never cache.
  // The header widget and weekly forecast poll this same URL on a timer;
  // caching it would freeze the response at whatever it was on first load
  // (same bug class as the rides.json Network-First fix below).
  if (url.hostname === 'api.open-meteo.com') {
    event.respondWith(fetch(request));
    return;
  }

  // Pages (HTML navigations) - Network First, so a new site version shows up
  // on the next visit instead of being stuck behind the cache. Falls back to
  // the cached page when offline.
  if (request.mode === 'navigate' || (request.headers.get('accept') || '').includes('text/html')) {
    event.respondWith(
      fetch(request)
        .then((response) => {
          if (response.ok) {
            const copy = response.clone();
            caches.open(RUNTIME_CACHE).then((cache) => cache.put(request, copy));
          }
          return response;
        })
        .catch(() => caches.match(request).then((r) => r || caches.match('/index.html'))
          // respondWith(undefined) throws, which would replace the offline
          // page with the browser's error page.
          .then((r) => r || new Response('<h1>Offline</h1><p>No cached copy of this page.</p>',
            { headers: { 'Content-Type': 'text/html' } })))
    );
    return;
  }

  // Data requests (rides JSON + Netlify functions) - Network First
  if (url.pathname === '/public/rides.json' || url.pathname.startsWith('/.netlify/functions/')) {
    event.respondWith(
      fetch(request)
        .then((response) => {
          if (response.ok) {
            const responseClone = response.clone();
            caches.open(RUNTIME_CACHE).then((cache) => {
              cache.put(request, responseClone);
            });
          }
          return response;
        })
        .catch(() => {
          return caches.match(request).then((cachedResponse) => {
            if (cachedResponse) {
              console.log('[Service Worker] Serving cached API data (offline)');
              return cachedResponse;
            }
            return new Response(
              JSON.stringify({
                rides: [],
                offline: true,
                message: 'You are offline. Showing cached data.'
              }),
              { headers: { 'Content-Type': 'application/json' } }
            );
          });
        })
    );
    return;
  }

  // Static assets - Cache First, fallback to Network
  event.respondWith(
    caches.match(request).then((cachedResponse) => {
      if (cachedResponse) {
        return cachedResponse;
      }
      return fetch(request).then((response) => {
        if (response.ok) {
          const responseClone = response.clone();
          caches.open(RUNTIME_CACHE).then((cache) => {
            cache.put(request, responseClone);
          });
        }
        return response;
      });
    })
  );
});

// Background sync for offline updates (future enhancement)
self.addEventListener('sync', (event) => {
  if (event.tag === 'sync-rides') {
    console.log('[Service Worker] Background syncing rides...');
    event.waitUntil(
      fetch('/.netlify/functions/airtable?tableId=tbl7xURgDo5wU4z5t')
        .then(response => response.json())
        .then(data => {
          return caches.open(RUNTIME_CACHE).then(cache => {
            cache.put('/.netlify/functions/airtable',
              new Response(JSON.stringify(data))
            );
          });
        })
        .catch(err => console.log('[Service Worker] Sync failed:', err))
    );
  }
});

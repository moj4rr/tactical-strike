# Tactical Strike — 3D HTML5 FPS & Battle Royale

A high-performance, mobile- and desktop-ready **3D First/Third-Person Shooter & Battle Royale** built with **Three.js (WebGL)**. Installable as a PWA with responsive touch controls, keyboard/mouse controls, Arabic & English localization, and a commercial white-label configuration layer.

---

## Key Features

- **4 Game Modes**: Team Deathmatch (4v4), Free-For-All, Gun Game, and **Battle Royale** (shrinking safe zone, red zone bombardment, looting, armor plates, medkits, airdrops, and 16 enterable two-story houses with doors, breakable windows, and stairs).
- **4 Maps**: Port, City, Valley, and **Royale Island** (multi-biome: meadow, red-rock desert, pine highlands, oasis lagoon, river with 5 bridges).
- **AAA Battle Royale Performance Engine**:
  - **Spatial World Chunking (`64m × 64m`) + Static Geometry Batching** (cuts static draw calls by ~90% with zero quality loss).
  - **Dynamic Perspective Streaming & Distance Culling** for world chunks, shadows, doors, breakable windows, and loot pickups.
  - **Spatial Hash Grid (`16m × 16m`)** for O(1) collision (`blocked` / `freePlayerPosition`).
  - **Analytical 3D AABB Slab-Ray LOS (`seeRay`)** replacing expensive brute-force mesh raycasting.
  - **Shared Material & Geometry Caching** across houses and all 145+ loot pickups.
- **Upgraded Zipline Escape System**: 3D pulley rig, overhead hanging character animation (TPP), catenary cable path, constant-speed easing (`32 m/s`), FOV speed boost, and an emergency **Stop / Drop-off** button (`G` key or touch button).
- **White-Label & Monetization Ready (`config.js`)**:
  - Rebrand title and theme colors in seconds.
  - Pre-wired adapters for **Poki**, **CrazyGames**, and custom ad SDKs (interstitial + rewarded).
  - Optional analytics event hook and live FPS badge toggle.
- **Controls**:
  - **Desktop**: `WASD` Move, Mouse Look, Left Click Fire, Right Click Scope, `Space` Jump, `G` Zipline / Drop off (or Armor Plate when away from zipline), `R` Reload.
  - **Mobile**: Virtual joystick, touch look, dedicated fire/scope/slide/jump/reload/zipline buttons.
- **PWA Ready**: Includes `manifest.json`, `sw.js`, `_headers`, and `icon-192.png` / `icon-512.png`.

---

## Package Structure

- `index.html` — Main game application & Three.js engine.
- `config.js` — White-label branding, default language, ad SDK & analytics configuration.
- `manifest.json` — Progressive Web App manifest.
- `sw.js` — Service worker cleanup script.
- `_headers` — Recommended HTTP security/cache headers (Netlify / Cloudflare Pages).
- `icon-192.png`, `icon-512.png` — PWA app icons.
- `README.md` — Documentation.
- `LICENSE.txt` — Commercial license terms template.

---

## Quick Start / Deployment

1. **Local preview**: Serve the folder with any static server (e.g. `python3 -m http.server 8080` or VS Code Live Server) and open `http://localhost:8080`.
2. **Production deploy**: Upload the folder directly to **Cloudflare Pages**, **Netlify**, **GitHub Pages**, **Vercel**, or standard cPanel hosting.
3. **Rebrand / Monetize**: Edit `config.js` to set `gameTitle`, `accentColor`, `defaultLang`, `showPerfBadge`, and `ads.provider` (`'none' | 'poki' | 'crazygames' | 'custom'`).

---

## Technical Requirements

- Modern browser with WebGL support (Chrome, Edge, Safari, Firefox; iOS & Android supported).
- Loads Three.js `r128` via CDN (`cdnjs.cloudflare.com`).
- **Pre-sale IP checklist**: Before listing on public marketplaces (e.g., CodeCanyon / Codester), ensure all included character names, skins, audio clips, and icons are original or properly licensed for redistribution.

---

## نبذة سريعة (العربية)

لعبة تصويب ثلاثية الأبعاد (منظور أول وثالث) + **باتل رويال** مبنية بـ Three.js وتعمل على الجوال والكمبيوتر كـ PWA:
- **4 أطوار لعب** (فريق ضد فريق، الكل ضد الكل، السلاح المتدرج، باتل رويال) و**4 خرائط**.
- **محرك أداء محسّن للباتل رويال**: تقسيم الخريطة إلى قطاعات (Chunk Streaming) ودمج مجسمات ثابتة لتقليل أوامر الرسم بنحو 90%، شبكة تصادم Spatial Hash Grid، وفحص رؤية AABB فائق السرعة.
- **زيبلاين مطوّر**: أنيميشن تعليق، بكرة ثلاثية الأبعاد، سرعة سلسة للهروب، وزر توقف/نزول فوري (`G`).
- **جاهزة لإعادة العلامة التجارية والإعلانات** عبر تعديل ملف `config.js` فقط (Poki / CrazyGames / مخصص).

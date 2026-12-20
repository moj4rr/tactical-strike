/**
 * Tactical Strike — Commercial White-Label & Monetization Configuration
 * Edit this file to rebrand, localize, or connect ad/analytics SDKs
 * without modifying index.html.
 */
window.TS_GAME_CONFIG = {
  // === Branding / Reskin ===
  gameTitle: 'Tactical Strike',
  accentColor: '#e2a63f',       // Primary UI accent (--a)
  teamBlueColor: '#5f9fd8',     // Blue team accent (--b)
  teamRedColor: '#d4505c',      // Red team accent (--r)

  // === Language & UX ===
  // Set to 'en', 'ar', or null to respect the player's saved browser choice
  defaultLang: null,
  showPerfBadge: false,         // Show minimal live FPS badge (top-left)

  // === Dedicated WebSocket Multiplayer Server ===
  // Connected to your live Railway WebSocket server.
  // Leave empty '' to fall back to PeerJS P2P.
  serverUrl: 'wss://tactical-strike-production.up.railway.app',

  // === Monetization / Ad SDK Integration ===
  // provider: 'none' | 'poki' | 'crazygames' | 'custom'
  ads: {
    provider: 'none',
    interstitialOnMatchEnd: true,
    interstitialCooldownSec: 90,
    rewardedCoinBonus: 120,
    // Custom hooks (used when provider === 'custom')
    onInterstitial: null,       // function(doneCallback) { ... doneCallback(); }
    onRewarded: null            // function(onReward, onClose) { ... onReward(); onClose(); }
  },

  // === Optional Analytics Hook ===
  // function(eventName, payload) {}
  onAnalyticsEvent: null
};

/**
 * Lightweight Ad & Analytics Adapter (Poki / CrazyGames / Custom ready)
 */
(function () {
  const cfg = window.TS_GAME_CONFIG;
  let lastAdTime = 0;

  function emit(name, payload) {
    if (typeof cfg.onAnalyticsEvent === 'function') {
      try { cfg.onAnalyticsEvent(name, payload || {}); } catch (_) {}
    }
  }

  function showInterstitial(done) {
    const finish = typeof done === 'function' ? done : function () {};
    const ads = cfg.ads || {};
    if (!ads.provider || ads.provider === 'none') return finish();
    const now = Date.now();
    if (now - lastAdTime < (ads.interstitialCooldownSec || 90) * 1000) return finish();
    lastAdTime = now;
    emit('ad_interstitial_start', { provider: ads.provider });

    try {
      if (ads.provider === 'poki' && window.PokiSDK && typeof window.PokiSDK.commercialBreak === 'function') {
        window.PokiSDK.commercialBreak().then(finish).catch(finish);
        return;
      }
      if (ads.provider === 'crazygames' && window.CrazyGames && window.CrazyGames.SDK && window.CrazyGames.SDK.ad) {
        window.CrazyGames.SDK.ad.requestAd('midgame', { adFinished: finish, adError: finish });
        return;
      }
      if (ads.provider === 'custom' && typeof ads.onInterstitial === 'function') {
        ads.onInterstitial(finish);
        return;
      }
    } catch (_) {}
    finish();
  }

  function showRewarded(onReward, onClose) {
    const reward = typeof onReward === 'function' ? onReward : function () {};
    const close = typeof onClose === 'function' ? onClose : function () {};
    const ads = cfg.ads || {};
    if (!ads.provider || ads.provider === 'none') return close();
    emit('ad_rewarded_start', { provider: ads.provider });

    try {
      if (ads.provider === 'poki' && window.PokiSDK && typeof window.PokiSDK.rewardedBreak === 'function') {
        window.PokiSDK.rewardedBreak().then((ok) => { if (ok) reward(); close(); }).catch(close);
        return;
      }
      if (ads.provider === 'crazygames' && window.CrazyGames && window.CrazyGames.SDK && window.CrazyGames.SDK.ad) {
        window.CrazyGames.SDK.ad.requestAd('rewarded', { adFinished: () => { reward(); close(); }, adError: close });
        return;
      }
      if (ads.provider === 'custom' && typeof ads.onRewarded === 'function') {
        ads.onRewarded(reward, close);
        return;
      }
    } catch (_) {}
    close();
  }

  window.TS_ADS = {
    showInterstitial,
    showRewarded,
    onMatchEnd(info) {
      emit('match_end', info);
      if (cfg.ads && cfg.ads.interstitialOnMatchEnd) showInterstitial();
    },
    emit
  };
})();

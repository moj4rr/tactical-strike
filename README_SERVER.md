# تشغيل سيرفر Tactical Strike (مجاناً في دقيقتين)

هذا السيرفر يحل مشكلة انضمام الأصدقاء بالرابط عبر **4G / 5G / Wi-Fi** نهائياً (بدون مشاكل PeerJS أو انقطاع عند فتح واتساب!).

## طريقة 1: الرفع المجاني على Render.com (الأسهل)
1. ارفع مجلد `server/` على GitHub (أو مع ملفات اللعبة).
2. ادخل [render.com](https://render.com) واضغط **New → Web Service**.
3. اختر المستودع، واجعل:
   - **Root Directory**: `server`
   - **Build Command**: `npm install`
   - **Start Command**: `npm start`
4. بعد التشغيل ستحصل على رابط مثل:
   `https://tactical-strike-server.onrender.com`
5. حوّله إلى `wss://` وضعه في ملف `config.js` في اللعبة:
   ```js
   serverUrl: 'wss://tactical-strike-server.onrender.com',
   ```
6. **انتهى!** الآن أي رابط غرفة ترسله لصديقك (`?room=TS-XXXX`) سيدخل معك في **نفس الفريق فوراً** من أي شبكة وأي جهاز!

## طريقة 2: التشغيل المحلي للتجربة
```bash
cd server
npm install
npm start
```
سيعمل على: `ws://localhost:8080`
(وفحص الصحة على: `http://localhost:8080/health`)

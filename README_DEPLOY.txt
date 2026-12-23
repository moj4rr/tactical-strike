طريقة رفع السيرفر على Railway (خلال دقيقتين):

1. افتح مشروعك في Railway (المرتبط بـ tactical-strike-production.up.railway.app).
2. ارفع الملفين الموجودين في هذا المجلد (أو ادفعهم لريبو GitHub المربوط بـ Railway):
   - server.js
   - package.json
3. من إعدادات المشروع → Variables أضف المتغير التالي:
   - GEMINI_API_KEY = مفتاح Gemini API الخاص بك (من https://aistudio.google.com/apikey)
   - (اختياري) GEMINI_MODEL = gemini-2.0-flash
   - (اختياري) AI_MAX_PER_MIN = 20
   - (اختياري) AI_MAX_PER_DAY = 150
4. أعد النشر (Deploy). بعد النشر افتح الرابط في المتصفح للتأكد:
   https://tactical-strike-production.up.railway.app/health
   المفروض يرجع: "ok": true و "aiConfigured": true

ملاحظة: بعد التحديث، طلبات الصداقة (البريد)، الدعوات، والغرف 4v4، وذكاء الـ AI لكل اللاعبين ستشتغل تلقائياً بدون ما يحط أي لاعب مفتاح API!

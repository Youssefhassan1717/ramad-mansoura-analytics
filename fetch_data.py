"""
Pulls read-only analytics from the Ramad Mansoura booking Postgres DB
and writes a single data.json consumed by index.html.

Usage:
    python fetch_data.py

Environment:
    DATABASE_URL   Postgres connection string. Falls back to the public
                   Railway proxy URL if not set (for local dev only).
"""

from __future__ import annotations

import json
import os
import re
import sys
import io
from collections import Counter, defaultdict
from datetime import datetime, date
from pathlib import Path

import psycopg2
import psycopg2.extras

# Force UTF-8 stdout on Windows so Arabic prints correctly.
if hasattr(sys.stdout, "buffer"):
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

DSN = os.environ.get("DATABASE_URL")
if not DSN:
    print(
        "ERROR: DATABASE_URL environment variable is not set.\n"
        "Set it before running, e.g.:\n"
        '  $env:DATABASE_URL = "postgresql://user:pass@host:port/db"',
        file=sys.stderr,
    )
    sys.exit(1)

OUT = Path(__file__).parent / "data.json"


# ─────────────────────────── Arabic normalization ───────────────────────────
_AR_DIACRITICS = re.compile(r"[\u064B-\u0652\u0670\u0640]")  # tashkeel + tatweel


def norm_ar(s: str) -> str:
    if not s:
        return ""
    s = s.strip()
    s = _AR_DIACRITICS.sub("", s)
    # unify alef forms
    s = re.sub(r"[إأآٱ]", "ا", s)
    # ta marbuta -> ha (helps matching "الدقهلية" vs "الدقهليه")
    s = s.replace("ة", "ه")
    # alef maksura -> ya
    s = s.replace("ى", "ي")
    # strip "ال" prefix for matching only (we keep original for display)
    return s


# ───────────────── Governorate dictionary (Egyptian محافظات) ─────────────────
# Canonical display name  -> list of aliases (already normalized via norm_ar)
GOVERNORATES: dict[str, list[str]] = {
    "الدقهلية":    ["الدقهليه", "دقهليه", "دقهلية", "الدقهلي"],
    "الغربية":     ["الغربيه", "غربيه"],
    "كفر الشيخ":   ["كفر الشيخ", "كفرالشيخ"],
    "دمياط":       ["دمياط"],
    "الشرقية":     ["الشرقيه", "شرقيه", "السرقيه", "سرقيه"],
    "القليوبية":   ["القليوبيه", "قليوبيه", "قليوب"],
    "المنوفية":    ["المنوفيه", "منوفيه"],
    "البحيرة":     ["البحيره", "بحيره"],
    "الإسكندرية":  ["الاسكندريه", "اسكندريه", "اسكندريا"],
    "القاهرة":     ["القاهره", "قاهره"],
    "الجيزة":      ["الجيزه", "جيزه"],
    "بورسعيد":     ["بورسعيد", "بور سعيد"],
    "الإسماعيلية": ["الاسماعيليه", "اسماعيليه", "الاسماعليه"],
    "السويس":      ["السويس", "سويس"],
    "شمال سيناء":  ["شمال سيناء", "شمال سينا"],
    "جنوب سيناء":  ["جنوب سيناء", "جنوب سينا"],
    "الفيوم":      ["الفيوم", "فيوم"],
    "بني سويف":    ["بني سويف", "بنى سويف"],
    "المنيا":      ["المنيا", "منيا"],
    "أسيوط":       ["اسيوط"],
    "سوهاج":       ["سوهاج"],
    "قنا":         ["قنا"],
    "الأقصر":      ["الاقصر", "اقصر"],
    "أسوان":       ["اسوان"],
    "البحر الأحمر": ["البحر الاحمر", "بحر احمر"],
    "الوادي الجديد": ["الوادي الجديد", "وادي جديد"],
    "مطروح":       ["مطروح", "مرسي مطروح", "مرسى مطروح"],
}

# Towns that imply a specific governorate. Anything in Dakahlia gets priority
# because that is where the hospital is.
GHARBIA_CITIES = [
    "المحله الكبرى", "المحلة الكبرى", "المحله الكبري", "المحلة الكبري",
    "المحله", "المحلة",
    "سمنود", "طنطا", "زفتى", "بسيون", "قطور", "كفر الزيات", "السنطه",
]

KAFR_ELSHEIKH_CITIES = [
    "الحامول", "بيلا", "دسوق", "فوه", "فوة",
    "سيدي سالم", "سيدى سالم", "قلين", "الرياض",
    "مطوبس", "البرلس",
]

SHARKIA_CITIES = [
    "كفر صقر", "الزقازيق", "ههيا", "منيا القمح", "ابو حماد",
    "فاقوس", "القرين", "ابو كبير", "ديرب نجم", "مشتول السوق",
    "الابراهيميه", "الابراهيمية", "الحسينيه", "الحسينية",
    "أولاد صقر", "اولاد صقر", "بلبيس",
    # additions
    "صان الحجر", "العاشر من رمضان", "العاشر من رمضن",
    "عاشر من رمضان", "10 رمضان", "كفرصقر",
]

DAMIETTA_CITIES = [
    "دمياط", "فارسكور", "كفر سعد", "كفر البطيخ", "راس البر",
    "رأس البر", "الزرقا", "ميت ابو غالب", "ميت أبو غالب",
    "التوفيقية", "السرو",
]

CAIRO_AREAS = [
    "مصر الجديده", "مصر الجديدة", "التجمع الخامس", "مدينه نصر",
    "مدينة نصر", "السيده نفيسه", "السيدة نفيسة", "المعادي",
    "الزمالك", "حلوان", "عين شمس", "المطريه القاهره",
]

GIZA_AREAS = [
    "الجيزه", "الجيزة", "امبابه", "امبابة", "6 اكتوبر",
    "٦ اكتوبر", "اكتوبر", "الهرم", "فيصل", "الدقي",
    "المهندسين", "البدرشين",
]

MENOFIA_CITIES = [
    "المنوفيه", "المنوفية", "شبين الكوم", "قويسنا", "quesna",
    "سرس الليان", "بركة السبع", "تلا", "الباجور", "منوف",
]

BEHEIRA_CITIES = [
    "دمنهور", "كفر الدوار", "رشيد", "ايتاي البارود",
    "ابو حمص", "شبراخيت", "كوم حماده", "حوش عيسي",
]

NORTH_SINAI_CITIES = ["العريش", "بئر العبد", "رفح", "الشيخ زويد"]
NEW_VALLEY_CITIES = ["الخارجه", "الخارجة", "الواحات الخارجه", "الداخله", "الفرافرة"]
ASSIUT_CITIES = ["اسيوط", "أسيوط", "ابنوب", "ديروط", "القوصية", "البداري"]

# Dakahlia villages / markaz / neighborhoods that appear in the free-text
# address field but do NOT explicitly mention "الدقهلية".
DAKAHLIA_CITIES = [
    # Major centers
    "المنصوره", "المنصورة", "منصوره", "منصورة", "mansoura",
    "السنبلاوين", "سنبلاوين", "السنبلايوين", "السينبلاوين",
    "اجا", "أجا",
    "طلخا",
    "دكرنس",
    "شربين", "سربين", "شرببن",
    "بلقاس", "يلقاس",
    "ميت غمر",
    "المطريه", "المطرية",
    "نبروه",
    "جمصه", "جمصة",
    "بني عبيد", "بنى عبيد", "بني عببد",
    "منيه النصر", "منية النصر", "مينه النصر",
    "تمي الامديد", "تمى الامديد",
    "الكردي",
    "ميت سلسيل",
    "الجمالية", "الجماليه",
    "المنزله", "المنزلة", "المنزلع",
    # محلة دمنة area
    "محله دمنه", "محلة دمنه", "محلة دمنة", "محله الدمنه",
    "محلة الدمنة", "محل الدمنه", "محل الدمنة",
    "منيه محله دمنه", "منية محلة دمنة", "منيه محله الدمنه",
    "منيه محل الدمنه", "منية محل الدمنه",
    "منشأة السلام", "منشاة السلام", "منشأة البدى", "منشاة البدى",
    # Villages & neighborhoods
    "جديله",
    "بلجاي",
    "نوسا", "نوسا الغيط",
    "الستاموني", "الستامونى",
    "سندوب",
    "شها",
    "بطره", "بطرة", "بسطره",
    "طناح",
    "بهوت",
    "برق العز", "ب ق العز",
    "كفر البدماص", "كفر بدماص",
    "الخياريه", "الخيارية",
    "نقيطه", "نقيطة",
    "سلامون القماش", "سلامون", "سلمون القماش",
    "عزبه الشال", "عزبة الشال",
    "عزبه عقل", "عزبة عقل",
    "عزبه التحسين", "عزبة التحسين",
    "عزبه سعد الدين", "عزبة سعد الدين",
    "عزبه فرج", "عزبة فرج",
    "عزبة الشلبي", "عزبه الشلبي",
    "عزبه الشال", "عزبة الشال",
    "عزبه سرسق", "عزبة سرسق",
    "عزبه خطاب", "عزبة خطاب",
    "عزبه خليل المعصره",
    "عزبه شكري", "عزبة شكري",
    "عزبه السراج", "عزبة السراج",
    "عزبه خليل", "عزبة خليل",
    "ميت مزاح",
    "ميت عنتر",
    "ميت خميس",
    "ميت بدر خميس",
    "ميت خضير",
    "ميت الصارم",
    "ميت خيرون",
    "ميت ابو الحسين", "ميت أبو الحسين",
    "ميت سيلسيل", "ميت سلسيل",
    "ميت فارس", "ميت فاتك", "ميت عساس", "ميت جراح",
    "ميت الكرماء", "ميت الكرم",
    "ميت الخولي", "ميت الخولى", "ميت الخولي مؤمن", "ميت الخولى مؤمن",
    "ميت نابت", "ميت محمود", "ميت عزون", "ميت طريف",
    "ميت ضافر", "ميت رومي", "ميت دمسيس", "ميت ابو غالب",
    # ست أبو الهول
    "ست ابو الهول", "ست أبو الهول",
    "كفر الجنينه", "كفر الجنينة",
    "كفر طنبول",
    "كفر الجلاء",
    "كفر البرامون", "كفر برامون",
    "كفور البهايته",
    "كفرحجي الفرايحه", "كفر حجي الفرايحه",
    "كفرالباز", "كفر الباز",
    "كفر نعمان",
    "كفر دميره",
    "كفر بدواي", "كفر بدواى",
    "كفر الشنهاب",
    "كفر الشناوى", "كفر الشناوي",
    "كفر الحصه", "كفر الحصة",
    "كفر الترعه", "كفر الترعة",
    "كفر العرب",
    "كفر الطويله", "كفر الطويلة",
    "كفر حجازي", "كفر جعفر",
    # كوم villages in Dakahlia
    "كوم بني مراس", "كوم الدربي", "كوم الدرب",
    "البرامون", "البارمون", "اابرامون",
    "بدواي", "بدواى", "منيه بدواي",
    "ديسط",
    "جلموه", "جلمه",
    "ديمشلت", "ديمشلط",
    "دنجواي",
    "دميره", "دميرة", "كفر دميره القديم",
    "توريل", "توريل الجديده", "توريل الجديدة",
    "تلبانه", "تلبانة",
    "اوليلة", "اويلة",
    "قولنجيل", "قولونجيل",
    "بسنديله", "بسنديلة",
    "اشمون الرمان",
    "نشا",
    "الدنابيق",
    "فرنوي", "البكارشة",
    "اويش الحجر", "ويش الحجر",
    # Mit Ghamr area extras
    "برمبال", "برمبال الجديده", "برمبال الجديدة",
    # Mansoura landmarks / neighborhoods (appear often in free addresses)
    "توريل", "الجلاء", "المختلط", "المجزر", "البداله", "البدالة",
    "مستشفي الصدر", "مستشفى الصدر",
    "مساكن الشناوي", "مساكن مشعل", "مساكن العبور", "مساكن الطياره",
    "دوران المجزر",
    "حاره صلاح الدين", "حارة الجيش",
    "الدهار",
    "شارع عبده معروف", "ش عبده معروف",
    "شارع محمد فتحي", "ش محمد فتحي", "ش محمد فتحى",
    "ش العسقلاني", "ش السعيد",
    "ش البشلاوى", "ش البلتاجي", "ش البلتاجى",
    "ش الكرنك",
    "ش الجيش",
    "ش الجمهوريه", "ش الجمهورية",
    "تقسيم خطاب", "تقسيم سامي الجمل",
    "الاتوبيس الجديد", "الأتوبيس الجديد",
    "ابراج الجلاء", "أبراج الجلاء",
    "منشيه السيد محمود", "منشأة السيد محمود",
    "أبو القراميط", "ابو القراميط",
    "نوب طريف",
    "نقولا",
    "مركز مشالي",
    "مساكن الطيارة السنبلاوين", "مساكن الطياره السينبلاوين",
    "حوض الجنينه", "حوض الجنينة",
    "حاره الزهيري",
    "دماص",
    "شاوة", "شاوه",
    "شبرا بدين", "شبراهور",
    "شرمساح",
    "شرنقاش",
    "صان البحريه",
    "طمان",
]
DAKAHLIA_CITIES_N = [norm_ar(c) for c in DAKAHLIA_CITIES]
GHARBIA_CITIES_N = [norm_ar(c) for c in GHARBIA_CITIES]
KFS_CITIES_N = [norm_ar(c) for c in KAFR_ELSHEIKH_CITIES]
SHARKIA_CITIES_N = [norm_ar(c) for c in SHARKIA_CITIES]
DAMIETTA_CITIES_N = [norm_ar(c) for c in DAMIETTA_CITIES]
CAIRO_AREAS_N = [norm_ar(c) for c in CAIRO_AREAS]
GIZA_AREAS_N = [norm_ar(c) for c in GIZA_AREAS]
MENOFIA_CITIES_N = [norm_ar(c) for c in MENOFIA_CITIES]
BEHEIRA_CITIES_N = [norm_ar(c) for c in BEHEIRA_CITIES]
NORTH_SINAI_CITIES_N = [norm_ar(c) for c in NORTH_SINAI_CITIES]
NEW_VALLEY_CITIES_N = [norm_ar(c) for c in NEW_VALLEY_CITIES]
ASSIUT_CITIES_N = [norm_ar(c) for c in ASSIUT_CITIES]

GOV_ALIASES_N = {
    canonical: [norm_ar(a) for a in aliases]
    for canonical, aliases in GOVERNORATES.items()
}

# Ordered list of (city_list, canonical_name). Damietta and Sharkia are
# checked BEFORE the Dakahlia fallback so that `كفر سعد`, `فارسكور`,
# `كفر صقر`, `صان الحجر` don't get absorbed by generic كفر/ميت rules.
CITY_LOOKUPS = [
    (DAMIETTA_CITIES_N,     "دمياط"),
    (SHARKIA_CITIES_N,      "الشرقية"),
    (GHARBIA_CITIES_N,      "الغربية"),
    (KFS_CITIES_N,          "كفر الشيخ"),
    (CAIRO_AREAS_N,         "القاهرة"),
    (GIZA_AREAS_N,          "الجيزة"),
    (MENOFIA_CITIES_N,      "المنوفية"),
    (BEHEIRA_CITIES_N,      "البحيرة"),
    (NORTH_SINAI_CITIES_N,  "شمال سيناء"),
    (NEW_VALLEY_CITIES_N,   "الوادي الجديد"),
    (ASSIUT_CITIES_N,       "أسيوط"),
    (DAKAHLIA_CITIES_N,     "الدقهلية"),
]


def detect_governorate(address: str | None) -> str:
    if not address:
        return "غير محدد"
    n = norm_ar(address)
    # 1) direct governorate name hit
    for canonical, aliases in GOV_ALIASES_N.items():
        for a in aliases:
            if a and a in n:
                return canonical
    # 2) Known cities → governorate (order matters; Damietta/Sharkia first)
    for city_list, gov in CITY_LOOKUPS:
        for city in city_list:
            if city and city in n:
                return gov
    # 3) Latin-script fallbacks
    low = (address or "").lower()
    if "dakahlia" in low or "mansoura" in low:
        return "الدقهلية"
    if "giza"  in low: return "الجيزة"
    if "cairo" in low: return "القاهرة"
    if "alex"  in low: return "الإسكندرية"
    if "menoufia" in low or "menofia" in low: return "المنوفية"
    return "غير محدد"


# ───────────────── Dakahlia markaz (مراكز) classification ─────────────────
# For bookings already classified as "الدقهلية", break them further down by
# markaz. Each key is the canonical markaz name; values are villages /
# neighborhoods / landmarks that fall under that markaz. Order matters: more
# specific names first.
DAKAHLIA_MARKAZ: dict[str, list[str]] = {
    "مركز المنصورة": [
        "المنصوره", "المنصورة", "منصوره", "منصورة", "mansoura",
        "توريل", "الجلاء", "المختلط", "جديله", "جديلة",
        "البداله", "البدالة",
        "كفر البدماص", "كفر بدماص",
        "سندوب", "المشايه", "المشاية",
        "دماص",
        "الدهار",
        "مستشفى الصدر", "مستشفي الصدر",
        "مساكن الشناوي", "مساكن العبور", "ابراج الجلاء", "أبراج الجلاء",
        "تقسيم خطاب", "تقسيم سامي الجمل",
        "المجزر", "دوران المجزر",
        "الاتوبيس الجديد", "الأتوبيس الجديد",
        "حاره صلاح الدين", "حارة الجيش",
        "ميت عنتر",  # قرية تابعة لمركز المنصورة
        "ميت حدر",
        "منشيه عبد الحق", "منشأة عبد الحق",
    ],
    "مركز طلخا": [
        "طلخا",
        "ميت مزاح",
        "كفر البرامون", "كفر برامون", "البرامون", "البارمون", "اابرامون",
        "كفر الجنينه", "كفر الجنينة",
        "كفر الحصه", "كفر الحصة",
        "كفر نعمان",
        "دميره", "دميرة", "كفر دميره", "كفر دميرة",
        "دنجواي",
        "ديمشلت", "ديمشلط",
        "ديسط",
        "كفر الطويله", "كفر الطويلة",
        "بسنديله", "بسنديلة",
    ],
    "مركز أجا": [
        "اجا", "أجا",
        "نوسا", "نوسا الغيط",
        "ميت الكرما", "ميت الكرماء", "ميت الكرم",
        "ميت بدر خميس",
        "ست ابو الهول", "ست أبو الهول",
        "جلموه", "جلمه",
        "كفر العرب",
        "كفرحجي الفرايحه", "كفر حجي الفرايحه",
    ],
    "مركز ميت غمر": [
        "ميت غمر",
        "برمبال", "برمبال الجديده", "برمبال الجديدة",
        "شها",
        "ميت حمل",
        "زفر",
        "كفر الترعه", "كفر الترعة",
        "ميت خيرون",
    ],
    "مركز السنبلاوين": [
        "السنبلاوين", "سنبلاوين", "السنبلايوين", "السينبلاوين",
        "الستاموني", "الستامونى",
        "ميت جراح",
        "ميت فارس",
        "ميت فاتك",
        "ميت عساس",
        "مساكن الطياره", "مساكن الطيارة",
        "نقيطه", "نقيطة",
    ],
    "مركز دكرنس": [
        "دكرنس",
        "كفر بدواي", "كفر بدواى",
        "بدواي", "بدواى",
        "منيه بدواي", "منية بدواي",
        "كفر أبو ناصر", "كفر ابو ناصر",
        "نقولا",
        "طناح",
    ],
    "مركز شربين": [
        "شربين", "سربين", "شرببن",
        "كفر الشناوي", "كفر الشناوى",
        "نوب طريف",
        "بطره", "بطرة", "بسطره",
        "كفر الشنهاب",
    ],
    "مركز بلقاس": [
        "بلقاس", "يلقاس",
        "فرنوي",
        "البكارشة",
        "كوم النور",
        "بهوت",
    ],
    "مركز المطرية": [
        "المطريه", "المطرية",
        "جمصه", "جمصة",
    ],
    "مركز نبروه": [
        "نبروه", "نبروة",
        "بلجاي",
        "الكردي",
        "سلامون", "سلامون القماش", "سلمون القماش",
        "اشمون الرمان",
        "كفرالباز", "كفر الباز",
    ],
    "مركز ميت سلسيل": [
        "ميت سلسيل", "ميت سيلسيل",
        "ميت محمود",
        "ميت رومي",
        "ميت الخولي مؤمن", "ميت الخولى مؤمن",
        "ميت الخولي", "ميت الخولى",
        "ميت نابت",
    ],
    "مركز تمي الأمديد": [
        "تمي الامديد", "تمى الامديد",
        "ميت طريف",
        "ميت ضافر",
        "ميت دمسيس",
    ],
    "مركز بني عبيد": [
        "بني عبيد", "بنى عبيد", "بني عببد",
        "كوم بني مراس",
        "كوم الدربي", "كوم الدرب",
        "ميت ابو الحسين", "ميت أبو الحسين",
        "ميت ابو غالب", "ميت أبو غالب",
        "شبرا بدين",
    ],
    "مركز منية النصر": [
        "منيه النصر", "منية النصر", "مينه النصر",
        "شاوه", "شاوة",
        "قولنجيل", "قولونجيل",
    ],
    "مركز محلة دمنة": [
        "محله دمنه", "محلة دمنه", "محلة دمنة", "محله الدمنه",
        "محلة الدمنة", "محل الدمنه", "محل الدمنة",
        "منيه محله دمنه", "منية محلة دمنة", "منيه محله الدمنه",
        "منيه محل الدمنه", "منية محل الدمنه",
        "منشأة السلام", "منشاة السلام",
        "كفور البهايته",
        "ميت خميس",
    ],
    "مركز الجمالية": [
        "الجمالية", "الجماليه",
        "عزبه التحسين", "عزبة التحسين",
        "الدنابيق",
        "نشا",
        "شرمساح",
        "صان البحريه",
        "برق العز", "ب ق العز",
    ],
    "مركز المنزلة": [
        "المنزله", "المنزلة", "المنزلع",
        "ميت خضير",
        "ميت الصارم",
        "التوفيقية", "التوفيقيه",
        "كفر العرب",  # ترد أحياناً في المنزلة
    ],
    "مركز جمصة": [
        "جمصه", "جمصة",
    ],
}

DAKAHLIA_MARKAZ_N = {
    markaz: [norm_ar(v) for v in villages]
    for markaz, villages in DAKAHLIA_MARKAZ.items()
}


def detect_dakahlia_markaz(address: str | None) -> str:
    """Return the Dakahlia markaz for an address already classified as
    الدقهلية. If no markaz keyword matches, return "الدقهلية — غير محدد"."""
    if not address:
        return "الدقهلية — غير محدد"
    n = norm_ar(address)
    for markaz, villages in DAKAHLIA_MARKAZ_N.items():
        for v in villages:
            if v and v in n:
                return markaz
    return "الدقهلية — غير محدد"


# ─────────────────────────── Service name cleanup ───────────────────────────
def clean_service(name: str) -> str:
    if not name:
        return name
    # The DB stores an en-dash that shows as a replacement char in some
    # encodings; keep a normal hyphen for robust display.
    return (
        name.replace("\u2013", "-")
            .replace("\u2014", "-")
            .replace("\ufffd", "-")
            .strip()
    )


# ────────────────────────────── Main ────────────────────────────────────────
def fetch() -> dict:
    print(f"Connecting to {DSN.split('@')[-1]} ...")
    conn = psycopg2.connect(DSN, connect_timeout=20)
    conn.set_session(readonly=True, autocommit=True)
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    # ── services lookup
    cur.execute("SELECT service_id, service_name, daily_capacity FROM booking_system_services")
    services = {r["service_id"]: clean_service(r["service_name"]) for r in cur.fetchall()}

    # ── all bookings joined with patient address/gender/age
    cur.execute("""
        SELECT b.booking_id, b.patient_id, b.service_id,
               b.appointment_date, b.created_at, b.status,
               b.booking_channel, b.preferred_language,
               b.referral_source, b.fees::text AS fees,
               b.booking_duration_seconds,
               p.address, p.gender, p.age
          FROM booking_system_bookings b
          LEFT JOIN booking_system_patients_records p
                 ON p.patient_id = b.patient_id
    """)
    rows = cur.fetchall()
    print(f"Loaded {len(rows)} bookings.")

    # ── counters
    total = len(rows)
    by_status = Counter()
    by_channel = Counter()
    by_language = Counter()
    by_referral = Counter()
    by_fees = Counter()
    by_gender = Counter()
    by_service = Counter()
    by_gov = Counter()
    by_markaz = Counter()               # Dakahlia markaz breakdown
    status_by_markaz = defaultdict(Counter)
    by_month = Counter()                # appointment month
    by_created_month = Counter()        # created month
    by_dow = Counter()                  # day-of-week of appointment
    by_hour_created = Counter()         # hour of created_at
    service_by_month = defaultdict(Counter)       # service -> month -> n
    gov_by_service = defaultdict(Counter)         # gov -> service -> n
    status_by_gov = defaultdict(Counter)          # gov -> status
    status_by_service = defaultdict(Counter)      # service -> status
    age_bucket = Counter()
    duration_sum = 0
    duration_n = 0

    AR_DOW = ["الاثنين", "الثلاثاء", "الأربعاء", "الخميس", "الجمعة", "السبت", "الأحد"]

    for r in rows:
        status = r["status"] or "Unknown"
        by_status[status] += 1
        by_channel[r["booking_channel"] or "unknown"] += 1
        by_language[r["preferred_language"] or "unknown"] += 1
        by_referral[r["referral_source"] or "unknown"] += 1
        by_fees[r["fees"] or "unknown"] += 1
        by_gender[r["gender"] or "Unknown"] += 1

        svc = services.get(r["service_id"], f"#{r['service_id']}")
        by_service[svc] += 1

        gov = detect_governorate(r["address"])
        by_gov[gov] += 1
        gov_by_service[gov][svc] += 1
        status_by_gov[gov][status] += 1
        status_by_service[svc][status] += 1

        if gov == "الدقهلية":
            markaz = detect_dakahlia_markaz(r["address"])
            by_markaz[markaz] += 1
            status_by_markaz[markaz][status] += 1

        ad: date | None = r["appointment_date"]
        if ad:
            key = f"{ad.year}-{ad.month:02d}"
            by_month[key] += 1
            service_by_month[svc][key] += 1
            by_dow[AR_DOW[ad.weekday()]] += 1

        ca: datetime | None = r["created_at"]
        if ca:
            by_created_month[f"{ca.year}-{ca.month:02d}"] += 1
            by_hour_created[ca.hour] += 1

        d = r["booking_duration_seconds"]
        if d and d > 0:
            duration_sum += d
            duration_n += 1

        age = r["age"]
        if age is not None and 0 < age < 120:
            if   age < 10:  age_bucket["0-9"] += 1
            elif age < 20:  age_bucket["10-19"] += 1
            elif age < 30:  age_bucket["20-29"] += 1
            elif age < 40:  age_bucket["30-39"] += 1
            elif age < 50:  age_bucket["40-49"] += 1
            elif age < 60:  age_bucket["50-59"] += 1
            elif age < 70:  age_bucket["60-69"] += 1
            else:           age_bucket["70+"] += 1

    # ── sorted months axis (union of appointment + created)
    months = sorted(set(by_month) | set(by_created_month))

    # ── heatmap: top 10 services × months
    top_services = [s for s, _ in by_service.most_common(10)]
    heatmap = {
        "services": top_services,
        "months": months,
        "matrix": [
            [service_by_month[s].get(m, 0) for m in months]
            for s in top_services
        ],
    }

    # ── no-show rate per governorate (min 20 bookings)
    gov_noshow = []
    for g, sc in status_by_gov.items():
        tot = sum(sc.values())
        if tot >= 20:
            gov_noshow.append({
                "governorate": g,
                "total": tot,
                "no_show": sc.get("No-Show", 0),
                "no_show_pct": round(sc.get("No-Show", 0) * 100 / tot, 1),
                "completion_pct": round(sc.get("Completed", 0) * 100 / tot, 1),
            })
    gov_noshow.sort(key=lambda x: -x["no_show_pct"])

    # ── no-show rate per Dakahlia markaz (min 20)
    markaz_noshow = []
    for m, sc in status_by_markaz.items():
        tot = sum(sc.values())
        if tot >= 20:
            markaz_noshow.append({
                "markaz": m,
                "total": tot,
                "no_show": sc.get("No-Show", 0),
                "no_show_pct": round(sc.get("No-Show", 0) * 100 / tot, 1),
                "completion_pct": round(sc.get("Completed", 0) * 100 / tot, 1),
            })
    markaz_noshow.sort(key=lambda x: -x["no_show_pct"])

    # ── no-show rate per service (min 20)
    svc_noshow = []
    for s, sc in status_by_service.items():
        tot = sum(sc.values())
        if tot >= 20:
            svc_noshow.append({
                "service": s,
                "total": tot,
                "no_show": sc.get("No-Show", 0),
                "no_show_pct": round(sc.get("No-Show", 0) * 100 / tot, 1),
                "completion_pct": round(sc.get("Completed", 0) * 100 / tot, 1),
            })
    svc_noshow.sort(key=lambda x: -x["no_show_pct"])

    # ── completion rate KPI (only on non-future bookings)
    terminal = {"Completed", "No-Show", "Cancelled"}
    n_terminal = sum(by_status[s] for s in terminal if s in by_status)
    completion_rate = (
        round(by_status.get("Completed", 0) * 100 / n_terminal, 1)
        if n_terminal else 0.0
    )

    # ── patient counts (unique)
    cur.execute("SELECT COUNT(*) AS c FROM booking_system_patients_records")
    n_patients = cur.fetchone()["c"]

    data = {
        "generated_at": datetime.utcnow().isoformat(timespec="seconds") + "Z",
        "source": "booking_system_bookings + booking_system_patients_records",
        "kpis": {
            "total_bookings": total,
            "total_patients": n_patients,
            "total_services": len(services),
            "completion_rate_pct": completion_rate,
            "no_show_rate_pct": (
                round(by_status.get("No-Show", 0) * 100 / n_terminal, 1)
                if n_terminal else 0.0
            ),
            "avg_booking_duration_sec": (
                round(duration_sum / duration_n, 1) if duration_n else None
            ),
            "date_range": {
                "first_appointment": min(
                    (r["appointment_date"] for r in rows if r["appointment_date"]),
                    default=None,
                ).isoformat() if rows else None,
                "last_appointment": max(
                    (r["appointment_date"] for r in rows if r["appointment_date"]),
                    default=None,
                ).isoformat() if rows else None,
            },
        },
        "by_month":          sorted(by_month.items()),
        "by_created_month":  sorted(by_created_month.items()),
        "by_status":         by_status.most_common(),
        "by_channel":        by_channel.most_common(),
        "by_language":       by_language.most_common(),
        "by_referral":       by_referral.most_common(),
        "by_fees":           by_fees.most_common(),
        "by_gender":         by_gender.most_common(),
        "by_service":        by_service.most_common(),
        "by_governorate":    by_gov.most_common(),
        "by_dakahlia_markaz": by_markaz.most_common(),
        "by_day_of_week": [
            (d, by_dow.get(d, 0))
            for d in ["السبت", "الأحد", "الاثنين", "الثلاثاء",
                      "الأربعاء", "الخميس", "الجمعة"]
        ],
        "by_hour_created":   sorted(by_hour_created.items()),
        "by_age_bucket": [
            (b, age_bucket.get(b, 0))
            for b in ["0-9", "10-19", "20-29", "30-39",
                      "40-49", "50-59", "60-69", "70+"]
        ],
        "heatmap_service_month": heatmap,
        "no_show_by_governorate": gov_noshow,
        "no_show_by_markaz":      markaz_noshow,
        "no_show_by_service":     svc_noshow,
    }

    cur.close()
    conn.close()
    return data


if __name__ == "__main__":
    payload = fetch()
    OUT.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    k = payload["kpis"]
    print(f"\n✓ Wrote {OUT} ({OUT.stat().st_size/1024:.1f} KB)")
    print(f"  bookings = {k['total_bookings']}, patients = {k['total_patients']}, "
          f"services = {k['total_services']}")
    print(f"  completion = {k['completion_rate_pct']}% | "
          f"no-show = {k['no_show_rate_pct']}%")
    print(f"  top governorates: {payload['by_governorate'][:5]}")

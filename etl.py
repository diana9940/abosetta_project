#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
أبو ستة — ETL v2  (JSON متداخل  →  تنضيف  →  Star Schema في SQLite)

التشغيل بضغطة واحدة:
    python etl.py                      # يقرأ backup.json ويبني abosetta_dw.db
    python etl.py --input x.json       # ملف مختلف
    python etl.py --selftest           # يتأكد إن بوابة الجودة بترفض الداتا المكسورة

المتطلبات: pandas فقط (sqlite3 و zoneinfo جاهزين مع بايثون).
"""
import argparse, copy, datetime, json, os, re, sqlite3, sys, time
from zoneinfo import ZoneInfo
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ETL_VERSION = "2.0"
CAIRO = ZoneInfo("Africa/Cairo")

# ======================= إعدادات (غيّرها هنا بس) =======================
GENERIC_PARTIES = ["مروان حاتم السيوفي"]
ABDO_KEYWORD = "عبده"           # فواتير ملاحظاتها فيها الكلمة دي = قناة abdo_shop
# حدود RFM (افتراضات لازم تتأكد مع صاحب المحل)
R_DAYS = (7, 21)                 # <=7 يوم: 3 | <=21: 2 | غير كده: 1
F_CUTS = (2, 4)                  # 1 فاتورة: 1 | 2-3: 2 | 4+: 3
M_CUTS = (10_000, 50_000)        # < 10k: 1 | < 50k: 2 | غير كده: 3
AGING_BUCKETS = [(14, "0-14"), (30, "15-30"), (60, "31-60")]   # وبعدها 60+

# ======================= قواعد التنضيف =======================
PACK_WORDS = {"كيس", "توب"}
HALF_WORDS = {"نص"}
COLOR_SIZE = {"فضي", "دهبي", "ابيض", "اسود", "الوان", "صغير", "كبير"}
SIZE_WORDS = {"سم", "متر", "مقاس", "عدد"}
NON_PRODUCT = {"مم", "الاجمالي", "فرق حساب"}
TYPO_MAP = {"جلون": "جالون", "سلسه": "سلسله", "سلاسل": "سلسله", "جلتين": "جيلاتين",
            "علب": "علبه", "مرايا": "مرايه", "ججبير": "جبير", "جببير": "جبير", "فريو": "فرو",
            "استيك": "استك", "شراشيبي": "شراشيب", "اكريلك": "اكرلك", "اكريليك": "اكرلك"}
PARTY_PRE = r'^(شركة|مركز|مجموعة|مؤسسة)\s+'
PARTY_SUF = r'\s+(للاستيراد والتجارة|للواردات التجارية|للاستيراد والتوزيع|للتجارة الدولية)$'


def core_name(n):
    return re.sub(PARTY_SUF, '', re.sub(PARTY_PRE, '', str(n).strip()))


def normalize_ar(s):
    s = str(s).strip()
    s = re.sub(r'[\u064B-\u0652\u0640]', '', s)
    s = re.sub(r'[أإآ]', 'ا', s)
    s = s.replace('ى', 'ي').replace('ة', 'ه')
    s = re.sub(r'(?<=\D)(?=\d)|(?<=\d)(?=\D)', ' ', s)
    return re.sub(r'\s+', ' ', s).strip().lower()


def split_size(s):
    toks = s.split()
    base = [t for t in toks if not re.fullmatch(r'\d+(\.\d+)?', t) and t not in SIZE_WORDS]
    size = [t for t in toks if re.fullmatch(r'\d+(\.\d+)?', t)]
    return " ".join(base), " ".join(size)


def get_family(base):
    toks = base.split()
    if not toks:
        return "", ""
    pack = ""
    if toks[0] in PACK_WORDS and len(toks) > 1:
        pack, toks = toks[0], toks[1:]
        while len(toks) > 1 and toks[0] in (COLOR_SIZE | HALF_WORDS):
            toks = toks[1:]
    elif toks[0] in HALF_WORDS and len(toks) > 1:
        pack, toks = toks[0], toks[1:]
    return TYPO_MAP.get(toks[0], toks[0]), pack


def add_families(df, name_col="name"):
    df["base_name"] = df[name_col].map(normalize_ar).map(lambda s: split_size(s)[0])
    fam = df["base_name"].map(get_family)
    df["item_family"] = fam.map(lambda x: x[0])
    df["pack_word"] = fam.map(lambda x: x[1])
    return df


def to_cairo_date(series):
    """نص تاريخ/وقت (UTC) → تاريخ بتوقيت القاهرة (بدون وقت)."""
    return (pd.to_datetime(series, utc=True, format="ISO8601").dt.tz_convert(CAIRO)
            .dt.tz_localize(None).dt.normalize())


def date_key(series):
    return pd.to_datetime(series).dt.strftime("%Y%m%d").astype(int)


# ======================= E: Extract =======================
def extract(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)["stores"]


# ======================= T1: تنضيف المبيعات =======================
def clean_sales(stores):
    raw = stores["invoices"]
    inv = pd.DataFrame(raw)
    inv["branchId"] = inv["branchId"].fillna("")
    inv["date_d"] = pd.to_datetime(inv["date"])
    inv["created_ts"] = pd.to_datetime(inv["createdAt"]).dt.tz_localize(None)
    inv["lag_days"] = (inv["created_ts"].dt.normalize() - inv["date_d"]).dt.days
    inv["party_group"] = inv["customerName"].map(core_name)
    inv["is_cancelled"] = inv["status"].eq("cancelled")
    inv["n_items"] = inv["id"].map({i["id"]: len(i["items"]) for i in raw}).fillna(0).astype(int)

    inv["date_flag"] = "OK"
    inv.loc[inv["lag_days"] < 0, "date_flag"] = "FUTURE_DATE"
    inv.loc[inv["lag_days"] > 30, "date_flag"] = "LATE_ENTRY_30D"

    inv["sales_channel"] = "wholesale"
    inv.loc[inv["customerName"].isin(GENERIC_PARTIES), "sales_channel"] = "walk_in"
    inv.loc[inv["notes"].fillna("").str.contains(ABDO_KEYWORD), "sales_channel"] = "abdo_shop"

    # --- التكرار: نفس الطرف + نفس المبلغ + نفس اليوم ---
    key = ["accountPartyId", "total", "date"]
    inv["possible_duplicate"] = inv.groupby(key)["id"].transform("count") > 1
    sig = lambda its: tuple(sorted((i["name"].strip(), i["qty"], i["unitPrice"]) for i in its))
    inv["items_sig"] = inv["id"].map({i["id"]: sig(i["items"]) for i in raw})
    inv["dup_verdict"] = None
    for _, g in inv[inv["possible_duplicate"]].groupby(key):
        gap = (g["created_ts"].max() - g["created_ts"].min()).total_seconds() / 60
        same = g["items_sig"].nunique() == 1 and len(g["items_sig"].iloc[0]) > 0
        inv.loc[g.index, "dup_verdict"] = "LIKELY_DUPLICATE" if (same and gap <= 5) else "COINCIDENCE"

    # [جديد v2] أول نسخة سارية بتتحسب، والنسخ الزيادة بتتعلّم is_dup_extra (مش بتتحذف)
    inv["is_dup_extra"] = False
    likely = inv[(inv["dup_verdict"] == "LIKELY_DUPLICATE") & (~inv["is_cancelled"])]
    for _, g in likely.groupby(key):
        if len(g) > 1:
            inv.loc[g.sort_values("created_ts").index[1:], "is_dup_extra"] = True

    items = pd.json_normalize(raw, record_path="items", meta=["id"], meta_prefix="inv_")
    items = add_families(items)
    items["name_flag"] = None
    items.loc[items["base_name"].isin(NON_PRODUCT), "name_flag"] = "NON_PRODUCT"
    items["is_leftover"] = items["base_name"].str.split().str[0].eq("كسر")
    items["line_no"] = items.groupby("inv_id").cumcount() + 1
    items["line_id"] = items["inv_id"] + "-" + items["line_no"].astype(str)
    return inv, items


# ======================= T2: تنضيف المشتريات =======================
def clean_purchases(stores):
    sp = pd.DataFrame(stores["supplierPurchases"])
    sp["branchId"] = sp["branchId"].fillna("")
    sp["is_cancelled"] = sp.get("cancelledAt", pd.Series(index=sp.index, dtype=object)).notna()
    pi = pd.json_normalize(stores["supplierPurchases"], record_path="items",
                           meta=["id", "number"], meta_prefix="po_")
    pi["is_cancelled"] = pi["po_id"].map(sp.set_index("id")["is_cancelled"])
    pi = add_families(pi)
    pi["line_no"] = pi.groupby("po_id").cumcount() + 1
    pi["po_line_id"] = pi["po_id"] + "-" + pi["line_no"].astype(str)
    return sp, pi


# ======================= T3: المدفوعات والـ ledger [جديد v2] =======================
def clean_cash(stores, inv, sp):
    rec = pd.DataFrame([{"payment_id": p["id"], "receipt_number": p.get("receiptNumber"), "inv_id": i["id"],
                         "paid_at": p["date"], "method": p.get("method"), "amount": p["amount"],
                         "recorded_by": p.get("recordedBy"), "notes": p.get("notes")}
                        for i in stores["invoices"] for p in i["payments"]])
    rec["paid_date"] = to_cairo_date(rec["paid_at"])

    spay = pd.DataFrame([{"payment_id": p["id"], "receipt_number": p.get("receiptNumber"), "po_id": x["id"],
                          "paid_at": p["date"], "method": p.get("method"), "amount": p["amount"],
                          "notes": p.get("notes")}
                         for x in stores["supplierPurchases"] for p in x["payments"]])
    spay["paid_date"] = to_cairo_date(spay["paid_at"])

    led = pd.DataFrame(stores["ledger"])
    for c in ["partyName", "partyType", "kind", "source", "method", "treasuryEffect", "notes"]:
        if c not in led:
            led[c] = None
    led["ledger_date"] = to_cairo_date(led["date"])
    led["party_group"] = led["partyName"].map(core_name)
    return rec, spay, led


# ======================= T4: نموذج النجمة =======================
def build_model(stores, inv, items, sp, pi, rec, spay, led):
    # --- meta: تاريخ "النهارده" بتاع الداتا وبداية التسجيل الفعلي ---
    last_sale = inv.loc[~inv["is_cancelled"], "date_d"].max()
    as_of = (last_sale + pd.Timedelta(days=1)).normalize()        # مرجع موحد للـ Recency والـ Aging
    live_start = inv["created_ts"].min().normalize()              # أول يوم اتسجل فيه على السيستم
    meta = pd.DataFrame([{"as_of_date": as_of.strftime("%Y-%m-%d"),
                          "sales_live_start": live_start.strftime("%Y-%m-%d"),
                          "etl_version": ETL_VERSION,
                          "built_at": datetime.datetime.now().isoformat(timespec="seconds")}])

    # --- الأبعاد ---
    all_dates = pd.concat([inv["date_d"], pd.to_datetime(sp["date"]), rec["paid_date"],
                           spay["paid_date"], led["ledger_date"]])
    dim_date = pd.DataFrame({"date": pd.date_range(all_dates.min(), all_dates.max())})
    dim_date["date_key"] = dim_date["date"].dt.strftime("%Y%m%d").astype(int)
    dim_date["year"] = dim_date["date"].dt.year
    dim_date["quarter"] = dim_date["date"].dt.quarter
    dim_date["month"] = dim_date["date"].dt.month
    dim_date["month_name"] = dim_date["date"].dt.strftime("%B")
    dim_date["day"] = dim_date["date"].dt.day
    dim_date["weekday"] = dim_date["date"].dt.day_name()
    # [جديد] قبل أول تسجيل فعلي = إدخال بأثر رجعي (مش بيعكس الحركة الحقيقية)
    dim_date["period_flag"] = (dim_date["date"] >= live_start).map({True: "LIVE", False: "BACKFILL"})
    dim_date["date"] = dim_date["date"].dt.strftime("%Y-%m-%d")

    br = pd.DataFrame(stores["branches"])[["id", "name"]].rename(columns={"id": "branch_id", "name": "store_name"})
    dim_store = pd.concat([pd.DataFrame([{"branch_id": "", "store_name": "غير محدد"}]), br], ignore_index=True)
    dim_store["store_key"] = range(len(dim_store))

    dim_customer = (inv.groupby("accountPartyId")
                    .agg(party_name=("customerName", "first"), party_group=("party_group", "first"),
                         party_type=("accountPartyType", "first")).reset_index()
                    .rename(columns={"accountPartyId": "party_id"}))
    dim_customer["is_generic_party"] = dim_customer["party_name"].isin(GENERIC_PARTIES)
    # [جديد] الدمج بالاسم افتراض: نعرضه بوضوح بدل ما نخبيه
    dim_customer["group_size"] = dim_customer.groupby("party_group")["party_id"].transform("count")
    dim_customer["group_is_merged"] = dim_customer["group_size"] > 1
    dim_customer["customer_key"] = range(1, len(dim_customer) + 1)

    fam_s, fam_p = set(items["item_family"]) - {""}, set(pi["item_family"]) - {""}
    dim_product = pd.DataFrame({"item_family": sorted(fam_s | fam_p)})
    dim_product["in_sales"] = dim_product["item_family"].isin(fam_s)
    dim_product["in_purchases"] = dim_product["item_family"].isin(fam_p)
    dim_product["product_key"] = range(1, len(dim_product) + 1)
    dim_product = pd.concat([pd.DataFrame([{"item_family": "غير محدد", "in_sales": False,
                                            "in_purchases": False, "product_key": 0}]), dim_product],
                            ignore_index=True)
    pkey = dim_product.set_index("item_family")["product_key"]

    sup = pd.DataFrame(stores["suppliers"])
    dim_supplier = (sup[sup["type"] == "supplier"][["id", "name"]]
                    .rename(columns={"id": "supplier_id", "name": "supplier_name"}).reset_index(drop=True))
    dim_supplier["supplier_key"] = range(1, len(dim_supplier) + 1)

    # --- هيدر الفاتورة (مفاتيح) ---
    h = inv.copy()
    h["date_key"] = h["date_d"].dt.strftime("%Y%m%d").astype(int)
    h = h.merge(dim_customer[["party_id", "customer_key"]], left_on="accountPartyId", right_on="party_id", how="left")
    h = h.merge(dim_store[["branch_id", "store_key"]], left_on="branchId", right_on="branch_id", how="left")
    paid_by_inv = rec.groupby("inv_id")["amount"].sum()
    h["paid"] = h["id"].map(paid_by_inv).fillna(0.0)

    # --- fact_invoice [جديد]: صف لكل فاتورة (للديون والـ AOV بدون DISTINCT) ---
    fact_invoice = h[["id", "number", "date_key", "customer_key", "store_key", "sales_channel", "is_cancelled",
                      "is_dup_extra", "dup_verdict", "date_flag", "total", "paid"]].rename(
        columns={"id": "inv_id", "number": "inv_number"})
    fact_invoice["due"] = fact_invoice["total"] - fact_invoice["paid"]

    # --- fact_sales: صف لكل بند ---
    head = h[["id", "number", "date_key", "customer_key", "store_key", "subtotal", "discount",
              "is_cancelled", "is_dup_extra", "sales_channel", "dup_verdict", "date_flag"]]
    lines = items.merge(head, left_on="inv_id", right_on="id", how="left")
    lines["line_type"] = "item"
    lines["inv_number"] = lines["number"]
    lines["gross_amount"] = lines["lineTotal"]
    lines["allocated_discount"] = (lines["discount"] * lines["lineTotal"] / lines["subtotal"]).where(lines["subtotal"] > 0, 0)
    lines["net_amount"] = lines["gross_amount"] - lines["allocated_discount"]
    lines["product_key"] = lines["item_family"].map(pkey)
    lines.loc[lines["name_flag"].eq("NON_PRODUCT") | lines["product_key"].isna(), "product_key"] = 0
    lines = lines.rename(columns={"unitPrice": "unit_price"})

    noi = h[~h["id"].isin(items["inv_id"])]
    syn = pd.DataFrame({
        "line_id": noi["id"] + "-0", "inv_id": noi["id"], "inv_number": noi["number"], "line_type": "invoice_total",
        "date_key": noi["date_key"], "customer_key": noi["customer_key"], "product_key": 0,
        "store_key": noi["store_key"], "gross_amount": noi["subtotal"], "allocated_discount": noi["discount"],
        "net_amount": noi["subtotal"] - noi["discount"], "is_cancelled": noi["is_cancelled"],
        "is_dup_extra": noi["is_dup_extra"], "sales_channel": noi["sales_channel"], "name_flag": None,
        "is_leftover": False, "dup_verdict": noi["dup_verdict"], "date_flag": noi["date_flag"]})
    cols = ["line_id", "inv_id", "inv_number", "line_type", "date_key", "customer_key", "product_key", "store_key",
            "qty", "unit_price", "gross_amount", "allocated_discount", "net_amount", "is_cancelled", "is_dup_extra",
            "sales_channel", "name_flag", "is_leftover", "dup_verdict", "date_flag"]
    fact_sales = pd.concat([lines[cols], syn.reindex(columns=cols)], ignore_index=True)

    # --- fact_purchases ---
    ph = sp[["id", "date", "supplierId", "branchId"]].copy()
    ph["date_key"] = date_key(ph["date"])
    ph = ph.merge(dim_supplier[["supplier_id", "supplier_key"]], left_on="supplierId", right_on="supplier_id", how="left")
    ph = ph.merge(dim_store[["branch_id", "store_key"]], left_on="branchId", right_on="branch_id", how="left")
    fp = pi.merge(ph[["id", "date_key", "supplier_key", "store_key"]], left_on="po_id", right_on="id", how="left")
    fp["product_key"] = fp["item_family"].map(pkey).fillna(0)
    fact_purchases = fp.rename(columns={"unitCost": "unit_cost", "lineTotal": "line_total"})[
        ["po_line_id", "po_id", "po_number", "date_key", "supplier_key", "product_key", "store_key",
         "qty", "unit_cost", "line_total", "is_cancelled"]]

    # --- fact_receipts [جديد]: تحصيلات من العملاء ---
    r = rec.merge(h[["id", "number", "customer_key", "store_key", "is_cancelled"]],
                  left_on="inv_id", right_on="id", how="left")
    fact_receipts = pd.DataFrame({
        "payment_id": r["payment_id"], "receipt_number": r["receipt_number"], "inv_id": r["inv_id"],
        "inv_number": r["number"], "date_key": date_key(r["paid_date"]), "customer_key": r["customer_key"],
        "store_key": r["store_key"], "method": r["method"], "amount": r["amount"],
        "invoice_is_cancelled": r["is_cancelled"], "recorded_by": r["recorded_by"]})

    # --- fact_supplier_payments [جديد] ---
    s = spay.merge(ph[["id", "supplier_key"]], left_on="po_id", right_on="id", how="left")
    s = s.merge(sp[["id", "number", "is_cancelled"]], left_on="po_id", right_on="id", how="left", suffixes=("", "_po"))
    fact_supplier_payments = pd.DataFrame({
        "payment_id": s["payment_id"], "receipt_number": s["receipt_number"], "po_id": s["po_id"],
        "po_number": s["number"], "date_key": date_key(s["paid_date"]), "supplier_key": s["supplier_key"],
        "method": s["method"], "amount": s["amount"], "po_is_cancelled": s["is_cancelled"]})

    # --- fact_ledger [جديد]: الأرصدة المرحّلة والتسويات (الإشارة: موجب/سالب زي المصدر بالظبط) ---
    fact_ledger = pd.DataFrame({
        "ledger_id": led["id"], "date_key": date_key(led["ledger_date"]), "party_id": led["partyId"],
        "party_name": led["partyName"], "party_group": led["party_group"], "party_type": led["partyType"],
        "kind": led["kind"], "source": led["source"], "amount": led["amount"], "method": led["method"],
        "treasury_effect": led["treasuryEffect"], "notes": led["notes"]})

    for df, ks in ((fact_sales, ["date_key", "customer_key", "product_key", "store_key"]),
                   (fact_invoice, ["date_key", "customer_key", "store_key"]),
                   (fact_purchases, ["date_key", "supplier_key", "product_key", "store_key"]),
                   (fact_receipts, ["date_key", "customer_key", "store_key"]),
                   (fact_supplier_payments, ["date_key", "supplier_key"]),
                   (fact_ledger, ["date_key"])):
        for k in ks:
            df[k] = df[k].astype("Int64")

    t = {"meta": meta, "dim_date": dim_date, "dim_store": dim_store, "dim_customer": dim_customer,
         "dim_product": dim_product, "dim_supplier": dim_supplier, "fact_sales": fact_sales,
         "fact_invoice": fact_invoice, "fact_purchases": fact_purchases, "fact_receipts": fact_receipts,
         "fact_supplier_payments": fact_supplier_payments, "fact_ledger": fact_ledger}
    t["mart_rfm"] = build_rfm(t, as_of)
    t["mart_daily_sales"] = build_daily(t, live_start, last_sale)
    return t


# ======================= Marts (جاهزة للتحليل) =======================
def _score(v, cuts, reverse=False):
    lo, hi = cuts
    s = 1 if v < lo else (2 if v < hi else 3)
    return 4 - s if reverse else s


def build_rfm(t, as_of):
    """RFM بحدود ثابتة (مش qcut): التعادل ما بيتوزعش عشوائي، والمرجع واحد لكل الأطراف."""
    f = (t["fact_invoice"].query("is_cancelled == False and is_dup_extra == False and sales_channel != 'abdo_shop'")
         .merge(t["dim_customer"], on="customer_key")
         .merge(t["dim_date"][["date_key", "date"]], on="date_key"))
    f = f[(~f["is_generic_party"]) & f["party_type"].isin(["importer", "customer"])]
    g = (f.groupby(["party_group", "party_type"])
         .agg(parties_in_group=("party_id", "nunique"), invoices=("inv_id", "nunique"),
              active_days=("date", "nunique"), monetary=("total", "sum"), last_purchase=("date", "max"))
         .reset_index())
    g["recency_days"] = (as_of - pd.to_datetime(g["last_purchase"])).dt.days
    g["R"] = g["recency_days"].map(lambda d: 3 if d <= R_DAYS[0] else (2 if d <= R_DAYS[1] else 1))
    g["F"] = g["invoices"].map(lambda n: _score(n, F_CUTS))
    g["M"] = g["monetary"].map(lambda m: _score(m, M_CUTS))

    def seg(r):
        if r.F == 1:
            return "One-time"
        if r.R == 1:
            return "At risk"
        if r.F == 3 and r.M >= 2:
            return "Champions"
        if r.F >= 2 and r.M >= 2:
            return "Loyal"
        return "Occasional"
    g["segment"] = g.apply(seg, axis=1)
    g["group_is_merged"] = g["parties_in_group"] > 1
    g["monetary"] = g["monetary"].round(2)
    return g.sort_values("monetary", ascending=False).reset_index(drop=True)


def build_daily(t, live_start, last_sale):
    """جدول يومي من أول تسجيل فعلي، بأيام الصفر كمان (مهم للـ Forecast). القناتين منفصلتين."""
    f = (t["fact_invoice"].query("is_cancelled == False and is_dup_extra == False")
         .merge(t["dim_date"][["date_key", "date"]], on="date_key"))
    own = f[f["sales_channel"] != "abdo_shop"].groupby("date").agg(invoices_own=("inv_id", "count"),
                                                                    net_sales_own=("total", "sum"))
    abd = f[f["sales_channel"] == "abdo_shop"].groupby("date").agg(invoices_abdo=("inv_id", "count"),
                                                                    net_sales_abdo=("total", "sum"))
    rc = (t["fact_receipts"].query("invoice_is_cancelled == False")
          .merge(t["dim_date"][["date_key", "date"]], on="date_key").groupby("date")["amount"].sum().rename("receipts"))
    d = pd.DataFrame({"date": pd.date_range(live_start, last_sale).strftime("%Y-%m-%d")}).set_index("date")
    d = d.join(own).join(abd).join(rc).fillna(0).reset_index()
    d["weekday"] = pd.to_datetime(d["date"]).dt.day_name()
    d["is_zero_day"] = (d["invoices_own"] + d["invoices_abdo"]) == 0
    for c in ["invoices_own", "invoices_abdo"]:
        d[c] = d[c].astype(int)
    return d.round(2)


# ======================= بوابة الجودة (تقارن بالمصدر مباشرة) =======================
def quality_gate(stores, t):
    raw_inv, raw_po = stores["invoices"], stores["supplierPurchases"]
    fs, fi, fp = t["fact_sales"], t["fact_invoice"], t["fact_purchases"]
    src_valid = sum(i["total"] for i in raw_inv if i.get("status") != "cancelled")
    src_canc = sum(i["total"] for i in raw_inv if i.get("status") == "cancelled")
    src_po = sum(p["total"] for p in raw_po if not p.get("cancelledAt"))
    src_rec = sum(p["amount"] for i in raw_inv for p in i["payments"])
    src_spay = sum(p["amount"] for x in raw_po for p in x["payments"])
    src_led = sum(l["amount"] for l in stores["ledger"])
    n_lines = sum(len(i["items"]) for i in raw_inv)
    n_noitems = sum(1 for i in raw_inv if not i["items"])
    close = lambda a, b: abs(float(a) - float(b)) < 0.01
    valid_s = fs[~fs["is_cancelled"]]
    extras = fi[fi["is_dup_extra"]]
    return [
        ("صافي المبيعات السارية = المصدر", close(valid_s["net_amount"].sum(), src_valid)),
        ("صافي الملغي = المصدر", close(fs.loc[fs["is_cancelled"], "net_amount"].sum(), src_canc)),
        ("عدد صفوف المبيعات = بنود + فواتير بلا بنود", len(fs) == n_lines + n_noitems),
        ("عدد الفواتير في الـ Fact = المصدر", fs["inv_id"].nunique() == len(raw_inv) == len(fi)),
        ("إجمالي الهيدر (fact_invoice) = مجموع البنود", close(fi.loc[~fi["is_cancelled"], "total"].sum(), valid_s["net_amount"].sum())),
        ("المشتريات السارية = المصدر", close(fp.loc[~fp["is_cancelled"], "line_total"].sum(), src_po)),
        ("التحصيلات = المصدر", close(t["fact_receipts"]["amount"].sum(), src_rec)),
        ("المدفوع في fact_invoice = التحصيلات", close(fi["paid"].sum(), src_rec)),
        ("مدفوعات الموردين = المصدر", close(t["fact_supplier_payments"]["amount"].sum(), src_spay)),
        ("الـ ledger (عدد وصافي) = المصدر", len(t["fact_ledger"]) == len(stores["ledger"]) and close(t["fact_ledger"]["amount"].sum(), src_led)),
        ("نسخ التكرار الزيادة: سارية ومعلّمة LIKELY_DUPLICATE بس", bool((~extras["is_cancelled"]).all() and (extras["dup_verdict"] == "LIKELY_DUPLICATE").all())),
        ("لا مفاتيح ناقصة في المبيعات والفواتير والتحصيلات",
         fs[["date_key", "customer_key", "product_key", "store_key"]].isna().sum().sum() == 0
         and fi[["date_key", "customer_key", "store_key"]].isna().sum().sum() == 0
         and t["fact_receipts"][["date_key", "customer_key"]].isna().sum().sum() == 0),
        ("لا مفاتيح ناقصة في المشتريات ومدفوعات الموردين",
         fp[["date_key", "supplier_key", "product_key", "store_key"]].isna().sum().sum() == 0
         and t["fact_supplier_payments"][["date_key", "supplier_key"]].isna().sum().sum() == 0),
        ("المفاتيح الأساسية فريدة", fs["line_id"].is_unique and fp["po_line_id"].is_unique
         and fi["inv_id"].is_unique and t["fact_receipts"]["payment_id"].is_unique and t["fact_ledger"]["ledger_id"].is_unique),
    ]


# ======================= L: Load =======================
DDL = """
CREATE TABLE meta (as_of_date TEXT, sales_live_start TEXT, etl_version TEXT, built_at TEXT);
CREATE TABLE dim_date (date_key INTEGER PRIMARY KEY, date TEXT, year INTEGER, quarter INTEGER, month INTEGER,
    month_name TEXT, day INTEGER, weekday TEXT, period_flag TEXT);
CREATE TABLE dim_store (store_key INTEGER PRIMARY KEY, branch_id TEXT, store_name TEXT);
CREATE TABLE dim_customer (customer_key INTEGER PRIMARY KEY, party_id TEXT, party_name TEXT, party_group TEXT,
    party_type TEXT, is_generic_party INTEGER, group_size INTEGER, group_is_merged INTEGER);
CREATE TABLE dim_product (product_key INTEGER PRIMARY KEY, item_family TEXT, in_sales INTEGER, in_purchases INTEGER);
CREATE TABLE dim_supplier (supplier_key INTEGER PRIMARY KEY, supplier_id TEXT, supplier_name TEXT);
CREATE TABLE fact_sales (
    line_id TEXT PRIMARY KEY, inv_id TEXT, inv_number TEXT, line_type TEXT,
    date_key INTEGER REFERENCES dim_date(date_key), customer_key INTEGER REFERENCES dim_customer(customer_key),
    product_key INTEGER REFERENCES dim_product(product_key), store_key INTEGER REFERENCES dim_store(store_key),
    qty REAL, unit_price REAL, gross_amount REAL, allocated_discount REAL, net_amount REAL,
    is_cancelled INTEGER, is_dup_extra INTEGER, sales_channel TEXT, name_flag TEXT, is_leftover INTEGER,
    dup_verdict TEXT, date_flag TEXT);
CREATE TABLE fact_invoice (
    inv_id TEXT PRIMARY KEY, inv_number TEXT, date_key INTEGER REFERENCES dim_date(date_key),
    customer_key INTEGER REFERENCES dim_customer(customer_key), store_key INTEGER REFERENCES dim_store(store_key),
    sales_channel TEXT, is_cancelled INTEGER, is_dup_extra INTEGER, dup_verdict TEXT, date_flag TEXT,
    total REAL, paid REAL, due REAL);
CREATE TABLE fact_purchases (
    po_line_id TEXT PRIMARY KEY, po_id TEXT, po_number TEXT,
    date_key INTEGER REFERENCES dim_date(date_key), supplier_key INTEGER REFERENCES dim_supplier(supplier_key),
    product_key INTEGER REFERENCES dim_product(product_key), store_key INTEGER REFERENCES dim_store(store_key),
    qty REAL, unit_cost REAL, line_total REAL, is_cancelled INTEGER);
CREATE TABLE fact_receipts (
    payment_id TEXT PRIMARY KEY, receipt_number TEXT, inv_id TEXT REFERENCES fact_invoice(inv_id), inv_number TEXT,
    date_key INTEGER REFERENCES dim_date(date_key), customer_key INTEGER REFERENCES dim_customer(customer_key),
    store_key INTEGER REFERENCES dim_store(store_key), method TEXT, amount REAL,
    invoice_is_cancelled INTEGER, recorded_by TEXT);
CREATE TABLE fact_supplier_payments (
    payment_id TEXT PRIMARY KEY, receipt_number TEXT, po_id TEXT, po_number TEXT,
    date_key INTEGER REFERENCES dim_date(date_key), supplier_key INTEGER REFERENCES dim_supplier(supplier_key),
    method TEXT, amount REAL, po_is_cancelled INTEGER);
CREATE TABLE fact_ledger (
    ledger_id TEXT PRIMARY KEY, date_key INTEGER REFERENCES dim_date(date_key), party_id TEXT, party_name TEXT,
    party_group TEXT, party_type TEXT, kind TEXT, source TEXT, amount REAL, method TEXT, treasury_effect REAL, notes TEXT);
"""

VIEWS = """
-- الأساس: بدون ملغي وبدون نسخ التكرار الزيادة
CREATE VIEW v_invoice_core AS SELECT * FROM fact_invoice WHERE is_cancelled = 0 AND is_dup_extra = 0;
CREATE VIEW v_sales_core   AS SELECT * FROM fact_sales   WHERE is_cancelled = 0 AND is_dup_extra = 0;
-- "ملك المحل": بدون قناة محل عبده (لحد ما صاحب المحل يأكد إنها تخصه)
CREATE VIEW v_invoice_own AS SELECT * FROM v_invoice_core WHERE sales_channel <> 'abdo_shop';
CREATE VIEW v_sales_own   AS SELECT * FROM v_sales_core   WHERE sales_channel <> 'abdo_shop';

-- فواتير عليها متبقي + عمرها (من المرجع الموحد as_of_date)
CREATE VIEW v_receivables_invoices AS
SELECT i.inv_id, i.inv_number, c.party_group, c.party_name, c.party_type, i.sales_channel,
       d.date AS inv_date, i.total, i.paid, i.due,
       CAST(julianday(m.as_of_date) - julianday(d.date) AS INTEGER) AS age_days,
       CASE WHEN julianday(m.as_of_date) - julianday(d.date) <= 14 THEN '0-14'
            WHEN julianday(m.as_of_date) - julianday(d.date) <= 30 THEN '15-30'
            WHEN julianday(m.as_of_date) - julianday(d.date) <= 60 THEN '31-60' ELSE '60+' END AS aging_bucket
FROM v_invoice_core i
JOIN dim_customer c USING (customer_key) JOIN dim_date d USING (date_key) CROSS JOIN meta m
WHERE i.due > 0.5;

CREATE VIEW v_receivables_by_party AS
SELECT party_group, COUNT(*) AS open_invoices, ROUND(SUM(due), 2) AS total_due,
       ROUND(100.0 * SUM(due) / (SELECT SUM(due) FROM v_receivables_invoices), 1) AS pct_of_all_due,
       MAX(age_days) AS oldest_days
FROM v_receivables_invoices GROUP BY party_group ORDER BY total_due DESC;

-- أرصدة الـ ledger لكل طرف. القراءة (reading) افتراض: مستورد موجب = له عندنا، مورد سالب = علينا. اتأكد مع المحل.
CREATE VIEW v_party_ledger_balance AS
SELECT party_id, party_name, party_group, party_type, ROUND(SUM(amount), 2) AS net_amount,
       CASE WHEN party_type = 'importer' AND SUM(amount) > 0 THEN 'owed_to_us (assumed)'
            WHEN party_type = 'supplier' AND SUM(amount) < 0 THEN 'we_owe (assumed)'
            ELSE 'check_sign' END AS reading
FROM fact_ledger GROUP BY party_id, party_name, party_group, party_type;

-- تعرّض كل مجموعة عملاء: متبقي الفواتير + رصيد الـ ledger (افتراض الإشارة)
CREATE VIEW v_party_exposure AS
WITH inv AS (SELECT party_group, SUM(due) AS invoice_due, COUNT(*) AS open_invoices
             FROM v_receivables_invoices GROUP BY party_group),
     led AS (SELECT party_group, SUM(amount) AS ledger_net FROM fact_ledger WHERE party_type = 'importer' GROUP BY party_group),
     keys AS (SELECT party_group FROM inv UNION SELECT party_group FROM led)
SELECT k.party_group, ROUND(COALESCE(inv.invoice_due, 0), 2) AS invoice_due, COALESCE(inv.open_invoices, 0) AS open_invoices,
       ROUND(COALESCE(led.ledger_net, 0), 2) AS ledger_net_assumed_owed_to_us,
       ROUND(COALESCE(inv.invoice_due, 0) + COALESCE(led.ledger_net, 0), 2) AS total_exposure
FROM keys k LEFT JOIN inv USING (party_group) LEFT JOIN led USING (party_group)
ORDER BY total_exposure DESC;
"""

LOAD_ORDER = ["meta", "dim_date", "dim_store", "dim_customer", "dim_product", "dim_supplier", "fact_invoice",
              "fact_sales", "fact_purchases", "fact_receipts", "fact_supplier_payments", "fact_ledger"]
MARTS = ["mart_rfm", "mart_daily_sales"]


def load(t, db_path):
    tmp = db_path + ".tmp"
    if os.path.exists(tmp):
        os.remove(tmp)
    con = sqlite3.connect(tmp)
    con.execute("PRAGMA foreign_keys = ON")
    con.executescript(DDL)
    for name in LOAD_ORDER:
        t[name].to_sql(name, con, if_exists="append", index=False)
    for name in MARTS:
        t[name].to_sql(name, con, if_exists="replace", index=False)
    con.executescript(VIEWS)
    con.commit()
    violations = con.execute("PRAGMA foreign_key_check").fetchall()
    con.close()
    if violations:
        os.remove(tmp)
        raise RuntimeError(f"مخالفات علاقات: {violations[:3]}")
    os.replace(tmp, db_path)          # القاعدة الحقيقية بتتبدل بس لو كل حاجة نجحت


# ======================= المنسّق + سجل التشغيل =======================
def _write_log(row, log_path):
    new = pd.DataFrame([row])
    if os.path.exists(log_path):
        old_cols = list(pd.read_csv(log_path, nrows=0).columns)
        if old_cols != list(new.columns):              # لو سجل قديم بأعمدة مختلفة، نحفظه ونبدأ سجل جديد
            os.replace(log_path, log_path.replace(".csv", "_legacy_v1.csv"))
    new.to_csv(log_path, mode="a", header=not os.path.exists(log_path), index=False, encoding="utf-8-sig")


def build_all(stores):
    inv, items = clean_sales(stores)
    sp, pi = clean_purchases(stores)
    rec, spay, led = clean_cash(stores, inv, sp)
    return build_model(stores, inv, items, sp, pi, rec, spay, led)


def run_etl(input_path, db_path, log_path, run_type="prod", gate_source=None):
    """gate_source: للتجربة بس — مصدر مختلف تتقارن بيه البوابة (علشان نتأكد إنها بتمسك الغلط)."""
    t0, started = time.time(), datetime.datetime.now().isoformat(timespec="seconds")
    stores = extract(input_path)
    t = build_all(stores)
    checks = quality_gate(gate_source or stores, t)
    passed = sum(bool(ok) for _, ok in checks)
    for name, ok in checks:
        print("✅" if ok else "❌", name)
    status = "SUCCESS" if passed == len(checks) else "FAILED"

    valid = t["fact_invoice"].query("is_cancelled == False")
    core = valid[~valid["is_dup_extra"]]
    row = {
        "run_at": started, "run_type": run_type, "source_file": os.path.basename(input_path), "status": status,
        "checks_passed": passed, "checks_total": len(checks), "etl_version": ETL_VERSION,
        "fact_sales_rows": len(t["fact_sales"]), "fact_invoice_rows": len(t["fact_invoice"]),
        "net_sales_valid": round(valid["total"].sum(), 2),
        "dup_extra_value": round(valid.loc[valid["is_dup_extra"], "total"].sum(), 2),
        "abdo_shop_value": round(core.loc[core["sales_channel"] == "abdo_shop", "total"].sum(), 2),
        "open_invoice_due": round(core.loc[core["due"] > 0.5, "due"].sum(), 2),
        "purchases_valid": round(t["fact_purchases"].query("is_cancelled == False")["line_total"].sum(), 2),
        "seconds": round(time.time() - t0, 1)}
    _write_log(row, log_path)
    if status == "FAILED":
        raise RuntimeError(f"بوابة الجودة رفضت التحميل ({passed}/{len(checks)}). القاعدة الحالية ما اتغيّرتش.")
    if run_type == "prod":
        load(t, db_path)
        print(f"\n✔ اتحمّل في {db_path}")
    return t


def selftest(input_path, log_path):
    """بنكسر نسخة من المصدر (total +1000) وبنتأكد إن البوابة بترفض. مبيكتبش في القاعدة."""
    bad = copy.deepcopy(extract(input_path))
    next(i for i in bad["invoices"] if i.get("status") != "cancelled")["total"] += 1000
    try:
        run_etl(input_path, None, log_path, run_type="selftest", gate_source=bad)
    except RuntimeError as e:
        print(f"\n✔ selftest: البوابة رفضت الداتا المكسورة زي المتوقع ({e})")
        return 0
    print("\n✘ selftest: البوابة قبلت داتا مكسورة! فيه مشكلة في الفحوصات.")
    return 1


def main():
    ap = argparse.ArgumentParser(description="Abo Setta ETL v2")
    ap.add_argument("--input", default=os.path.join(HERE, "backup.json"))
    ap.add_argument("--db", default=os.path.join(HERE, "abosetta_dw.db"))
    ap.add_argument("--log", default=os.path.join(HERE, "etl_run_log.csv"))
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args()
    if a.selftest:
        sys.exit(selftest(a.input, a.log))
    run_etl(a.input, a.db, a.log)


if __name__ == "__main__":
    main()

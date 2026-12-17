#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
أبو ستة — التنبيهات الذكية (Smart Alerts)

التشغيل:   python alerts.py                 # بعد python etl.py
المخرجات:  alerts_outputs/alerts.csv  call_list.csv  alerts_report.md

كل قاعدة: (1) بتقرأ من الـ DW أو الـ JSON  (2) بترجع صف فيه الدليل والإجراء المقترح والسؤال لصاحب المحل.
القواعد قائمة على حدود واضحة في أول الملف (مش Black Box) علشان تتشرح وتتعدل.
"""
import argparse, json, os, re, sqlite3
import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))

# ===================== حدود التنبيه (عدّلها هنا) =====================
REGIME_START   = pd.Timestamp("2026-11-23")   # بداية التسجيل الكامل
AGE_LIMIT_DAYS = 14                           # دين أقدم من كده بيقف تحصيله (من تاسك 9)
CONC_PCT       = 40                           # تركّز: عميل واحد >= 40% من المتأخرات
EDIT_PCT       = 50                           # تعديل غيّر إجمالي الفاتورة >= 50%
EDIT_HOURS     = 24                           # تعديل بعد أكتر من يوم من الإنشاء
PRICE_RATIO    = 10                           # سعر الوحدة >10x أو <1/10 وسيط نفس الاسم
MIN_NAME_SALES = 10                           # أقل عدد مبيعات للاسم علشان نحسب وسيطه
BIG_DISC_PCT, BIG_DISC_MIN = 25, 1000         # خصم كبير: >=25% وقيمته >=1000 ج
Z_SPIKE        = 3.5                          # Robust z-score (Iglewicz-Hoaglin) لطفرة يومية
GENERIC_PARTIES = ["مروان حاتم السيوفي"]
SEV_ORDER = {"High": 0, "Medium": 1, "Low": 2, "Info": 3}


def alert(id_, sev, area, title, entity, amount, evidence, action, ask=""):
    return {"id": id_, "severity": sev, "area": area, "title": title, "entity": entity,
            "amount_egp": None if amount is None else round(float(amount)),
            "evidence": evidence, "action": action, "question_for_owner": ask}


def load(db, js):
    con = sqlite3.connect(db)
    with open(js, encoding="utf-8") as f:
        stores = json.load(f)["stores"]
    meta = pd.read_sql("select * from meta", con).iloc[0]
    return con, stores, pd.Timestamp(meta.as_of_date)


def raw_invoices(stores):
    inv = pd.DataFrame(stores["invoices"])
    inv["cancelled"] = inv["status"].eq("cancelled")
    inv["created"] = pd.to_datetime(inv["createdAt"])
    return inv


# ===================== قواعد التحصيل =====================
def receivables(con):
    df = pd.read_sql("SELECT * FROM v_receivables_invoices WHERE sales_channel <> 'abdo_shop'", con)
    out, tot = [], df["due"].sum()
    top = (df.groupby("party_group").agg(due=("due", "sum"), n=("inv_id", "count"), oldest=("age_days", "max"))
             .sort_values("due", ascending=False))
    if len(top) and 100 * top["due"].iloc[0] / tot >= CONC_PCT:
        t = top.iloc[0]
        out.append(alert("R01", "High", "collections", "تركّز الديون عند عميل واحد", top.index[0], t["due"],
                         f"{int(t['n'])} فاتورة مفتوحة = {100*t['due']/tot:.0f}% من إجمالي المتأخرات ({tot:,.0f} ج)، أقدمها {int(t['oldest'])} يوم",
                         "مكالمة مباشرة من صاحب المحل + خطة سداد مكتوبة + حد ائتماني قبل أي بيع جديد",
                         "هل في اتفاق سداد أو تاريخ استحقاق متفق عليه مع الشركة دي؟"))
    old = df[df["age_days"] > AGE_LIMIT_DAYS]
    late = pd.read_sql(f"""SELECT COALESCE(SUM(r.amount),0) a, COUNT(*) n FROM fact_receipts r JOIN v_invoice_own i USING(inv_id)
        JOIN dim_date dr ON dr.date_key=r.date_key JOIN dim_date di ON di.date_key=i.date_key CROSS JOIN meta m
        WHERE di.date >= m.sales_live_start AND julianday(dr.date)-julianday(di.date) > {AGE_LIMIT_DAYS}""", con).iloc[0]
    if len(old):
        pct = 100 * old["due"].sum() / tot
        out.append(alert("R02", "High" if pct >= 30 else "Medium", "collections",
                         f"ديون أقدم من {AGE_LIMIT_DAYS} يوم (التحصيل بيقف بعدها)", f"{old['party_group'].nunique()} عميل",
                         old["due"].sum(), f"{len(old)} فاتورة = {pct:.0f}% من المتأخرات. في كل فترة الداتا اتحصّل {late['a']:,.0f} ج بس ({int(late['n'])} دفعات) بعد {AGE_LIMIT_DAYS} يوم من تاريخ الفاتورة",
                         "قايمة مكالمات أسبوعية مرتبة بالمبلغ (call_list.csv) وتسجيل وعد السداد لكل عميل",
                         "مين المسؤول عن التحصيل حالياً وبيعمل ده إزاي؟"))
    return out, df


def wholesale_blackout(con, as_of):
    d = pd.read_sql("""SELECT DISTINCT d.date FROM v_invoice_own i JOIN dim_date d USING(date_key)
                       JOIN dim_customer c USING(customer_key) WHERE c.party_type='importer'""", con, parse_dates=["date"])
    days = d[d["date"] >= REGIME_START]["date"].sort_values().reset_index(drop=True)
    if len(days) < 5:
        return []
    last_day = as_of - pd.Timedelta(days=1)
    gaps = days.diff().dt.days.dropna()
    typical = int(gaps.max())
    silent = (last_day - days.iloc[-1]).days
    if silent > max(3, 2 * typical):
        n_groups = pd.read_sql("""SELECT COUNT(DISTINCT c.party_group) n FROM v_invoice_own i JOIN dim_customer c USING(customer_key)
                                  WHERE c.party_type='importer'""", con)["n"][0]
        return [alert("R03", "High", "sales", "توقف مبيعات الجملة (المستوردين)", f"{n_groups} مجموعة مستوردين", None,
                      f"آخر فاتورة مستورد {days.iloc[-1].date()}، ومن بعدها {silent} أيام بلا ولا فاتورة جملة (أطول فجوة عادية = {typical} يوم)",
                      "اتأكد إن فواتير الجملة بتتسجل على السيستم (مش ورق/واتساب) قبل ما تفسّر ده كنزول مبيعات",
                      "هل في مبيعات جملة بعد 5 ديسمبر ما اتسجلتش؟ ولا فعلاً توقف؟")]
    return []


# ===================== قواعد الرقابة (من الـ JSON) =====================
def controls(stores, inv):
    out = []
    # R04: فلوس اتقبضت على فاتورة ملغية
    c = inv[inv["cancelled"]].copy()
    c["paid"] = c["payments"].map(lambda ps: sum(p["amount"] for p in ps))
    for _, r in c[c["paid"] > 0].iterrows():
        mins = (pd.to_datetime(r["cancelledAt"]) - r["created"]).total_seconds() / 60
        out.append(alert("R04", "High", "controls", "فلوس مقبوضة على فاتورة ملغية", r["number"], r["paid"],
                         f"{r['customerName']}: الفاتورة اتلغت بعد {mins:.0f} دقيقة ودفعتها لسه مسجلة ({r['paid']:,.0f} ج)",
                         "اتأكد إن المبلغ اتردّ للعميل أو اتنقل لفاتورة تانية، وسجّل المرتجع",
                         "الفلوس دي رجعت للعميل ولا لسه عند المحل؟"))
    # R05: حساب واحد
    au = pd.DataFrame(stores["audit"])
    humans = au[au["user"] != "النظام"]
    if humans["user"].nunique() == 1:
        out.append(alert("R05", "High", "controls", "كل العمليات على حساب مستخدم واحد", humans["user"].iloc[0], None,
                         f"{len(humans):,} عملية في الـ audit (كلها ما عدا عملية إنشاء النظام) و{int((~inv['cancelled']).sum())} فاتورة سارية على نفس الحساب",
                         "حساب منفصل لكل موظف (Sales/Cashier) وصلاحيات محدودة، وصاحب المحل بس يبقى Admin",
                         "كام شخص بيدخل فواتير فعلياً؟"))
    # R06: تعديلات كبيرة بعد الإنشاء
    for _, r in inv.iterrows():
        if not r["versions"]:
            continue
        old_total = r["versions"][0]["snapshot"]["total"]
        delta = r["total"] - old_total
        pct = 100 * abs(delta) / old_total if old_total else 0
        hours = (pd.to_datetime(r["updatedAt"]) - r["created"]).total_seconds() / 3600
        if pct >= EDIT_PCT:
            stayed = f"، وفضلت بالقيمة الغلط {hours/24:.0f} يوم" if hours > EDIT_HOURS else ""
            out.append(alert("R06", "Medium" if abs(delta) >= 10000 else "Low", "controls", "تعديل كبير في إجمالي فاتورة بعد إنشائها", r["number"], abs(delta),
                             f"{r['customerName']}: من {old_total:,.0f} إلى {r['total']:,.0f} ج بعد {hours:.1f} ساعة{stayed} (غالباً خطأ إدخال اتصلح)",
                             "ضيف تحقق وقت الإدخال: تحذير لو كمية عشرية/إجمالي بند فوق حد، وسجّل سبب أي تعديل",
                             ""))
    n_late = sum(1 for _, r in inv.iterrows() if r["versions"] and
                 (pd.to_datetime(r["updatedAt"]) - r["created"]).total_seconds() / 3600 > EDIT_HOURS)
    if n_late:
        out.append(alert("R06b", "Medium", "controls", f"فواتير اتعدلت بعد أكتر من {EDIT_HOURS} ساعة", f"{n_late} فاتورة", None,
                         f"من {int((inv['versions'].map(bool)).sum())} فاتورة معدّلة. التعديل المتأخر بيغيّر تقارير اتشافت قبل كده",
                         "اقفل الفاتورة بعد يوم، وأي تعديل بعدها يحتاج موافقة", ""))
    # R07: موافقات متراكمة
    ap = pd.DataFrame(stores["approvals"])
    pend = ap[ap["status"] == "pending"]
    if len(pend):
        out.append(alert("R07", "Medium", "controls", "طلبات الموافقة متراكمة ومحدش بيراجعها", "منتجات يدوية", None,
                         f"{len(pend):,} طلب pending من {len(ap):,} (100%). كل بنود الفواتير بتتكتب يدوي من غير ربط بالكتالوج",
                         "راجع الطلبات بالدُفعات، وضيف المنتجات الأساسية للكتالوج علشان المبيعات تتربط بالمنتج والتكلفة",
                         "هل في حد مسؤول عن مراجعة الموافقات؟"))
    # R08: أسعار شاذة
    its = pd.DataFrame([{**it, "num": r["number"], "cust": r["customerName"], "date": r["date"]}
                        for _, r in inv[~inv["cancelled"]].iterrows() for it in r["items"]])
    its["nm"] = its["name"].str.strip()
    cnt = its.groupby("nm")["unitPrice"].transform("count")
    ratio = its["unitPrice"] / its.groupby("nm")["unitPrice"].transform("median")
    bad = its[(cnt >= MIN_NAME_SALES) & ((ratio > PRICE_RATIO) | (ratio < 1 / PRICE_RATIO))].copy()
    bad["ratio"] = ratio[bad.index]
    if len(bad):
        top = bad.sort_values("lineTotal", ascending=False).iloc[0]
        out.append(alert("R08", "Medium", "controls", "أسعار وحدة بعيدة جداً عن المعتاد لنفس الصنف", f"{len(bad)} بند",
                         bad["lineTotal"].sum(),
                         f"أكبرها: {top['nm']} بسعر {top['unitPrice']:,.0f} ({top['ratio']:.0f}× الوسيط) في {top['num']}. بعضها أنواع مختلفة بنفس الاسم وبعضها غالباً إجمالي اتكتب مكان السعر",
                         "راجع أكبر 10 بنود، وفرّق الأسماء العامة (ورد/لولي) بمقاس/نوع علشان المقارنة تبقى عادلة", ""))
    # R13: خصومات
    s = inv[(~inv["cancelled"]) & (inv["discount"] > 0)]
    if len(s):
        out.append(alert("R13", "Low", "controls", "الخصومات", f"{len(s)} فاتورة", s["discount"].sum(),
                         f"{100*s['discount'].sum()/inv.loc[~inv['cancelled'],'total'].sum():.1f}% من المبيعات. {int((s['discountReason']=='خصم تجاري').sum())} منها بسبب 'خصم تجاري' بدون تفصيل",
                         "اشترط سبب محدد وحد أقصى للخصم من غير موافقة", ""))
        s = s.assign(pct=100 * s["discount"] / s["subtotal"])
        for _, r in s[(s["pct"] >= BIG_DISC_PCT) & (s["discount"] >= BIG_DISC_MIN)].iterrows():
            out.append(alert("R13b", "Low", "controls", "خصم كبير", r["number"], r["discount"],
                             f"{r['customerName']}: خصم {r['discount']:,.0f} ج = {r['pct']:.0f}% من {r['subtotal']:,.0f} ج (السبب: {r['discountReason'] or 'غير مكتوب'})",
                             "اتأكد من الموافقة على الخصم", ""))
    # R10: فواتير بالمبلغ فقط
    ao = inv[(inv["amountOnly"] == True) & (~inv["cancelled"])]
    if len(ao):
        out.append(alert("R10", "Medium", "controls", "فواتير بالمبلغ فقط (من غير بنود)", f"{len(ao)} فاتورة", ao["total"].sum(),
                         f"بدون أصناف يعني مفيش مخزون ولا ربحية ولا مراجعة. المدفوع منها {sum(sum(p['amount'] for p in ps) for ps in ao['payments']):,.0f} ج",
                         "سجّل بنود الفواتير دي ولو إجمالية، أو افصلها في حساب مستقل", "هل دي مبيعات محل عبده؟"))
    # R15: طرف نوعه مورد لقى عليه فواتير بيع
    sp = inv[(inv["accountPartyType"] == "supplier") & (~inv["cancelled"])]
    if len(sp):
        out.append(alert("R15", "Low", "data", "فواتير بيع على طرف نوعه مورد", f"{sp['customerName'].nunique()} طرف", sp["total"].sum(),
                         f"{len(sp)} فاتورة. غالباً مورد بيشتري منك أو تصنيف غلط", "صنّف الطرف (مورد/عميل) صح أو اعمل مقاصة", ""))
    return out


def related_party(stores, inv):
    ex = pd.DataFrame(stores["expenses"])
    ab = ex[ex["reason"].str.contains("عبده", na=False)]
    sales = inv[(~inv["cancelled"]) & inv["notes"].fillna("").str.contains("عبده")]
    paid = sum(sum(p["amount"] for p in ps) for ps in sales["payments"])
    tr = pd.DataFrame(stores.get("treasuryAdditions", []))
    tr_ab = tr[tr["reason"].str.contains("عبده", na=False)]["amount"].sum() if len(tr) else 0
    if len(ab):
        return [alert("R09", "Medium", "controls", "حسابات 'محل عبده' متداخلة مع حسابات المحل", "محل عبده", ab["amount"].sum(),
                      f"مصروفات {len(ab)} بند = {ab['amount'].sum():,.0f} ج ({100*ab['amount'].sum()/ex['amount'].sum():.0f}% من كل المصروفات) + "
                      f"مبيعات مسجلة {sales['total'].sum():,.0f} ج (مدفوع {paid:,.0f}، غير مسدد {sales['total'].sum()-paid:,.0f}) على العميل العام + تحويل خزنة {tr_ab:,.0f} ج",
                      "افصل 'محل عبده' في حساب/فرع مستقل، وسوّي الرصيد بينه وبين المحل بكشف حساب واحد",
                      "محل عبده تابع للمحل ولا مستقل؟ والفرق بين اللي صرفناه واللي استلمناه كام؟")]
    return []


# ===================== قواعد الداتا/الدفتر =====================
def ledger(con):
    d = pd.read_sql("SELECT * FROM v_party_ledger_balance WHERE reading='check_sign' AND party_type='importer'", con)
    if len(d):
        return [alert("R11", "Medium", "data", "مستوردين رصيدهم سالب (إشارة غير متوقعة)", f"{len(d)} مستورد", d["net_amount"].abs().sum(),
                      f"مجموع الأرصدة {d['net_amount'].sum():,.0f} ج. غالباً دفعوا زيادة أو الإشارة معكوسة في الإدخال",
                      "راجع كل رصيد سالب مع الدفتر الورقي وصحّحه", "الأرصدة دي معناها إيه عند المحل؟")]
    return []


def duplicates(con):
    d = pd.read_sql("SELECT COUNT(*) n, SUM(total) t FROM fact_invoice WHERE is_dup_extra=1", con).iloc[0]
    if d["n"]:
        return [alert("R14", "Low", "data", "فواتير مكررة محتملة (نسخة زيادة)", f"{int(d['n'])} فاتورة", d["t"],
                      "نفس العميل والمبلغ واليوم والبنود خلال 5 دقايق. بتتستبعد من التقارير (مش بتتحذف)",
                      "راجعهم وألغِ النسخة الزيادة من السيستم", "")]
    return []


def spikes(con):
    d = pd.read_sql("SELECT date, net_sales_own FROM mart_daily_sales", con, parse_dates=["date"])
    d = d[d["date"] >= REGIME_START]
    med = d["net_sales_own"].median()
    mad = 1.4826 * (d["net_sales_own"] - med).abs().median()
    d["z"] = (d["net_sales_own"] - med) / mad if mad else 0
    return [alert("R16", "Info", "sales", "طفرة مبيعات يومية (Robust z-score)", str(r["date"].date()), r["net_sales_own"],
                  f"مبيعات اليوم {r['net_sales_own']:,.0f} ج مقابل وسيط {med:,.0f} ج (z={r['z']:.1f}). غالباً طلبيات جملة كبيرة مش خطأ",
                  "اتأكد إنها طلبيات حقيقية وإن التحصيل عليها متابَع", "")
            for _, r in d[d["z"] >= Z_SPIKE].iterrows()]


# ===================== قايمة المكالمات =====================
def call_list(con, stores, rec, top=10):
    inv = raw_invoices(stores)
    grp = pd.read_sql("SELECT party_id, party_group FROM dim_customer", con).set_index("party_id")["party_group"]
    inv["party_group"] = inv["accountPartyId"].map(grp)
    inv = inv[~inv["cancelled"]]
    last_pay = {g: max([pd.to_datetime(p["date"], utc=True, format="ISO8601") for ps in x["payments"] for p in ps] or [pd.NaT]) for g, x in inv.groupby("party_group")}
    phones = inv.groupby("party_group")["customerPhone"].agg(lambda s: " / ".join(sorted({str(v) for v in s if v})))
    t = (rec.groupby("party_group").agg(due=("due", "sum"), open_invoices=("inv_id", "count"), oldest_days=("age_days", "max"))
            .sort_values("due", ascending=False).head(top))
    t["last_payment"] = [last_pay.get(g).date() if pd.notna(last_pay.get(g)) else None for g in t.index]
    t["phones"] = [phones.get(g, "") for g in t.index]
    valid = lambda p: [x.strip() for x in str(p).split("/") if re.fullmatch(r"01[0125]\d{8}", x.strip())]
    t["valid_phones"] = [" / ".join(valid(p)) for p in t["phones"]]
    t["pct_of_total_due"] = (100 * t["due"] / rec["due"].sum()).round(1)
    t["due"] = t["due"].round(0)
    return t.reset_index()


# ===================== المنسّق =====================
def run_alerts(db, js, out_dir):
    con, stores, as_of = load(db, js)
    inv = raw_invoices(stores)
    rec_alerts, rec = receivables(con)
    rows = (rec_alerts + wholesale_blackout(con, as_of) + controls(stores, inv) + related_party(stores, inv)
            + ledger(con) + duplicates(con) + spikes(con))
    df = pd.DataFrame(rows)
    df["_o"] = df["severity"].map(SEV_ORDER)
    df = df.sort_values(["_o", "amount_egp"], ascending=[True, False], na_position="last").drop(columns="_o").reset_index(drop=True)
    calls = call_list(con, stores, rec)
    nophone = calls[calls["valid_phones"] == ""]
    if len(nophone):
        extra = alert("R17", "Medium", "data", "أكبر المدينين من غير رقم تليفون صالح", f"{len(nophone)} من {len(calls)}", nophone["due"].sum(),
                      f"أرقام التليفون المسجلة مش بصيغة موبايل مصري (01[0125] + 8 أرقام): {', '.join(nophone['party_group'].head(3))}...",
                      "حدّث بيانات الاتصال لأكبر 10 مدينين قبل بدء حملة التحصيل", "مين عنده أرقام العملاء الحقيقية؟")
        df = pd.concat([df, pd.DataFrame([extra])], ignore_index=True)
        df["_o"] = df["severity"].map(SEV_ORDER)
        df = df.sort_values(["_o", "amount_egp"], ascending=[True, False], na_position="last").drop(columns="_o").reset_index(drop=True)
    os.makedirs(out_dir, exist_ok=True)
    df.to_csv(os.path.join(out_dir, "alerts.csv"), index=False, encoding="utf-8-sig")
    df.to_json(os.path.join(out_dir, "alerts.json"), orient="records", force_ascii=False, indent=1)   # للوحة collector_dashboard.html
    calls.to_csv(os.path.join(out_dir, "call_list.csv"), index=False, encoding="utf-8-sig")
    write_report(df, calls, as_of, out_dir)
    return df, calls


def write_report(df, calls, as_of, out_dir):
    icon = {"High": "🔴", "Medium": "🟠", "Low": "🟡", "Info": "🔵"}
    L = [f"# تقرير التنبيهات — بيانات حتى {(as_of - pd.Timedelta(days=1)).date()}", "",
         "عدد التنبيهات: " + " | ".join(f"{s}: {int((df.severity == s).sum())}" for s in SEV_ORDER), ""]
    for sev in ["High", "Medium"]:
        L.append(f"## {icon[sev]} {sev}")
        for _, r in df[df.severity == sev].iterrows():
            amt = f" — {r.amount_egp:,.0f} ج" if pd.notna(r.amount_egp) else ""
            L += [f"**{r.id} · {r.title}** ({r.entity}){amt}", f"- الدليل: {r.evidence}", f"- الإجراء: {r.action}"]
            if r.question_for_owner:
                L.append(f"- اسأل: {r.question_for_owner}")
            L.append("")
    L.append("## قايمة المكالمات (أكبر 5)")
    for _, r in calls.head(5).iterrows():
        L.append(f"- {r.party_group}: {r.due:,.0f} ج على {int(r.open_invoices)} فاتورة (أقدمها {int(r.oldest_days)} يوم)")
    open(os.path.join(out_dir, "alerts_report.md"), "w", encoding="utf-8").write("\n".join(L))


def main():
    ap = argparse.ArgumentParser(description="Abo Setta smart alerts")
    ap.add_argument("--db", default=os.path.join(HERE, "abosetta_dw.db"))
    ap.add_argument("--json", default=os.path.join(HERE, "backup.json"))
    ap.add_argument("--out", default=os.path.join(HERE, "alerts_outputs"))
    a = ap.parse_args()
    df, _ = run_alerts(a.db, a.json, a.out)
    print(df[["id", "severity", "title", "entity", "amount_egp"]].to_string())
    print(f"\n✔ {len(df)} تنبيه → {a.out}")


if __name__ == "__main__":
    main()

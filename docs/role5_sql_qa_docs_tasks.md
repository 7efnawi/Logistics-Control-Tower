# المطلوب من الشخص رقم 5 (فايزة) — SQL Exception Report + QA + Docs

> **المشروع:** Logistics Control Tower (DEPI Project 19)  
> **النطاق في الريبو:** `sql/exception_report.sql` + `docs/` + `README.md` + اختبارات QA  
> **الهدف الرئيسي:** تثبيت عقد البيانات والـ KPIs مع التيم، بناء تقرير الاستثناءات الساعي (`At risk` · `Stuck` · `Silent`) فوق Synapse Serverless Views، التحقق من جودة النظام (خصوصاً حماية الـ late events)، وتجهيز التوثيق النهائي والديمو.

---

## 1. تجهيز البيئة وقواعد الشغل قبل البدء

1. **توحيد البيئة (مطابق لدليل [ENVIRONMENT.md](../ENVIRONMENT.md)):**
   - تثبيت `.venv` بـ **Python `3.11.x`** والتأكد من توافق البيئة:
     ```powershell
     py -3.11 -m venv .venv
     .\.venv\Scripts\Activate.ps1
     pip install -r requirements.txt
     python scripts/check_env.py
     ```
2. **قواعد Git وAzure:**
   - برانش `main` محمي؛ اشتغلي دايماً على feature branch (مثل `feat/role5-exception-report` أو `docs/role5-qa`) وافتحي PR للمراجعة من `@7efnawi`.
   - إرسال إيميل Azure الخاص بكِ للدور 4 لإضافته في `Storage Blob Data Contributor` على `adlslogisticsdepi19` وصلاحيات `Synapse SQL Administrator`.

---

## 2. المهام المطلوبة خطوة بخطوة (حسب الـ 3 أسابيع)

### الأسبوع 1 — عقد البيانات وتقرير الاستثناءات المبدئي
1. **مراجعة وتثبيت عقد البيانات ([data_contract.md](./data_contract.md)):**
   - مسودة العقد موجودة بالفعل على `main`؛ المطلوب مراجعتها واعتمادها رسمياً مع الأدوار 1 و2 و3 و4 (أي تغيير بعد التثبيت لازم بموافقة الكل).
2. **كتابة النسخة الأولية من `sql/exception_report.sql`:**
   - المسار متثبت بالفعل في [hourly_exceptions_dag.py](../airflow/dags/hourly_exceptions_dag.py#L29).
   - استعلام SQL يطلع **3 حالات استثناء** للشحنات غير المسلمة (`status <> 'delivered'`):
     1. **`At risk`:** `ETA > promised_date` (أو `at_risk = true`) — يعتمد على تضمين `promised_date` و`ETA` و`at_risk` في `vw_shipment_status_live`.
     2. **`Stuck`:** الشحنة واقفة في نفس الحالة لأكثر من **48 ساعة** (`CAST(event_time AS DATETIME2) < DATEADD(HOUR, -48, SYSUTCDATETIME())` للبيانات الحية، وبافتراض عدم تكرار نفس الـ `status` حسب [data_contract.md](./data_contract.md)، أو قياس المدة منذ وقت الانتقال للحالة الحالية).
     3. **`Silent`:** لا يوجد GPS ping لأكثر من **6 ساعات** (`CAST(ping_time AS DATETIME2) < DATEADD(HOUR, -6, SYSUTCDATETIME())` للبيانات الحية).
     - *(استخدمي `DATEADD` للمقارنة الدقيقة بدل `DATEDIFF(HOUR, ...)` لأن `DATEDIFF` بيعد حدود الساعات مش الساعات الفعلية).*
   - التجربة المبدئية على sample data، والالتزام بالاستعلام من Views الدور 4 فقط (`dbo.vw_shipment_status_live` و`dbo.vw_last_ping_live`) وليس مسارات ADLS الخام.
3. **Architecture Diagram v1:**
   - مراجعة وتحديث الرسم المعماري في [architecture.md](./architecture.md) وتجهيز Diagram v1 يوضح مسار الـ Batch ومسار الـ Stream.

---

### الأسبوع 2 — الربط الفعلي، اختبارات QA، ومراجعة الـ KPIs
1. **توصيل `sql/exception_report.sql` بالجداول الحقيقية:**
   - التشغيل فوق `lct_live` (`dbo.vw_shipment_status_live` و`dbo.vw_last_ping_live`) بعد نزول بيانات `silver/` من الدور 2 و`ETA`/`at_risk` من الدور 3.
   - التنسيق مع نورهان (الدور 1) لربط تشغيل `sql/exception_report.sql` داخل `airflow/dags/hourly_exceptions_dag.py` وإرسال SLA alerts.
2. **اختبارات الجودة (QA Tests):**
   - إثبات عملي واختبار آلي/توثيقي إن **أي late event قديم ما يكتبش فوق `delivered`** (مثلاً وصول `at_port` بعد `delivered` لا يغيّر الحالة).
   - التحقق من دقة الـ 3 حالات (`At risk`, `Stuck`, `Silent`) مقابل الـ chaos المزروع في `simulator/generate.py` (~8% stuck > 48h، ~6% silent 7–12h): عند الاختبار على بيانات `replay` أو `sample`، يجب المقارنة بـ **ساعة المحاكاة المرجعية** (مثل `MAX(ingest_time)` أو `MAX(event_time)` في الدفعة) بدل `SYSUTCDATETIME()` لمنع تنبيهات `Stuck`/`Silent` الكاذبة، بينما تستخدم البيانات الحية `SYSUTCDATETIME()`.
3. **مراجعة تعريفات الـ KPIs مع الدور 4:**
   - التأكد من تطابق تعريفات `On-time %` و`Port Dwell` و`Customs Time` و`Carrier Scorecards` بين `dbt` ([data_contract.md §4](./data_contract.md#L72-L79)) ومتطلبات التقرير الإداري.

---

### الأسبوع 3 — التوثيق النهائي والديمو (Dry-run & Delivery)
1. **تحديث [README.md](../README.md) والـ Architecture Diagram النهائي:**
   - شرح المشروع، طريقة التشغيل، الأدوار، ومسار الـ Batch + Stream بوضوح في الـ `README` الرئيسي (اللي حالياً فيه سطر واحد فقط).
2. **تجهيز سكريبت الديمو ولقطات الإثبات (Screenshots):**
   - إثبات 1: Live status table مع تعامل صحيح مع late events.
   - إثبات 2: تعليم `at_risk` **قبل** `promised_date`.
   - إثبات 3: Carrier scorecards تغطي **3 شهور على الأقل**.
   - إثبات 4: Exception report (`At risk` / `Stuck` / `Silent`) + Architecture diagram.
3. **قيادة الـ Dry-run (أيام 19–20)** استعداداً للتسليم النهائي (يوم 21).

---

## 3. التكامل مع باقي التيم (Contracts & Seams)

| الطرف | نقطة الربط (Seam) | المطلوب مراعاته |
|---|---|---|
| **شخص 1 — نورهان (`hourly_exceptions_dag.py`)** | `sql/exception_report.sql` | الـ DAG في Airflow مستني أمر تشغيل `sql/exception_report.sql` وعداد/عتبة تنبيهات SLA. |
| **شخص 2 — عبد الرحمن (`silver/`)** | `last_ping` و`shipment_status` | التأكد إن `last_ping` موجود ومحدّث عشان حالة `Silent > 6h` تشتغل. |
| **شخص 3 (`ETA & at_risk`)** | حقول `ETA` و`at_risk` | حالة `At risk` تعتمد على وجود `ETA` و`at_risk` في `vw_shipment_status_live`. |
| **شخص 4 (`lct_live` Views + `dbt`)** | `dbo.vw_shipment_status_live` و`dbo.vw_last_ping_live` | الاستعلام من الـ Views الجاهزة في [01_serverless_views.sql](../sql/synapse/01_serverless_views.sql) (ويمكن الاستفادة من أمثلة الاستعلام الموجودة في [01b_validate_serverless_views.sql](../sql/synapse/01b_validate_serverless_views.sql)). |

---

## 4. معيار النجاح (Done Criteria)
- [ ] `docs/data_contract.md` معتمد ومجمّد مع باقي التيم.
- [ ] `sql/exception_report.sql` يعمل بدقة ويطلع `At risk` و`Stuck` و`Silent` فوق Serverless Views.
- [ ] اختبارات QA تثبت حماية الـ late events وعدم وجود duplicates.
- [ ] `README.md` النهائي + Architecture diagram (Batch + Stream) + Demo script & screenshots جاهزين قبل الـ Dry-run.

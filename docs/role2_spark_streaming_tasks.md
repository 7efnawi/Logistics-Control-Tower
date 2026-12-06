# المطلوب من الشخص رقم 2 (عبد الرحمن) — Spark Streaming

> **المشروع:** Logistics Control Tower (DEPI Project 19)  
> **النطاق في الريبو:** `spark/` (مسار الـ Streaming)  
> **الهدف الرئيسي:** بناء طبقة الـ Silver الحية (`shipment_events`، `shipment_status`، `last_ping`) باستخدام Spark Structured Streaming + Delta `MERGE` بحيث تعكس آخر حالة حقيقية لكل شحنة **بدون تكرار** و**بدون ما أي late event يرجّع الحالة لورا**.

---

## 1. تجهيز البيئة وقواعد الشغل قبل البدء

1. **توحيد البيئة (مهم جداً لـ PySpark على ويندوز):**
   - التزم بدليل [ENVIRONMENT.md](../ENVIRONMENT.md):
     - **Python `3.11.x`** (مش 3.12 أو 3.13 لتجنب خطأ `Python worker exited unexpectedly`).
     - **Java `17`** (مش Java 21 لتجنب `JAVA_GATEWAY_EXITED`).
     - على ويندوز: تجهيز `winutils.exe` و`hadoop.dll` في `C:\hadoop\bin` وضبط `HADOOP_HOME=C:\hadoop`.
   - تثبيت المكتبات وتشغيل الفاحص:
     ```powershell
     py -3.11 -m venv .venv
     .\.venv\Scripts\Activate.ps1
     pip install -r requirements.txt
     python scripts/check_env.py
     ```
2. **قواعد Git وAzure:**
   - برانش `main` محمي؛ اشتغل دايماً على feature branch (مثل `feature/spark-streaming`) وافتح PR للمراجعة من `@7efnawi`.
   - **قاعدة تشغيل التيم:** شخص واحد فقط يشغّل الـ Stream في نفس الوقت، والالتزام بإيقاف أي Pool غير مستخدم آخر اليوم.

---

## 2. المهام المطلوبة خطوة بخطوة (حسب الـ 3 أسابيع)

### الأسبوع 1 — الأساس (Live Status & Events)
1. **قراءة الـ Stream من مخرجات الـ Simulator (`simulator/generate.py`):**
   - قراءة ملفات JSON Lines الخاصة بأحداث الحالة (`picked_up -> at_port -> customs -> out_for_delivery -> delivered`).
   - استخدام schema صريح وثابت (لا يعتمد على schema inference في الـ stream).
2. **حفظ كل الأحداث في `silver/shipment_events` (Delta):**
   - كتابة جميع الأحداث الواردة مع منع التكرار على مستوى الحدث (deduplication) حتى لو أُعيد تشغيل الـ micro-batch بعد crash.
3. **بناء وتحديث `silver/shipment_status` (Delta — صف واحد لكل شحنة):**
   - **تهيئة الجداول أولاً:** إنشاء جداول Delta فاضية قبل أول `MERGE` (لأن `MERGE` يفشل إذا لم يكن جدول الهدف موجوداً).
   - **منطق كل `micro-batch` جوه `foreachBatch`:**
     1. إزالة التكرار داخل الـ batch لنفس الـ `shipment_id`: استخدام `row_number()` مرتب تنازلياً حسب **`event_time`** (أحدث حدث فقط لكل شحنة، لأن Delta `MERGE` يفشل لو أكتر من صف مصدر طابق نفس صف الهدف).
     2. تنفيذ `MERGE` على مفتاح `shipment_id`.
     3. **شرط الحماية من الـ Late Events:** التحديث يتم فقط بشرط **`s.event_time > t.event_time`** (فلو وصل حدث `at_port` متأخر بعد `delivered` ما يكتبش فوقه أبداً).
     4. عمل `INSERT` للشحنات الجديدة غير الموجودة في الجدول.
4. **الـ Checkpoint:**
   - ضبط `checkpointLocation` في مسار مخصص ومستقر (مثل `data/_checkpoints/status`).
   - **قاعدة حاسمة:** لو تغير منطق الـ streaming query، ممنوع إعادة استخدام checkpoint قديم (لازم مسحه أو تغيير مساره).

---

### الأسبوع 2 — جدول `last_ping` والاختبارات والاستقرار
1. **بناء جدول `silver/last_ping` (Delta — صف واحد لكل شحنة):**
   - قراءة stream إشارات الـ GPS (`gps_*.json`) وتحديث آخر موقع وسرعة ووقت ping لكل `shipment_id` بنفس نمط `foreachBatch` + `MERGE` وبشرط **`s.ping_time > t.ping_time`**.
   - **أهميته لباقي التيم:**
     - **شخص 5 — فايزة (Exception Report):** تكتشف منه الشحنات الـ **Silent** (لا يوجد GPS ping لأكثر من 6 ساعات).
     - **شخص 3 (ETA):** يستخدم آخر `lat / lon` لحساب المسافة المتبقية للوجهة.
2. **اختبارات الثبات والتعافي (Stability & Reliability):**
   - تشغيل الـ Stream لمدة **ساعة متواصلة على الأقل** بدون أخطاء.
   - تنفيذ اختبار **Kill / Restart** (إيقاف الـ job فجأة وإعادة تشغيله) والتأكد من استئنافه من الـ checkpoint **بدون أي duplicates**.
3. **Unit / Integration Tests (`pytest`):**
   - إثبات إن أي event قديم ما يرجّعش حالة أحدث (مثلاً `at_port` بعد `delivered` يفضل `delivered`).
   - إثبات إن إعادة معالجة نفس الـ batch ما تضاعفش الصفوف.

---

### الأسبوع 3 — التجميع والتسليم النهائي
1. **إصلاح أي bugs** تظهر أثناء الدمج End-to-End مع Airflow (نورهان — شخص 1)، وETA (شخص 3)، وServerless Views (شخص 4)، وException Report (فايزة — شخص 5).
2. **تجهيز إثبات الديمو:** لقطات/نتائج تثبت استقرار الـ stream، عدم وجود duplicates بعد restart، وصحة التعامل مع الـ late events.

---

## 3. التكامل مع باقي التيم (Contracts & Seams)

| الطرف | نقطة الربط (Seam) | المطلوب مراعاته |
|---|---|---|
| **شخص 1 — نورهان (`simulator/generate.py`)** | مدخلات JSON في `data/` | الـ Simulator الحالي بيكتب في `stream/events/` و`stream/gps/` بأعمدة `(shipment_id, status, event_time, ingest_time)` و`(shipment_id, lat, lon, speed_kmh, ping_time, ingest_time)` **بدون `event_id`**. لازم التوافق: إما إضافة `event_id` في الـ Simulator وتوحيد اسم الفولدر، أو اشتقاق `event_id` حتمي (deterministic hash من `shipment_id + status + event_time`) جوه Spark. |
| **شخص 1 — نورهان (`stream_supervisor_dag.py`)** | مراقبة صحة الـ stream | الـ DAG الحالي بيفحص مساراً محلياً (`Path(output_path)` على `/opt/airflow/data/silver/shipment_status`) بدون ADLS client؛ لو الـ stream شغال على Azure Spark وبيكتب في ADLS فقط، لازم توحيد فحص ADLS أو عمل heartbeat مشترك يراقبه شخص 1. |
| **شخص 3 (`Spark Batch & ETA`)** | جدول `silver/shipment_status` | شخص 3 هيضيف/يحدّث حقول `ETA` و`at_risk` و`promised_date` (من `shipments.json`) في حالة الشحنات؛ لازم التنسيق على schema موحد عشان الـ Delta table ما يحصلش فيه تضارب schema، والالتزام بعدم تكرار نفس الـ `status` لنفس الشحنة. |
| **شخص 4 (`Synapse Serverless Views`)** | مسارات `silver/` | ملف [01_serverless_views.sql](../sql/synapse/01_serverless_views.sql) جاهز بالفعل وبيقرأ Delta مباشرة من:<br>• `silver/shipment_status/`<br>• `silver/last_ping/`<br>• `silver/shipment_events/` |
| **شخص 5 — فايزة (`SQL Exception Report`)** | مخرجات الـ Views | هتعتمد على `status` و`event_time` (لـ `Stuck > 48h`) وعلى `last_ping.ping_time` (لـ `Silent > 6h`). |

---

## 4. أخطاء شائعة لازم تتجنبها
1. **خلط `event_time` مع `ingest_time` / `processing_time`:** الترتيب والـ `MERGE` والمدد كله لازم يكون بـ **`event_time`** (أو `ping_time`).
2. **نسيان إزالة التكرار جوه نفس الـ micro-batch:** بدون `row_number()` على `shipment_id` (و`dropDuplicates` على `event_id` في جدول الـ events)، الـ Delta `MERGE` هيفشل.
3. **إعادة استخدام checkpoint قديم بعد تعديل الكود:** امسح الـ checkpoint أو غيّر مساره عند أي تغيير في منطق الـ query.
4. **تشغيل `MERGE` على جدول غير موجود:** لازم إنشاء جداول Delta فاضية في البداية قبل أول batch.

---

## 5. معيار النجاح (Done Criteria)
- [ ] `silver/shipment_events` و`silver/shipment_status` و`silver/last_ping` مكتوبين بصيغة Delta وبالمسارات المتفق عليها في [data_contract.md](./data_contract.md).
- [ ] جدول `silver/shipment_status` يظل صحيحاً عند وصول **late / out-of-order events** (أي حدث قديم لا يكتب فوق حالة أحدث).
- [ ] الـ stream يعمل لمدة **ساعة كاملة** بدون أخطاء.
- [ ] إيقاف وإعادة تشغيل الـ job (**Kill / Restart**) يتم بدون أي **duplicates**.
- [ ] اختبارات `pytest` تمر بنسبة **100%** ومراجعة ودمج الشغل على `main` عبر PR.

> **ملاحظة حول PR #2 (`feature/spark-streaming`):** ما زالت مفتوحة وتحتاج تطبيق ملاحظات المراجعة (التوافق مع `stream/events/` واشتقاق/إضافة `event_id` + `.dropDuplicates(["event_id"])` + `PYSPARK_PYTHON`) وإضافة `silver/last_ping`.

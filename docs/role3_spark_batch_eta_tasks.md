# المطلوب من الشخص رقم 3 — Spark Batch + ETA

> **المشروع:** Logistics Control Tower (DEPI Project 19)  
> **النطاق في الريبو:** `spark/` (مسار الـ Batch + حسابات الـ ETA والـ Risk)  
> **الهدف الرئيسي:** ربط مسار الـ **Batch** (تاريخ الشحنات المكتملة) بمسار الـ **Streaming** (الحالة الحية) لحساب الـ `ETA` وتعليم الشحنات المعرضة للتأخير (`at_risk`)، وإنتاج جدول **`gold/daily_shipment_facts`** بصيغة **Parquet** لتغذية Synapse Dedicated SQL Pool وموديلات `dbt`.

---

## 1. تجهيز البيئة وقواعد الشغل قبل البدء

1. **توحيد البيئة (مطابق لدليل [ENVIRONMENT.md](../ENVIRONMENT.md)):**
   - **Python `3.11.x`** + **Java `17`** + `pyspark==3.5.1` + `delta-spark==3.2.0`.
   - على ويندوز: `winutils.exe` و`hadoop.dll` في `C:\hadoop\bin` و`HADOOP_HOME=C:\hadoop`.
   - تثبيت والتحقق:
     ```powershell
     py -3.11 -m venv .venv
     .\.venv\Scripts\Activate.ps1
     pip install -r requirements.txt
     python scripts/check_env.py
     ```
2. **قواعد Git وAzure:**
   - برانش `main` محمي؛ اشتغل دايماً على feature branch (مثل `feature/spark-batch-eta`) وافتح PR للمراجعة من `@7efnawi`.
   - **توفير تكلفة Spark Pool:** في Synapse استخدم `spark01` فقط مع تفعيل `auto-pause`، وطوّر واختبر لوكال على `sample` و`backfill` أولاً (`$0`).

---

## 2. المهام المطلوبة خطوة بخطوة (حسب الـ 3 أسابيع)

### الأسبوع 1 — متوسط السرعة ومنطق الـ ETA المبدئي
1. **حساب متوسط السرعة (`avg_speed`) لكل `(carrier_id, lane)`:**
   - القراءة من تاريخ الشحنات المكتملة (`delivered`) في `sample` / `90-day backfill` (`shipments.json` + `events` + `gps`).
   - حساب متوسط سرعة كل `carrier` على كل `lane` (مع قيمة fallback من متوسط سرعة الـ `carrier` العام لو مفيش رحلات مكتملة كفاية على المسار ده).
2. **بناء منطق الـ `ETA` المبدئي:**
   - حساب المسافة المتبقية **`remaining_distance`** باستخدام معادلة **Haversine** بين:
     - آخر موقع للشحنة (من `silver/last_ping` `lat, lon` بتاع الدور 2، أو `origin_lat, origin_lon` لو مفيش ping لسه).
     - إحداثيات الوجهة (`dest_lat, dest_lon` الموجودة في `shipments.json` بتاع الدور 1).
   - المعادلة:
     $$\text{ETA} = \text{current\_time} + \frac{\text{remaining\_distance}}{\text{avg\_speed}}$$

---

### الأسبوع 2 — `at_risk` Flag + مهمة `spark/daily_facts.py`
1. **تحديث `ETA` و`at_risk` و`promised_date` في جدول الحالة الحية (`silver/shipment_status`):**
   - إضافة/تحديث `promised_date` (من `shipments.json`) بجانب `ETA` و`at_risk` في `silver/shipment_status` حتى يدعم `vw_shipment_status_live` مقارنة `ETA > promised_date` مباشرة، وتعليم الشحنة `at_risk = true` للـ non-delivered.
   - **شرط النجاح في الدليل:** لازم الـ `at_risk` يتعلّم **قبل** ميعاد `promised_date` الفعلي (مش بعد ما الشحنة تتأخر!).
2. **بناء المهمة اليومية `spark/daily_facts.py`:**
   - اسم السكريبت متثبت في [daily_dag.py](../airflow/dags/daily_dag.py#L26)، لكنه حالياً مجرد `echo 'TODO (person 3): spark-submit spark/daily_facts.py'` (مش بيشغّل السكريبت فعلاً)؛ لازم استبدال الـ placeholder بالتشغيل الفعلي والتحقق من مخرجات Parquet في الـ Dry-run.
   - يقرأ `batch/` (`shipments.json`, `carriers.json`, `ports.json`) و`silver/shipment_events`، ويكتب **`gold/daily_shipment_facts/*.parquet`** بصيغة **Parquet**.
   - **تأكيد مهم جداً للدور 4:** Synapse Dedicated SQL Pool (`COPY INTO`) **لا يقرأ JSON**، لذلك المخرج لازم يكون **Parquet** وبالـ **16 عمود** المتفق عليهم في [data_contract.md](./data_contract.md#L44-L63):
     `shipment_id, fact_date, carrier_id, origin_port_id, origin, destination, lane, pickup_time, promised_date, picked_up_at, at_port_at, customs_at, out_for_delivery_at, delivered_at, current_status, is_delivered`
   - وتصدير الأبعاد كـ Parquet أيضاً (`gold/dim_carriers/*.parquet` و`gold/dim_ports/*.parquet`) والتنسيق مع الدور 4 لتفعيل أوامر `COPY INTO raw.carriers` و`COPY INTO raw.ports` (المعلّقة حالياً داخل `/* ... */` في [02_dedicated_pool_load.sql](../sql/synapse/02_dedicated_pool_load.sql#L137-L149)) لتحديثها في `lct_dw`.

---

### الأسبوع 3 — التثبيت + Stretch Goal
1. **إصلاح أي bugs** وقت الـ Integration مع Airflow (`daily_dag.py`)، والدور 2 (`silver/shipment_status` / `last_ping`)، والدور 4 (`lct_dw` + `dbt`).
2. **Stretch Goal (مطلوب في خطة الأسبوع 3):**
   - **Delay Risk Score** بسيط بقواعد (مثلاً وزن لكون الشحنة `at_risk` + تأخير غير طبيعي في الميناء/الجمارك + سرعة الـ carrier)، مع **قياس دقته** مقارنةً بالتأخيرات الفعلية في الداتا التاريخية.

---

## 3. التكامل مع باقي التيم (Contracts & Seams)

| الطرف | نقطة الربط (Seam) | المطلوب مراعاته |
|---|---|---|
| **شخص 1 — نورهان (`simulator/` + `daily_dag.py`)** | `batch/*.json` + تشغيل `spark/daily_facts.py` | استخدام `dest_lat, dest_lon, carrier_id, lane, promised_date` من `shipments.json`، وتأكيد أمر تشغيل `spark/daily_facts.py` في `daily_dag.py`. |
| **شخص 2 — عبد الرحمن (`silver/`)** | `silver/shipment_status` و`silver/last_ping` | التنسيق على إضافة أعمدة `ETA` و`at_risk` و`promised_date` في `silver/shipment_status` بدون كسر Delta schema. |
| **شخص 4 (`lct_dw` + `dbt`)** | `gold/daily_shipment_facts/*.parquet` | الدور 4 جهّز [02_dedicated_pool_load.sql](../sql/synapse/02_dedicated_pool_load.sql) و`stg_daily_shipment_facts.sql` على نفس الـ 16 عمود في [data_contract.md](./data_contract.md). أي تعديل في اسم عمود لازم يتم بالتنسيق قبل التنفيذ. |
| **شخص 5 — فايزة (`Exception Report`)** | عمود `at_risk` و`ETA` | تقرير `At risk` في `sql/exception_report.sql` يعتمد مباشرة على ظهور `ETA` و`at_risk` في `vw_shipment_status_live`. |

---

## 4. معيار النجاح (Done Criteria)
- [ ] حساب `avg_speed` لكل `(carrier, lane)` من الشحنات المكتملة.
- [ ] تحديث `ETA` و`at_risk` في الحالة الحية بحيث يتعلّم `at_risk` **قبل** `promised_date`.
- [ ] سكريبت `spark/daily_facts.py` يعمل ويصدّر `gold/daily_shipment_facts/*.parquet` (16 عمود، صف واحد لكل `shipment_id`) + اختبارات `pytest`.
- [ ] نجاح الـ Dry-run مع `daily_dag.py` وتحميل البيانات إلى `lct_dw` و`dbt`.

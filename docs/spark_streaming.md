# Spark Streaming: Live Shipment Status

**Owner:** Person 2 (Spark Streaming)
**Branch:** `feature/spark-streaming`
**Status:** Verified. Tests cover status streaming, GPS pings, dedupe, late/null guards, and safety checks.

---

## 1. الهدف

الـ stream بيحوّل ملفات الـ events الخام (من الـ simulator) لجدول **حالة حية** (live status table) فيه صف واحد لكل شحنة، آخر حالة معروفة ليها. الجدول ده هيتقري من:
- الشخص 3 (ETA وrisk).
- الشخص 4 (Synapse Serverless view).
- الشخص 5 (exception report).

---

## 2. مكان الملفات في الـ repo

```
Logistics-Control-Tower/
└── spark/
    ├── config.py            # مسارات streaming متوافقة مع batch_config و data_contract
    ├── spark_session.py     # إنشاء SparkSession مع Delta + ensure_delta_table + heartbeat_loop
    ├── stream_job.py        # stream الأحداث الحية -> shipment_events + shipment_status
    ├── gps_job.py           # stream الـ GPS pings -> silver/last_ping
    ├── check_counts.py      # عدّ صفوف جداول Silver
    ├── verify_status.py     # التحقق من تطابق shipment_status مع أحدث event
    ├── README.md            # خطوات التشغيل السريعة
    ├── tools/
    │   └── emit_events.py   # أداة تكتب event تجريبي في bronze/stream/events
    └── tests/
        └── test_late_events.py
```

---

## 3. الـ Contract (شكل الـ JSON)

ده العقد مع الشخص 1 (Simulator). **ممنوع يتغير بعد يوم 2 إلا بموافقة الفريق كله.**

```json
{
  "event_id": "e1",
  "shipment_id": "S001",
  "status": "picked_up",
  "event_time": "2026-11-20T08:00:00Z",
  "location": "Alexandria",
  "ingest_time": "2026-11-20T08:00:05Z"
}
```

| الحقل | النوع | ملاحظة |
|---|---|---|
| `event_id` | string | فريد لكل event، وده أساس منع التكرار |
| `shipment_id` | string | مفتاح الشحنة |
| `status` | string | `picked_up` / `at_port` / `customs` / `out_for_delivery` / `delivered` |
| `event_time` | timestamp | وقت حدوث الحدث فعلاً (مش وقت وصوله) |
| `location` | string | مكان الحدث |
| `ingest_time` | timestamp | وقت وصول الحدث للـ Bronze (مطلوب في `eta_job.py` و `docs/data_contract.md`) |

---

## 4. الـ Flow

```
bronze/stream/events/*.json   (من الـ Simulator)
        │
        ▼  readStream (schema ثابت، maxFilesPerTrigger=50)
        │
        ▼  foreachBatch(process_batch)  ── كل micro-batch (كل 5 ثواني)
        │
        ├─► 1. MERGE → silver/shipment_events   (in-batch + cross-batch dedupe على event_id)
        │
        ├─► 2. latest_per_shipment(batch)        (أحدث event_time صالح لكل شحنة)
        │
        └─► 3. MERGE → silver/shipment_status    (update فقط لو event_time أحدث أو target كان NULL)

heartbeat loop ──► _heartbeat/stream_job.txt   (كل 30 ثانية)
```

---

## 5. القواعد الأساسية (ليه الكود مكتوب كده)

### 5.1 الـ late events ما ترجعش الحالة لورا
الشرط في الـ MERGE:
```python
.whenMatchedUpdate(condition="s.event_time > t.event_time", ...)
```
لو event متأخر (مثلاً `at_port` بعد `delivered`)، الشرط يفشل والصف ما بيتحدثش. ده المطلوب الأساسي في المشروع.

### 5.2 الـ event time مش الـ processing time
الترتيب كله بيتم بـ `event_time`، مش بالوقت اللي وصل فيه الملف. خلط الاتنين من أكبر أخطاء الـ streaming.

### 5.3 إزالة التكرار داخل الـ batch
MERGE بيفشل لو المصدر فيه أكتر من صف يطابق نفس صف الهدف. عشان كده `latest_per_shipment` بيختار صف واحد لكل شحنة قبل الـ MERGE.

### 5.4 التكرار بين الـ batches
MERGE على `event_id` في جدول الـ events بيضمن إن نفس الـ event ما يتكتبش مرتين، حتى لو الـ batch اتعادت بعد crash.

### 5.5 الـ Checkpoint
`CHECKPOINT = data/_checkpoints/status` بيسجّل Spark وصل لفين.
**تنبيه:** لو غيّرنا الـ logic، لازم نمسح الـ checkpoint أو نغيّر مساره، وإلا النتايج ممكن تبقى غلط.

### 5.6 الـ Heartbeat
الـ stream ممكن يكون شغال وقت الهدوء (مفيش داتا جاية)، فالـ supervisor في Airflow ما يصحش يفحص آخر تعديل في الداتا. الحل: thread بيكتب `_heartbeat/stream_job.txt` كل 30 ثانية طول ما الـ query شغال.

---

## 6. الجداول (Delta)

| الجدول | المسار | المفتاح | محتواه |
|---|---|---|---|
| `shipment_events` | `data/silver/shipment_events` | `event_id` | كل الـ events (بدون تكرار) |
| `shipment_status` | `data/silver/shipment_status` | `shipment_id` | صف واحد لكل شحنة (آخر حالة) |

الجدول بيتعمل فاضي أول مرة (`ensure_tables`) قبل أي MERGE، لأن MERGE مش بيشتغل على جدول مش موجود.

---

## 7. الاختبارات

الملف: `spark/tests/test_late_events.py`

| الاختبار | بيتأكد إن |
|---|---|
| `test_late_event_does_not_overwrite_newer_status` | `at_port` متأخر بعد `delivered` ما يغيرش الحالة |
| `test_newer_event_updates_status` | event أحدث بيحدّث الحالة |
| `test_several_events_for_same_shipment_in_one_batch` | الأحدث هو اللي يتحفظ من غير error |
| `test_replayed_batch_creates_no_duplicate_events` | الـ batch لو اتعادت، الـ events ما تتكررش |

**تشغيل:**
```powershell
.\.venv\Scripts\pytest.exe spark/tests/test_late_events.py -v
```

---

## 8. التشغيل اليدوي

**Terminal 1:**
```powershell
cd spark
python stream_job.py
```

**Terminal 2:**
```powershell
cd spark
python tools/emit_events.py e1 S001 picked_up 2026-11-20T08:00:00 Alexandria
python tools/emit_events.py e2 S001 delivered 2026-11-20T12:00:00 Cairo
python tools/emit_events.py e3 S001 at_port 2026-11-20T09:00:00 Alexandria
```
النتيجة: `S001` يفضل `delivered` بعد الـ event المتأخر.

---

## 9. بيئة التشغيل

| الأداة | النسخة | ملاحظة |
|---|---|---|
| Python | **3.11** | 3.13 مش متوافق مع PySpark 3.5 |
| Java | **17** | Spark 3.5 مش بيشتغل مع Java 21 |
| pyspark | 3.5.1 | |
| delta-spark | 3.2.0 | لازم تكون متوافقة مع pyspark |
| Windows | يحتاج `winutils.exe` و`hadoop.dll` في `C:\hadoop\bin` و`HADOOP_HOME=C:\hadoop` | |

---

## 10. مشاكل اتحلت (عشان ما تتكررش)

| المشكلة | السبب | الحل |
|---|---|---|
| `JAVA_GATEWAY_EXITED` | Java 21 | استخدام Java 17 |
| `HADOOP_HOME ... unset` | Windows محتاج winutils | تنزيل winutils وضبط `HADOOP_HOME` |
| `Python worker exited unexpectedly` | Python 3.13 | استخدام Python 3.11 |
| الـ worker بيشغّل Python غلط | Spark بيأخذ `python` من الـ PATH | `PYSPARK_PYTHON = sys.executable` في `spark_session.py` |

---

## 11. قرارات مفتوحة (محتاجة اتفاق الفريق)

1. **تعديل الـ supervisor:** `stream_supervisor_dag.py` لازم يقرا `data/_heartbeat/stream_job.txt` بدل فحص `silver/shipment_status`. ده تعديل بسيط في Person 1.
2. **مكان الداتا:** اتفقنا على `data/` في جذر الـ repo. الـ compose بيـmount الفولدر ده على `/opt/airflow/data`.
3. **جدول `last_ping`:** مطلوب للـ silent detection (الشخص 5)، ولسه ما اتعملش. هنعمله في مرحلة لاحقة من الـ streaming.
4. **Daily facts والـ Synapse:** التحميل للـ Dedicated pool لسه القرار فيه مفتوح (الشخص 4).
5. **Dockerfile للـ Airflow:** الـ image الرسمي مفيهوش Spark ولا dbt، لازم نعمل image مخصص.

---

## 12. التاسك الجاي: Spark Batch + ETA

### الهدف
نحسب لكل شحنة في الحالة الحية: الـ **ETA** (الوقت المتوقع للوصول)، والـ **at_risk** flag (هل هتتأخر عن الـ promised date).

### المعادلات
- **متوسط السرعة (speed_avg):** لكل `carrier` على كل `lane`، من الشحنات المكتملة:
  `speed_avg = distance / duration`
- **المسافة المتبقية (distance_remaining):** من آخر موقع للشحنة للوجهة (haversine).
- **ETA:** `now + distance_remaining / speed_avg`
- **at_risk:** `ETA > promised_date`

### الدروس
| الدرس | المحتوى | الاختبار |
|---|---|---|
| **3أ** | متوسط السرعة لكل carrier/lane على sample، groupBy وwindow functions | نتايج متوقعة على داتا صغيرة |
| **3ب** | حساب الـ ETA والـ at_risk، وhaversine | الـ flag يتعلّم قبل الـ promised date |
| **3ج** | daily shipment facts job | الملف يتكتب بالشكل المتفق عليه مع الشخص 4 |

### قرارات لازم تتحسم قبل 3ب
1. **مصدر الإحداثيات:** lat/lon للـ ports جاية من ملف الشخص 1؟ (الاقتراح: نعم).
2. **مصدر آخر موقع:** من آخر GPS ping ولا من آخر location في الـ status؟
3. **مدة الشحنة المكتملة (duration):** من أول `picked_up` لحد `delivered`؟

### معيار النجاح (من الدليل)
- الـ risk لازم يتعلّم **قبل** الـ `promised_date`، يعني الـ flag يظهر قبل ما الشحنة تتأخر فعلاً.

---

## 13. المراجع
- Spark Structured Streaming Guide (الرسمي)
- Delta Lake docs: MERGE وTable history
- Haversine formula (great circle distance)

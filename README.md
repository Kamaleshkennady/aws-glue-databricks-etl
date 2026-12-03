# AWS Glue ETL Hands-On (Local Docker Container + Jupyter)

An end-to-end lab covering the Glue ETL concepts that work **fully offline** in the Glue Docker image. Every module has its own **data**, an **exercise**, the **expected result**, and a **collapsible solution**.

## How to use this file

1. Work in order the first time; each module is self-contained (it writes its own data), except Module 12 which reuses data from Modules 1 and 5.
2. Try the exercise before opening the solution.
3. Run all cells in a single PySpark notebook in Cursor (Jupyter kernel connected to the container).

## Concept map

| Module | Concepts |
|---|---|
| 0 | Container, GlueContext, helper functions |
| 1 | DynamicFrame reads (CSV, JSON), schema, choice types |
| 2 | ResolveChoice, Filter, dirty data |
| 3 | ApplyMapping, RenameField, DropFields, SelectFields |
| 4 | Nested data: unnest, Relationalize, Unbox |
| 5 | Join, Map, Filter |
| 6 | DynamicFrame and Spark DataFrame conversion |
| 7 | SplitFields, SplitRows, DropNullFields |
| 8 | Parquet writes, partitionKeys, append behavior |
| 9 | CSV/JSON writes, compression, file grouping |
| 10 | Job script structure, getResolvedOptions, spark-submit |
| 11 | Custom transforms, error records, mergeDynamicFrames |
| 12 | Capstone pipeline |

---

## Module 0: Setup

### 0.1 Start the container

Official Glue 4.0 image (user is `glue_user`, workspace is `/home/glue_user/workspace`):

```bash
export WORKSPACE_LOCATION=~/glue-lab
mkdir -p $WORKSPACE_LOCATION

docker run -it --rm \
  -v ~/.aws:/home/glue_user/.aws \
  -v $WORKSPACE_LOCATION:/home/glue_user/workspace/ \
  -e DISABLE_SSL=true \
  -p 4040:4040 -p 18080:18080 -p 8998:8998 -p 8888:8888 \
  --name glue_jupyter_lab \
  amazon/aws-glue-libs:glue_libs_4.0.0_image_01 \
  /home/glue_user/jupyter/jupyter_start.sh
```

- The `~/.aws` mount is optional for this lab (no AWS calls are made).
- Spark UI: http://localhost:4040 (while a job runs).
- In Cursor: select the Jupyter server `http://127.0.0.1:8888` and the **PySpark** kernel.
- If you use a different image (for example 5.0), the same user/path layout applies. If your paths differ, change only `BASE` below.

### 0.2 Boilerplate and helpers (run first in every new kernel session)

```python
import os, textwrap
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.transforms import *

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

BASE = "/home/glue_user/workspace/glue-lab"      # change if your mount differs
for d in ["data", "output", "tmp", "jobs"]:
    os.makedirs(f"{BASE}/{d}", exist_ok=True)

def write_text(name, text):
    """Write a sample data file into BASE/data."""
    with open(f"{BASE}/data/{name}", "w") as f:
        f.write(textwrap.dedent(text).lstrip())
    print("wrote", f"{BASE}/data/{name}")

def read_dyf(name, fmt, **fmt_opts):
    """Glue-native reader (type inference may produce choice types)."""
    return glueContext.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={"paths": [f"file://{BASE}/data/{name}"]},
        format=fmt, format_options=fmt_opts)

def read_csv_str(name):
    """Spark reader: every column is a string. Deterministic for casting exercises."""
    df = spark.read.option("header", True).csv(f"file://{BASE}/data/{name}")
    return DynamicFrame.fromDF(df, glueContext, name)

def write_dyf(dyf, subdir, fmt, conn_opts=None, **fmt_opts):
    opts = {"path": f"file://{BASE}/output/{subdir}"}
    opts.update(conn_opts or {})
    glueContext.write_dynamic_frame.from_options(
        frame=dyf, connection_type="s3",
        connection_options=opts, format=fmt, format_options=fmt_opts)

def tree(sub="output"):
    for root, _, files in os.walk(f"{BASE}/{sub}"):
        for f in sorted(files):
            p = os.path.join(root, f)
            print(p.replace(BASE + "/", ""), os.path.getsize(p), "bytes")

print("Spark", spark.version)
```

> **If `connection_type="s3"` with a `file://` path fails** in your image, use the fallback:
> `DynamicFrame.fromDF(spark.read.option("header", True).csv("file://..."), glueContext, "x")`.

**Checkpoint:** the cell prints the Spark version (3.3.x for Glue 4.0) with no error.

---

## Module 1: Reading data into DynamicFrames

### Data

```python
write_text("orders.csv", """
    order_id,customer_id,amount,order_date,status
    1001,C01,250.50,2024-01-05,SHIPPED
    1002,C02,,2024-01-06,PENDING
    1003,C01,99.99,2024-01-06,SHIPPED
    1004,C03,abc,2024-01-07,CANCELLED
    1005,C04,500,2024-01-08,SHIPPED
""")

write_text("customers.json", """
    {"customer_id":"C01","name":"Asha","address":{"city":"Pune","zip":"411001"}}
    {"customer_id":"C02","name":"Ben","address":{"city":"Austin","zip":"73301"}}
    {"customer_id":"C03","name":"Chen","address":{"city":"Austin","zip":"73301"}}
    {"customer_id":"C04","name":"Dia","address":{"city":"Delhi","zip":"110001"}}
""")
```

### Exercise 1

1. Load `orders.csv` (with header) and `customers.json` as DynamicFrames.
2. Print each schema, `count()`, and `show(5)`.
3. Look at the type of `amount`. Why does Glue not simply call it `double`?
4. Convert `customers` with `unnest()` and note the new column names.

<details><summary>Solution</summary>

```python
orders = read_dyf("orders.csv", "csv", withHeader=True)
customers = read_dyf("customers.json", "json")

orders.printSchema();    print(orders.count());    orders.show(5)
customers.printSchema(); print(customers.count()); customers.show(5)

flat = customers.unnest()
flat.printSchema()
```

**Expected**
- `orders.count()` = 5, `customers.count()` = 4.
- `amount` holds mixed values (numbers, an empty value, and `"abc"`), so Glue records the ambiguity instead of forcing one type. You will typically see a `choice` of types (or `string` if the reader treated the column as text). Either way, Module 2 handles it.
- `customers` has a struct `address`; `unnest()` produces `address.city` and `address.zip`.

**Concept:** a DynamicFrame is schema-on-read and per-record self-describing. Inconsistent types do not fail the read; they become a `choice` you resolve explicitly.
</details>

---

## Module 2: ResolveChoice and Filter

### Data

Uses `orders.csv` from Module 1 (re-run its data cell if needed).

### Exercise 2

1. Cast `amount` to `double` with `resolveChoice`.
2. Filter out rows where `amount` is null.
3. Bonus: instead of casting, use `make_cols` and look at the columns it creates (only works if `amount` is a `choice`).

<details><summary>Solution</summary>

```python
orders = read_csv_str("orders.csv")

orders_fixed = orders.resolveChoice(specs=[("amount", "cast:double")])

# Glue may omit the amount field from records whose value is blank
# or cannot be cast (for example, "abc"). Use get() to handle
# both a missing field and an explicit null.
valid_orders = Filter.apply(
    frame=orders_fixed,
    f=lambda r: r.get("amount") is not None
)
rejected_orders = Filter.apply(
    frame=orders_fixed,
    f=lambda r: r.get("amount") is None
)

valid_orders.show()
rejected_orders.show()
print("valid:", valid_orders.count())
print("rejected:", rejected_orders.count())

# Bonus (only if amount is a choice type)
# orders.resolveChoice(specs=[("amount", "make_cols")]).printSchema()
```

**Expected:** 3 valid rows (orders 1001, 1003, 1005) and 2 rejected rows (1002, 1004). The rejected records may have no `amount` field at all, rather than `amount=None`.

**Important:** `resolveChoice(cast:double)` resolves the type; it does not automatically create a separate error/reject frame. Split the records yourself. Use `r.get("amount")` because it safely returns `None` when the field is absent.

**Other resolveChoice actions:** `cast:type`, `make_cols`, `make_struct`, `project:type`. You can also pass `choice="make_cols"` to apply one action to every choice column.
</details>

---

## Module 3: ApplyMapping, RenameField, DropFields, SelectFields

### Data

```python
write_text("employees.csv", """
    emp_id,first_name,last_name,dept,salary,hire_date,ssn
    1,Asha,Rao,ENG,120000,2020-03-01,111-22-3333
    2,Ben,Cole,ENG,105000,2019-07-15,222-33-4444
    3,Chen,Li,OPS,80000,2021-11-30,333-44-5555
    4,Dia,Shah,HR,70000,2018-01-20,444-55-6666
""")
```

### Exercise 3

Read with `read_csv_str` (all columns are strings), then:

1. `ApplyMapping`: `emp_id` to `employee_id` (long), `dept` to `department`, `salary` to double, `hire_date` to date. Leave `ssn` out of the mapping so it is dropped.
2. `RenameField`: rename `first_name` to `given_name`.
3. Rebuild the frame from the raw data but this time remove `ssn` with `DropFields` instead of ApplyMapping.
4. `SelectFields`: keep only `employee_id` and `salary`.

<details><summary>Solution</summary>

```python
emp = read_csv_str("employees.csv")

mapped = ApplyMapping.apply(frame=emp, mappings=[
    ("emp_id",     "string", "employee_id", "long"),
    ("first_name", "string", "first_name",  "string"),
    ("last_name",  "string", "last_name",   "string"),
    ("dept",       "string", "department",  "string"),
    ("salary",     "string", "salary",      "double"),
    ("hire_date",  "string", "hire_date",   "date"),
])
mapped.printSchema(); mapped.show()

renamed = RenameField.apply(mapped, "first_name", "given_name")

no_ssn = DropFields.apply(frame=emp, paths=["ssn"])
print(no_ssn.toDF().columns)

slim = SelectFields.apply(frame=mapped, paths=["employee_id", "salary"])
slim.show()
```

**Expected:** `ssn` is absent after step 1 and step 3; `salary` is `double`; `hire_date` is `date`; `slim` has two columns and 4 rows.

**Concept:** `ApplyMapping` is rename + cast + project in one step. Columns not listed are dropped.
</details>

---

## Module 4: Nested data (unnest, Relationalize, Unbox)

### Data

```python
write_text("events.json", """
    {"event_id":1,"user":{"id":"U1","name":"Asha"},"tags":["new","promo"],"items":[{"sku":"S1","qty":2},{"sku":"S2","qty":1}],"payload":"{\\"device\\":\\"ios\\",\\"version\\":\\"1.2\\"}"}
    {"event_id":2,"user":{"id":"U2","name":"Ben"},"tags":["repeat"],"items":[{"sku":"S1","qty":1}],"payload":"{\\"device\\":\\"android\\",\\"version\\":\\"2.0\\"}"}
    {"event_id":3,"user":{"id":"U3","name":"Chen"},"tags":[],"items":[],"payload":"{\\"device\\":\\"web\\",\\"version\\":\\"3.1\\"}"}
""")
```

### Exercise 4

1. Read `events.json`, print its schema.
2. `unnest()` the frame and list the columns.
3. Use `Relationalize` (staging path: `BASE/tmp/`). Print the collection keys and the schema of each child table.
4. Join `root` to `root_items` so you get one row per `(event_id, sku, qty)`.
5. `Unbox` the `payload` string as JSON and read `payload.device`.

<details><summary>Solution</summary>

```python
events = read_dyf("events.json", "json")
events.printSchema()

print(events.unnest().toDF().columns)

coll = Relationalize.apply(frame=events, staging_path=f"{BASE}/tmp/", name="root")
print(list(coll.keys()))          # root, root_items, root_tags
for k in coll.keys():
    print("----", k); coll[k].printSchema()

root, items = coll["root"], coll["root_items"]
# root.items holds the foreign key; root_items.id is the matching key
ev_items = Join.apply(root, items, "items", "id")
ev_items.toDF().select("event_id", "`items.val.sku`", "`items.val.qty`").show()

unboxed = Unbox.apply(frame=events, path="payload", format="json")
unboxed.printSchema()
unboxed.unnest().toDF().select("event_id", "`payload.device`", "`payload.version`").show()
```

**Expected**
- Collection keys: `root`, `root_items`, `root_tags`.
- `root_items` has columns `id`, `index`, `items.val.sku`, `items.val.qty`.
- The joined result has 3 rows (event 1 has two items, event 2 has one, event 3 has none and drops out of the inner join).
- After `Unbox`, `payload` is a struct with `device` and `version`.

**Concept:** `Relationalize` turns nested arrays into separate relational tables linked by generated keys, which is how Glue prepares nested JSON for relational targets. `Unbox` parses a string column holding serialized JSON.
</details>

---

## Module 5: Join, Map, Filter

### Data

```python
write_text("order_items.csv", """
    item_id,order_id,sku,qty,unit_price
    1,1001,S1,2,100.00
    2,1001,S2,1,50.50
    3,1002,S9,1,10.00
    4,1003,S1,1,99.99
    5,1005,S3,5,100.00
""")

write_text("products.csv", """
    sku,product_name,category
    S1,Keyboard,Accessories
    S2,Mouse,Accessories
    S3,Monitor,Displays
""")
```

Note that `S9` does not exist in `products.csv`.

### Exercise 5

1. Read both files with `read_csv_str` and cast `qty` to long and `unit_price` to double with `ApplyMapping`.
2. Rename `products.sku` to `p_sku` (this avoids the duplicate-key-column quirk in Glue joins).
3. Inner `Join` items to products and drop `p_sku`.
4. Use `Map` to add `line_total = qty * unit_price`.
5. Use `Filter` to keep only lines where `qty > 1`.
6. How many items were lost in the join, and why?

<details><summary>Solution</summary>

```python
items = read_csv_str("order_items.csv")
items = ApplyMapping.apply(frame=items, mappings=[
    ("item_id", "string", "item_id", "long"),
    ("order_id", "string", "order_id", "long"),
    ("sku", "string", "sku", "string"),
    ("qty", "string", "qty", "long"),
    ("unit_price", "string", "unit_price", "double"),
])
products = read_csv_str("products.csv")
products = RenameField.apply(products, "sku", "p_sku")

joined = Join.apply(items, products, ["sku"], ["p_sku"])
joined = DropFields.apply(joined, ["p_sku"])

def add_total(rec):
    rec["line_total"] = rec["qty"] * rec["unit_price"]
    return rec

with_total = Map.apply(frame=joined, f=add_total)
with_total.toDF().show()

multi = Filter.apply(frame=with_total, f=lambda r: r["qty"] > 1)
multi.toDF().show()
print(items.count(), joined.count())
```

**Expected:** `items.count()` = 5, `joined.count()` = 4 (item 3 with SKU `S9` has no product and is dropped by the inner join). `line_total` for item 1 is 200.0. `multi` has 2 rows (items 1 and 5).
</details>

---

## Module 6: DynamicFrame and Spark DataFrame conversion

### Data

```python
write_text("sales.csv", """
    sale_id,region,product,units,price,sale_date
    1,EU,Keyboard,10,25.0,2024-02-01
    2,EU,Mouse,5,15.0,2024-02-01
    3,US,Keyboard,7,26.0,2024-02-02
    4,US,Monitor,2,180.0,2024-02-02
    5,APAC,Mouse,12,14.0,2024-02-03
    6,APAC,Keyboard,3,24.0,2024-02-03
    7,US,Mouse,9,15.5,2024-02-04
    8,EU,Monitor,1,190.0,2024-02-04
""")

write_text("region_targets.csv", """
    region,target
    EU,500
    US,600
""")
```

`APAC` deliberately has no target.

### Exercise 6

1. Read `sales.csv` as strings, cast `units` to int and `price` to double using Spark.
2. Add `revenue = units * price`.
3. Using a **window function** (Spark only), rank products by revenue within each region.
4. Left-join `region_targets` (as a DataFrame) and compute `revenue_vs_target`.
5. Convert the result back to a DynamicFrame with `fromDF` and run a Glue transform on it (`DropFields` on `sale_id`).
6. Register a temp view and run the same aggregation with `spark.sql`.

<details><summary>Solution</summary>

```python
from pyspark.sql.window import Window

df = read_csv_str("sales.csv").toDF()
df = (df.withColumn("units", F.col("units").cast("int"))
        .withColumn("price", F.col("price").cast("double"))
        .withColumn("revenue", F.col("units") * F.col("price")))

w = Window.partitionBy("region").orderBy(F.desc("revenue"))
ranked = df.withColumn("rank_in_region", F.rank().over(w))
ranked.show()

targets = spark.read.option("header", True).option("inferSchema", True) \
               .csv(f"file://{BASE}/data/region_targets.csv")
by_region = df.groupBy("region").agg(F.sum("revenue").alias("revenue"))
cmp = by_region.join(targets, "region", "left") \
               .withColumn("revenue_vs_target", F.col("revenue") - F.col("target"))
cmp.show()

dyf = DynamicFrame.fromDF(ranked, glueContext, "ranked")
dyf = DropFields.apply(dyf, ["sale_id"])
dyf.printSchema()

df.createOrReplaceTempView("sales")
spark.sql("SELECT region, SUM(revenue) AS revenue FROM sales GROUP BY region ORDER BY region").show()
```

**Expected:** revenue by region: APAC 240.0, EU 515.0, US 681.5. `revenue_vs_target` is 15.0 for EU and 81.5 for US; `APAC` has a null `target` and null `revenue_vs_target` after the left join.

**Rule of thumb:** use DynamicFrames for Glue-native transforms, schema flexibility, and Glue sinks; switch to DataFrames for joins with more control, window functions, aggregations, and SQL. Convert back with `fromDF` before writing to Glue sinks if you need DynamicFrame features.
</details>

---

## Module 7: SplitFields, SplitRows, DropNullFields

### Data

```python
write_text("sensors.json", """
    {"sensor_id":"S1","temp":21.5,"humidity":40,"location":"lab","note":null}
    {"sensor_id":"S2","temp":29.0,"humidity":35,"location":"roof","note":null}
    {"sensor_id":"S3","temp":null,"humidity":55,"location":"lab","note":null}
    {"sensor_id":"S4","temp":31.2,"humidity":null,"location":"roof","note":null}
    {"sensor_id":"S5","temp":18.4,"humidity":60,"location":"basement","note":null}
""")
```

### Exercise 7

1. Read `sensors.json`. Apply `DropNullFields` and compare the schemas before and after (which column disappears?).
2. `SplitFields`: put `temp` and `humidity` (plus the key `sensor_id`) in one frame called `measures`, and everything else in `meta`.
3. `SplitRows`: split into `hot` (`temp > 25`) and `normal` (the rest).
4. Which frame do the rows with a null `temp` end up in, and why?

<details><summary>Solution</summary>

```python
s = read_dyf("sensors.json", "json")
s.printSchema()

s_nn = DropNullFields.apply(s)
s_nn.printSchema()            # 'note' is gone (all values null)

parts = SplitFields.apply(s, paths=["sensor_id", "temp", "humidity"],
                          name1="measures", name2="meta")
print(list(parts.keys()))
parts["measures"].show(); parts["meta"].show()

rows = SplitRows.apply(s, comparison_dict={"temp": {">": 25}},
                       name1="hot", name2="normal")
rows["hot"].show(); rows["normal"].show()
```

**Expected**
- `DropNullFields` removes `note` (every value is null). It removes fields where **all** values are null, not individual null values.
- `hot` has S2 and S4; `normal` has S1, S3, S5. The row with a null `temp` fails the `> 25` comparison, so it lands in `normal`.
- `measures` has `sensor_id`, `temp`, `humidity`; `meta` has `location` and `note`.
</details>

---

## Module 8: Writing Parquet and partitioning

### Data

```python
write_text("web_events.csv", """
    event_id,user_id,event_type,event_date,duration_ms
    1,U1,view,2024-03-01,1200
    2,U2,click,2024-03-01,300
    3,U1,purchase,2024-03-01,5000
    4,U3,view,2024-03-02,900
    5,U2,view,2024-03-02,1500
    6,U4,click,2024-03-03,250
    7,U1,view,2024-03-03,800
    8,U3,purchase,2024-03-03,4200
""")
```

### Exercise 8

1. Read as strings, cast `duration_ms` to long.
2. Write to `output/web_events_parquet` as **glueparquet** (snappy), partitioned by `event_date`. Print the resulting folder tree.
3. Read the output back with Spark. Is `event_date` present as a column? Filter on one date and call `explain()` to find `PartitionFilters`.
4. Run the write **again** without clearing the folder and count rows. What happened?
5. Write a non-partitioned copy to `output/web_events_flat` with plain `parquet` and compare the file layout.

<details><summary>Solution</summary>

```python
ev = read_csv_str("web_events.csv")
ev = ev.resolveChoice(specs=[("duration_ms", "cast:long")])

write_dyf(ev, "web_events_parquet", "glueparquet",
          conn_opts={"partitionKeys": ["event_date"]}, compression="snappy")
tree("output/web_events_parquet")

back = spark.read.parquet(f"file://{BASE}/output/web_events_parquet")
back.printSchema()
print(back.count())
back.filter("event_date = '2024-03-02'").explain()

# Second write appends
write_dyf(ev, "web_events_parquet", "glueparquet",
          conn_opts={"partitionKeys": ["event_date"]}, compression="snappy")
print(spark.read.parquet(f"file://{BASE}/output/web_events_parquet").count())   # 16

write_dyf(ev, "web_events_flat", "parquet")
tree("output/web_events_flat")
```

**Expected**
- Folders `event_date=2024-03-01/`, `event_date=2024-03-02/`, `event_date=2024-03-03/` each containing `.parquet` files.
- `event_date` is restored as a column on read (inferred from the folder names, so it may come back as a date or string depending on Spark settings).
- The `explain()` plan shows a `PartitionFilters` entry, meaning only one folder is read.
- After the second write the count is **16**: Glue sinks append. To overwrite, delete the folder first or use `df.write.mode("overwrite")` from Spark.
- `glueparquet` is Glue's optimized writer with schema-on-the-fly support; `parquet` is the standard writer.
</details>

---

## Module 9: Writing CSV/JSON, compression and file grouping

### Data

```python
write_text("app_logs.json", """
    {"ts":"2024-04-01T10:00:00","level":"INFO","service":"api","msg":"started"}
    {"ts":"2024-04-01T10:00:05","level":"WARN","service":"api","msg":"slow query"}
    {"ts":"2024-04-01T10:01:00","level":"ERROR","service":"db","msg":"timeout"}
    {"ts":"2024-04-01T10:02:10","level":"INFO","service":"web","msg":"GET /"}
    {"ts":"2024-04-01T10:03:00","level":"ERROR","service":"api","msg":"500 returned"}
""")
```

Plus a larger synthetic set generated in the exercise so compression differences are visible.

### Exercise 9

1. Read `app_logs.json` and write it as **CSV** with pipe separator, header, and gzip compression.
2. Write it as **JSON** with gzip compression.
3. Read the gzip CSV back (Glue should decompress transparently) and confirm 5 rows.
4. Generate 200,000 synthetic rows with `spark.range`, write the same data as `snappy` parquet, `gzip` parquet, and gzip CSV. Compare file sizes with `tree()`.
5. Control the number of output files: write the synthetic data with `repartition(1)` and then `repartition(4)` and count files.
6. Read with file grouping options (`groupFiles`, `groupSize`) on the folder with many small files.

<details><summary>Solution</summary>

```python
logs = read_dyf("app_logs.json", "json")

write_dyf(logs, "logs_csv_gz", "csv",
          conn_opts={"compression": "gzip"}, separator="|", writeHeader=True)
write_dyf(logs, "logs_json_gz", "json", conn_opts={"compression": "gzip"})
tree("output/logs_csv_gz"); tree("output/logs_json_gz")

back = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [f"file://{BASE}/output/logs_csv_gz"]},
    format="csv", format_options={"withHeader": True, "separator": "|"})
print(back.count())      # 5

big_df = spark.range(200000).select(
    F.col("id"),
    (F.col("id") % 100).alias("bucket"),
    F.concat(F.lit("user_"), (F.col("id") % 5000).cast("string")).alias("user"),
    F.rand().alias("value"))
big = DynamicFrame.fromDF(big_df, glueContext, "big")

write_dyf(big, "big_pq_snappy", "glueparquet", compression="snappy")
write_dyf(big, "big_pq_gzip",   "glueparquet", compression="gzip")
write_dyf(big, "big_csv_gz",    "csv", conn_opts={"compression": "gzip"}, writeHeader=True)
for d in ["big_pq_snappy", "big_pq_gzip", "big_csv_gz"]:
    print("==", d); tree(f"output/{d}")

one  = DynamicFrame.fromDF(big_df.repartition(1), glueContext, "one")
four = DynamicFrame.fromDF(big_df.repartition(4), glueContext, "four")
write_dyf(one,  "big_one_file",   "glueparquet")
write_dyf(four, "big_four_files", "glueparquet")
tree("output/big_one_file"); tree("output/big_four_files")

grouped = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [f"file://{BASE}/output/big_four_files"],
                        "groupFiles": "inPartition", "groupSize": "1048576"},
    format="parquet")
print(grouped.count())   # 200000
```

**Expected**
- Output files end in `.csv.gz` / `.json.gz`; the logs CSV round-trips with 5 rows.
- gzip parquet is usually smaller than snappy parquet; both are much smaller than gzip CSV for this data. (Snappy is faster, gzip is smaller.)
- File count follows the number of Spark partitions at write time: 1 file vs about 4 files.
- `groupFiles` lets Glue combine many small files into fewer read tasks (check the Spark UI at port 4040 for task counts).
</details>

---

## Module 10: Glue job script structure and spark-submit

Notebooks are for exploration. A real Glue job is a script with `Job.init` ... `job.commit()` and parameters from `getResolvedOptions`.

### Data

Uses `orders.csv` from Module 1.

### Exercise 10

1. Write the script `BASE/jobs/orders_job.py` (cell below creates it) that:
   - reads `INPUT_PATH` as CSV, resolves `amount` to double, filters nulls,
   - writes parquet to `OUTPUT_PATH`.
2. Open a terminal in the container and run it with `spark-submit`, passing `--JOB_NAME`, `--INPUT_PATH`, `--OUTPUT_PATH`.
3. Verify the output from the notebook.
4. Run it a second time. Is anything skipped (job bookmarks)? Why or why not locally?

```python
script = r'''
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.transforms import *
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "INPUT_PATH", "OUTPUT_PATH"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

orders = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [args["INPUT_PATH"]]},
    format="csv", format_options={"withHeader": True},
    transformation_ctx="orders_src")

orders = orders.resolveChoice(specs=[("amount", "cast:double")],
                              transformation_ctx="orders_resolved")
orders = Filter.apply(frame=orders, f=lambda r: r["amount"] is not None,
                      transformation_ctx="orders_filtered")

glueContext.write_dynamic_frame.from_options(
    frame=orders, connection_type="s3",
    connection_options={"path": args["OUTPUT_PATH"]},
    format="glueparquet", format_options={"compression": "snappy"},
    transformation_ctx="orders_sink")

print("rows written:", orders.count())
job.commit()
'''
with open(f"{BASE}/jobs/orders_job.py", "w") as f:
    f.write(script)
print("saved")
```

<details><summary>Solution</summary>

Open a terminal and attach to the container (use your own container name, shown by `docker ps`):

```bash
docker exec -it glue_jupyter_lab bash
```

Inside the container:

```bash
spark-submit /home/glue_user/workspace/glue-lab/jobs/orders_job.py \
  --JOB_NAME orders_job \
  --INPUT_PATH file:///home/glue_user/workspace/glue-lab/data/orders.csv \
  --OUTPUT_PATH file:///home/glue_user/workspace/glue-lab/output/orders_job_out
```

(The image also ships `gluesparksubmit`, which does the same with Glue library setup. Either works for this lab.)

Verify in the notebook:

```python
print(spark.read.parquet(f"file://{BASE}/output/orders_job_out").count())   # 3
tree("output/orders_job_out")
```

**Expected:** 3 rows. The log shows `rows written: 3`.

**Bookmarks:** the `transformation_ctx` arguments are what bookmarks key on in AWS. Locally, bookmark state is stored in the Glue service, so nothing persists and the second run reprocesses everything and appends a second set of files. Keep the `transformation_ctx` values in your scripts so they behave correctly when deployed.

**Parameter notes:** `--JOB_NAME` is required by `Job.init`. Custom parameters (`--INPUT_PATH`) are resolved with `getResolvedOptions`. Optional parameters can be checked with `'--FLAG' in sys.argv`.
</details>

---

## Module 11: Custom transforms, error records, mergeDynamicFrames

### Data

```python
write_text("payments.csv", """
    payment_id,order_id,amount,method
    P1,1001,250.50,CARD
    P2,1002,N/A,Card
    P3,1003,99.99,UPI
    P4,1004,,cash
    P5,1005,500,  card
""")

write_text("payments_updates.csv", """
    payment_id,order_id,amount,method
    P2,1002,75.00,Card
    P6,1006,40.00,UPI
""")
```

### Exercise 11

1. Read `payments.csv` as strings.
2. Create a **custom transform** `normalize_method` that trims and lowercases a column (null becomes `"unknown"`), attach it to `DynamicFrame`, and call it as `frame.normalize_method("method")`.
3. Use `Map` to add `amount_num = float(amount)`. Some records will fail. Print `errorsCount()` and show the error records with `errorsAsDynamicFrame()`.
4. Make the stage strict: pass `stageThreshold=1` to `Map` and catch the failure.
5. Use `mergeDynamicFrames` to apply `payments_updates.csv` to `payments.csv` on `payment_id`. Which rows are updated and which are inserted?

<details><summary>Solution</summary>

```python
pay = read_csv_str("payments.csv")

def normalize_method(self, col_name):
    def f(rec):
        v = rec[col_name]
        rec[col_name] = v.strip().lower() if v else "unknown"
        return rec
    return Map.apply(frame=self, f=f)

DynamicFrame.normalize_method = normalize_method

pay = pay.normalize_method("method")
pay.toDF().show()

def to_amount(rec):
    rec["amount_num"] = float(rec["amount"])      # fails for "N/A" and null
    return rec

mapped = Map.apply(frame=pay, f=to_amount)
print("errors:", mapped.errorsCount())
mapped.errorsAsDynamicFrame().toDF().show(truncate=False)
print("good rows:", mapped.count())

try:
    strict = Map.apply(frame=pay, f=to_amount, stageThreshold=1)
    strict.count()
except Exception as e:
    print("Strict stage failed as expected:", type(e).__name__)

upd = read_csv_str("payments_updates.csv")
merged = pay.mergeDynamicFrames(stage_dynamic_frame=upd, primary_keys=["payment_id"])
merged.toDF().orderBy("payment_id").show()
```

**Expected**
- After `normalize_method`, methods are `card`, `card`, `upi`, `cash`, `card`.
- `errorsCount()` reports the failed records (the `N/A` row and the empty-amount row); the other rows are in `mapped`.
- The strict version raises once errors exceed the threshold.
- Merge result: P2 is **updated** (amount 75.00), P6 is **inserted**, others unchanged. Total 6 rows.

**Note:** the `mergeDynamicFrames` update takes the staging record when keys match. Note that the staging frame's `method` is not normalized, so normalize after merge if you need consistency.

**Concept:** error records let a job keep going while you inspect bad data; thresholds decide when the job should fail instead. Custom transforms are a clean way to share reusable logic across scripts.
</details>

---

## Module 12: Capstone, raw to curated pipeline

### Data

This module reuses `orders.csv`, `customers.json` (Module 1) and `order_items.csv`, `products.csv` (Module 5). If you restarted from scratch, re-run those data cells first.

### Goal

Build a pipeline that produces one curated, partitioned Parquet dataset with one row per **valid order line**, enriched with customer city and product details.

### Steps

1. **Extract:** read all four sources.
2. **Clean orders:** cast `amount` to double, drop rows with null amount (invalid orders).
3. **Flatten customers:** project `customer_id`, `name`, and `address.city` as `city`.
4. **Enrich items:** cast types, join to products (drop lines with unknown SKUs).
5. **Combine:** join cleaned orders to customers (on `customer_id`) and to enriched items (on `order_id`).
6. **Derive:** `line_total = qty * unit_price`.
7. **Load:** write glueparquet partitioned by `city` to `output/curated_order_lines`.
8. **Validate:** read back with Spark, check counts and revenue by city.
9. **Bonus:** write the rejected orders (null/invalid amount) to `output/rejected_orders` as JSON.

<details><summary>Solution</summary>

```python
# 1. Extract (strings for deterministic typing)
orders_raw = read_csv_str("orders.csv")
customers  = read_dyf("customers.json", "json")
items_raw  = read_csv_str("order_items.csv")
products   = read_csv_str("products.csv")

# 2. Clean orders
orders = ApplyMapping.apply(frame=orders_raw, mappings=[
    ("order_id", "string", "order_id", "long"),
    ("customer_id", "string", "customer_id", "string"),
    ("amount", "string", "amount", "string"),
    ("order_date", "string", "order_date", "string"),
    ("status", "string", "status", "string"),
])
orders = orders.resolveChoice(specs=[("amount", "cast:double")])

# A failed/blank cast may leave the field absent from the DynamicRecord.
valid_orders = Filter.apply(orders, f=lambda r: r.get("amount") is not None)
rejected_orders = Filter.apply(orders, f=lambda r: r.get("amount") is None)

# 3. Flatten customers
cust = ApplyMapping.apply(frame=customers, mappings=[
    ("customer_id", "string", "c_customer_id", "string"),
    ("name", "string", "customer_name", "string"),
    ("address.city", "string", "city", "string"),
])

# 4. Enrich items
items = ApplyMapping.apply(frame=items_raw, mappings=[
    ("item_id", "string", "item_id", "long"),
    ("order_id", "string", "i_order_id", "long"),
    ("sku", "string", "sku", "string"),
    ("qty", "string", "qty", "long"),
    ("unit_price", "string", "unit_price", "double"),
])
products = RenameField.apply(products, "sku", "p_sku")
items_p = Join.apply(items, products, ["sku"], ["p_sku"])
items_p = DropFields.apply(items_p, ["p_sku"])

# 5. Combine
oc = Join.apply(valid_orders, cust, ["customer_id"], ["c_customer_id"])
full = Join.apply(oc, items_p, ["order_id"], ["i_order_id"])
full = DropFields.apply(full, ["c_customer_id", "i_order_id"])

# 6. Derive
def add_total(rec):
    rec["line_total"] = rec["qty"] * rec["unit_price"]
    return rec
curated = Map.apply(frame=full, f=add_total)
curated.printSchema()

# 7. Load
write_dyf(curated, "curated_order_lines", "glueparquet",
          conn_opts={"partitionKeys": ["city"]}, compression="snappy")
tree("output/curated_order_lines")

# 8. Validate
chk = spark.read.parquet(f"file://{BASE}/output/curated_order_lines")
print("rows:", chk.count())
chk.groupBy("city").agg(F.sum("line_total").alias("revenue")).orderBy("city").show()

# 9. Bonus: rejects
write_dyf(rejected_orders, "rejected_orders", "json")
print(spark.read.json(f"file://{BASE}/output/rejected_orders").count())   # 2
```

**Expected**
- `rows: 4` (items for orders 1001 (2 lines), 1003, 1005; item for order 1002 is dropped because the order is invalid and its SKU `S9` is unknown).
- Revenue by city: **Delhi 500.0**, **Pune 350.49**.
- Folders `city=Delhi/` and `city=Pune/` exist.
- 2 rejected orders (1002 with empty amount, 1004 with `abc`). The `amount` field may be absent from these records after `resolveChoice`, so the filters use `r.get("amount")` rather than `r["amount"]`.

**Why column renames before joins:** Glue joins keep both key columns, so renaming one side (`c_customer_id`, `i_order_id`, `p_sku`) avoids duplicate-name problems.
</details>

---

## Appendix A: What does not work (or behaves differently) in the local container

| Feature | Local behavior |
|---|---|
| Glue Data Catalog (`from_catalog`, `getSource`) | Needs real AWS credentials and network access to the catalog in your account/region |
| Crawlers | Not available locally; they are a Glue service feature |
| Job bookmarks | State lives in the Glue service; locally every run behaves like a first run |
| S3 reads/writes | Need `~/.aws` mounted and credentials (`-e AWS_PROFILE=...`); local `file://` paths are used in this lab instead |
| Glue Studio visual editor, triggers, workflows, scheduling | Service-side only |
| Job metrics, CloudWatch logs | Not emitted; use the Spark UI (port 4040) and container logs |

### Optional: Data Catalog access

If you want to try `from_catalog`, mount credentials and pick a profile:

```bash
-v ~/.aws:/home/glue_user/.aws -e AWS_PROFILE=myprofile -e AWS_REGION=us-east-1
```

```python
dyf = glueContext.create_dynamic_frame.from_catalog(
    database="my_db", table_name="my_table", transformation_ctx="src")
```

This reads real catalog metadata and S3 data in your AWS account and may incur cost.

## Appendix B: Quick reference of transforms used

`create_dynamic_frame.from_options`, `write_dynamic_frame.from_options`, `printSchema`, `count`, `show`, `unnest`, `resolveChoice`, `Filter`, `Map`, `ApplyMapping`, `RenameField`, `DropFields`, `SelectFields`, `Relationalize`, `Unbox`, `Join`, `SplitFields`, `SplitRows`, `DropNullFields`, `toDF` / `fromDF`, `mergeDynamicFrames`, `errorsCount` / `errorsAsDynamicFrame`, `getResolvedOptions`, `Job.init` / `job.commit`.

## Appendix C: Troubleshooting

- **Kernel cannot see files:** confirm the volume mount and that `BASE` matches `/home/glue_user/workspace/...` inside the container, not your host path.
- **`file://` path errors:** use the Spark-reader fallback from Module 0, or drop the `file://` prefix.
- **Port 8888 busy:** change the host side of the mapping (`-p 8890:8888`) and update the Jupyter URL in Cursor.
- **Schema looks different from what is shown here:** type inference can vary by Glue version. Use `read_csv_str` plus explicit `ApplyMapping`/`resolveChoice` for deterministic behavior.
- **Output appended twice:** Glue sinks append. Delete the output folder between reruns.

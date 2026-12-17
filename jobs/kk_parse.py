"""Turns raw feed lines into staged rows (kk_sink.STAGE_COLUMNS), all as text.

The same rules exist in plain Python in kk_rules.py; reconcile.py re-derives
every row with that copy and fails on any difference, so the two cannot drift
apart silently. Findings referenced as F-nn are in data_findings.md.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# 12 documented columns plus the optional ab_variant (F-09). Reading every line
# as text and parsing it here, rather than letting the CSV reader apply a
# header, is what stops a header-less file losing its first row (F-03).
_CSV_SCHEMA = ", ".join(f"c{i} STRING" for i in range(13))

CANONICAL_CATEGORY = {
    "phones and accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}

# F-05: one business event, several spellings. Keys are the spelling lowercased
# with non-letters removed.
EVENT_TYPE = {
    "view": "view", "pageview": "view", "productview": "view",
    "addtocart": "cart_add", "cartadd": "cart_add",
    "purchase": "purchase", "checkout": "purchase",
}

FUTURE_TOLERANCE_S = 300  # an event may not claim to happen after its file landed (+5 min clock slack)


def _lookup(key: Column, mapping: dict) -> Column:
    expr = None
    for k, v in mapping.items():
        expr = (F.when(key == k, F.lit(v)) if expr is None else expr.when(key == k, F.lit(v)))
    return expr


def _ts_text(c: Column) -> Column:
    return F.date_format(c, "yyyy-MM-dd HH:mm:ss.SSSSSSxxx")


def parse(lines: DataFrame) -> DataFrame:
    """lines: value (one raw line), source_file, landed_ts."""
    v = F.col("value")
    kind = (F.when(F.trim(v) == "", "blank")
            .when(v.startswith("event_id,"), "header")
            .otherwise("data"))
    # quoted fields may hold commas ("Accra, Greater Accra"); blank them before counting
    n_fields = F.size(F.split(F.regexp_replace(v, '"[^"]*"', "q"), ",", -1))
    p = F.from_csv(v, _CSV_SCHEMA)

    event_id = F.trim(p["c0"])
    t = F.trim(p["c1"])
    event_time = F.coalesce(
        F.when(t.rlike(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"),
               F.try_to_timestamp(t, F.lit("yyyy-MM-dd HH:mm:ss"))),
        F.when(t.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}$"),
               F.try_to_timestamp(t, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX"))),
        F.when(t.rlike(r"^\d{12,13}$"), F.timestamp_millis(t.try_cast("long"))),
        F.when(t.rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"),
               F.try_to_timestamp(t, F.lit("dd/MM/yyyy HH:mm"))),
    )
    time_flag = (F.when(t.rlike(r"T.*[+-]\d{2}:\d{2}$"), "time_iso_offset")
                 .when(t.rlike(r"^\d{12,13}$"), "time_epoch_ms")
                 .when(t.rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"), "time_minute_precision"))

    event_type = _lookup(F.lower(F.regexp_replace(p["c6"], "[^A-Za-z]", "")), EVENT_TYPE)
    cat_key = F.lower(F.trim(F.regexp_replace(F.regexp_replace(p["c5"], "&", "and"), r"\s+", " ")))
    category = _lookup(cat_key, CANONICAL_CATEGORY)

    quantity = F.trim(p["c7"]).try_cast("int")
    currency = F.trim(p["c9"])
    price_raw = F.trim(p["c8"])
    # F-07: text such as "GHS 240.00" or "1,240.00" never matches the product's
    # real price (0 of 90 rows), so only a plain number is trusted as a price.
    price_num = F.when(price_raw.rlike(r"^[0-9]+(\.[0-9]+)?$"), price_raw.try_cast("decimal(14,2)"))
    # F-06: about 1 row in 90 gives the price in pesewas, marked by currency GHp
    # try_cast: Spark 4 runs in ANSI mode, where a plain cast that overflows fails the batch
    unit_price = F.when(currency == "GHp", (price_num / 100).try_cast("decimal(12,2)")) \
                  .otherwise(price_num.try_cast("decimal(12,2)"))

    product_id = F.trim(p["c4"]).try_cast("int")
    session_id = F.nullif(F.trim(p["c2"]), F.lit(""))
    customer_id = F.nullif(F.trim(p["c3"]), F.lit(""))
    city_raw = p["c11"]
    city = F.trim(F.split(city_raw, ",").getItem(0))

    landed = F.col("landed_ts")
    reject = (
        F.when(kind != "data", F.lit(None))
        .when(n_fields < 12, "truncated_row")
        .when(n_fields > 13, "too_many_fields")
        .when(event_id.isNull() | ~event_id.rlike(r"^e-[0-9a-f]{13}$"), "bad_event_id")
        .when(event_time.isNull(), "bad_event_time")
        .when(event_time > landed + F.expr(f"INTERVAL {FUTURE_TOLERANCE_S} SECONDS"), "future_event_time")
        .when(event_type.isNull(), "unknown_event_type")
        .when(category.isNull(), "unknown_category")
        .when(quantity.isNull() | (quantity <= 0), "bad_quantity")
        .when(~currency.isin("GHS", "GHp") | currency.isNull(), "unknown_currency")
    )
    flags = F.concat_ws(",", F.array(
        time_flag,
        F.when(cat_key.isNotNull() & (p["c5"] != category), "category_respelled"),
        F.when(currency == "GHp", "price_in_pesewas"),
        F.when(price_raw.isNotNull() & price_num.isNull(), "price_not_a_number"),
        F.when(price_num.isNull(), "price_missing"),
        F.when(product_id.isNull(), "product_missing"),
        F.when(session_id.isNull(), "session_missing"),
        F.when(city_raw != city, "city_trimmed"),
        F.when(n_fields == 13, "extra_column"),
    ))

    return lines.select(
        F.col("source_file"),
        _ts_text(landed).alias("landed_at"),
        v.alias("raw_line"),
        kind.alias("line_kind"),
        reject.alias("reject_reason"),
        event_id.alias("event_id"),
        _ts_text(event_time).alias("event_time"),
        event_type.alias("event_type"),
        category.alias("category"),
        session_id.alias("session_id"),
        customer_id.alias("customer_id"),
        product_id.cast("string").alias("product_id"),
        quantity.cast("string").alias("quantity"),
        unit_price.cast("string").alias("unit_price_ghs"),
        F.trim(p["c10"]).alias("device"),
        city.alias("city"),
        flags.alias("dq_flags"),
        p["c6"].alias("source_event_type"),
        p["c1"].alias("source_event_time"),
        p["c5"].alias("source_category"),
        p["c8"].alias("source_price"),
        p["c9"].alias("source_currency"),
    )

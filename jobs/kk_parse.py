"""Turns raw feed lines into staged rows (kk_sink.STAGE_COLUMNS), all as text.

Where it sits in the pipeline:
    CSV file lands -> Spark reads each line (stream_events.py) -> THIS FILE cleans
    and checks every line -> kk_sink.py writes the result to PostgreSQL.

Who calls it: stream_events.py calls parse() once for every micro-batch.
A micro-batch is the small slice of new lines Spark collects every few seconds.

The code here describes the cleaning as Spark "Column expressions". A Column
expression is not a value. It is a recipe that Spark runs later, in parallel,
on every row. That is why you will see F.when(...) instead of Python if/else.
(F is short for pyspark.sql.functions, imported below.)

The same rules exist in plain Python in kk_rules.py; reconcile.py re-derives
every row with that copy and fails on any difference, so the two cannot drift
apart silently. Findings referenced as F-nn are in data_findings.md.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# 12 documented columns plus the optional ab_variant (F-09). Reading every line
# as text and parsing it here, rather than letting the CSV reader apply a
# header, is what stops a header-less file losing its first row (F-03).
# The next line builds the text "c0 STRING, c1 STRING, ... c12 STRING". The
# f-string puts each number i into the text, and the generator inside
# join() makes one piece per number from 0 to 12.
_CSV_SCHEMA = ", ".join(f"c{i} STRING" for i in range(13))

# Lookup table (a Python dict: "key": "value"). The key is the lowercased
# spelling we may see in the feed; the value is the one official spelling.
CANONICAL_CATEGORY = {
    "phones and accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}

# F-05: one business event, several spellings. Keys are the spelling lowercased
# with non-letters removed. For example "Add-To-Cart" becomes "addtocart",
# which maps to the single official name "cart_add".
EVENT_TYPE = {
    "view": "view", "pageview": "view", "productview": "view",
    "addtocart": "cart_add", "cartadd": "cart_add",
    "purchase": "purchase", "checkout": "purchase",
}

FUTURE_TOLERANCE_S = 300  # an event may not claim to happen after its file landed (+5 min clock slack)


def _lookup(key: Column, mapping: dict) -> Column:
    """Builds a Spark "translate this value using a table" expression.

    Why it exists: Spark cannot read a Python dict directly inside a column
    expression, so we turn the dict into a chain of
    CASE WHEN key = 'a' THEN 'x' WHEN key = 'b' THEN 'y' ... END.

    Goes in: key, a Column holding the text to look up (e.g. "addtocart");
    mapping, a dict such as EVENT_TYPE.
    Comes out: a Column holding the matching value ("cart_add"), or null when
    the key is not in the dict. Null is how later code spots an unknown value.
    Side effects: none. Nothing runs until Spark executes the batch.
    """
    expr = None
    # "for k, v in mapping.items()" unpacks each dict entry into key k and value v.
    for k, v in mapping.items():
        # First time round there is no chain yet, so start one with F.when.
        # After that, add another .when(...) link onto the chain.
        expr = (F.when(key == k, F.lit(v)) if expr is None else expr.when(key == k, F.lit(v)))
    return expr


def _ts_text(c: Column) -> Column:
    """Turns a timestamp Column into text, e.g. "2026-12-19 10:00:05.123000+00:00".

    Why it exists: every staged value travels as text (see kk_sink.py), and
    PostgreSQL converts it back to a real timestamp. This fixes one format.
    Goes in: a timestamp Column. Comes out: a text Column. No side effects.
    """
    return F.date_format(c, "yyyy-MM-dd HH:mm:ss.SSSSSSxxx")


def parse(lines: DataFrame) -> DataFrame:
    """Cleans and checks every raw line. This is the whole job of the file.

    Goes in: a Spark DataFrame (a table of rows) with three columns:
      value       - one raw line of the CSV file, as text
      source_file - the name of the file the line came from
      landed_ts   - when that file landed in the folder
    Comes out: a DataFrame with the 22 columns named in kk_sink.STAGE_COLUMNS.
    Each input line gives exactly one output row. Bad lines are NOT dropped:
    they get a reject_reason so the sink can quarantine them and nothing is lost.
    Side effects: none here. Spark runs the recipe later; it writes nothing.

    Each output row says what kind of line it was (line_kind: blank, header or
    data), why it was rejected if it was (reject_reason), the cleaned fields,
    and dq_flags (data-quality notes about things we repaired, e.g. a price
    given in pesewas). The "source_*" columns keep the original untouched text.
    """
    v = F.col("value")
    # Work out what sort of line this is. F.when(...).when(...).otherwise(...)
    # reads like if / elif / else.
    kind = (F.when(F.trim(v) == "", "blank")
            .when(v.startswith("event_id,"), "header")
            .otherwise("data"))
    # quoted fields may hold commas ("Accra, Greater Accra"); blank them before counting
    # The regex '"[^"]*"' means: a quote, then any run of non-quote characters,
    # then a closing quote. Each such quoted piece is replaced by the letter q,
    # so splitting on commas then counts real column separators only.
    n_fields = F.size(F.split(F.regexp_replace(v, '"[^"]*"', "q"), ",", -1))
    # from_csv splits the line into columns c0..c12, using the schema above.
    # p["c0"] later means "the first column of this line".
    p = F.from_csv(v, _CSV_SCHEMA)

    event_id = F.trim(p["c0"])
    t = F.trim(p["c1"])
    # The time column arrives in four different shapes (F-04). Try each shape in
    # turn; coalesce keeps the first answer that is not null. Each branch only
    # fires when the regex says the text has that shape, then converts it.
    # (rlike = "matches this regex"; \d means a digit; {4} means exactly four.)
    event_time = F.coalesce(
        # shape 1: 2026-12-19 10:00:00
        F.when(t.rlike(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"),
               F.try_to_timestamp(t, F.lit("yyyy-MM-dd HH:mm:ss"))),
        # shape 2: 2026-12-19T10:00:00+00:00 (ISO with a time-zone offset)
        F.when(t.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}$"),
               F.try_to_timestamp(t, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX"))),
        # shape 3: 12 or 13 digits, milliseconds since 1 January 1970 (epoch)
        F.when(t.rlike(r"^\d{12,13}$"), F.timestamp_millis(t.try_cast("long"))),
        # shape 4: 19/12/2026 10:00 (day first, no seconds)
        F.when(t.rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"),
               F.try_to_timestamp(t, F.lit("dd/MM/yyyy HH:mm"))),
    )
    # A data-quality note for each unusual time shape. A plain shape-1 time
    # gets no note (null).
    time_flag = (F.when(t.rlike(r"T.*[+-]\d{2}:\d{2}$"), "time_iso_offset")
                 .when(t.rlike(r"^\d{12,13}$"), "time_epoch_ms")
                 .when(t.rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"), "time_minute_precision"))

    # Event type: keep letters only, lowercase, then look it up in EVENT_TYPE.
    event_type = _lookup(F.lower(F.regexp_replace(p["c6"], "[^A-Za-z]", "")), EVENT_TYPE)
    # Category: swap "&" for "and", squash repeated spaces, trim, lowercase,
    # then look the result up in CANONICAL_CATEGORY.
    cat_key = F.lower(F.trim(F.regexp_replace(F.regexp_replace(p["c5"], "&", "and"), r"\s+", " ")))
    category = _lookup(cat_key, CANONICAL_CATEGORY)

    # try_cast gives null instead of an error when the text is not a number.
    quantity = F.trim(p["c7"]).try_cast("int")
    currency = F.trim(p["c9"])
    price_raw = F.trim(p["c8"])
    # F-07: text such as "GHS 240.00" or "1,240.00" never matches the product's
    # real price (0 of 90 rows), so only a plain number is trusted as a price.
    # The regex allows digits, optionally followed by a dot and more digits.
    price_num = F.when(price_raw.rlike(r"^[0-9]+(\.[0-9]+)?$"), price_raw.try_cast("decimal(14,2)"))
    # F-06: about 1 row in 90 gives the price in pesewas, marked by currency GHp
    # (100 pesewas = 1 cedi, so divide by 100 to get cedis)
    # try_cast: Spark 4 runs in ANSI mode, where a plain cast that overflows fails the batch
    unit_price = F.when(currency == "GHp", (price_num / 100).try_cast("decimal(12,2)")) \
                  .otherwise(price_num.try_cast("decimal(12,2)"))

    product_id = F.trim(p["c4"]).try_cast("int")
    # nullif turns an empty string into null, so "missing" is always null.
    session_id = F.nullif(F.trim(p["c2"]), F.lit(""))
    customer_id = F.nullif(F.trim(p["c3"]), F.lit(""))
    city_raw = p["c11"]
    # Keep only the part before the first comma: "Accra, Greater Accra" -> "Accra".
    city = F.trim(F.split(city_raw, ",").getItem(0))

    landed = F.col("landed_ts")
    # The first failing check wins, so a line gets at most one reject reason.
    # Null means "no problem, the line is good". Blank and header lines are
    # not events, so they are never rejected.
    reject = (
        F.when(kind != "data", F.lit(None))
        .when(n_fields < 12, "truncated_row")
        .when(n_fields > 13, "too_many_fields")
        # event ids look like e-0000000000001: "e-" then 13 hex digits
        .when(event_id.isNull() | ~event_id.rlike(r"^e-[0-9a-f]{13}$"), "bad_event_id")
        .when(event_time.isNull(), "bad_event_time")
        .when(event_time > landed + F.expr(f"INTERVAL {FUTURE_TOLERANCE_S} SECONDS"), "future_event_time")
        .when(event_type.isNull(), "unknown_event_type")
        .when(category.isNull(), "unknown_category")
        .when(quantity.isNull() | (quantity <= 0), "bad_quantity")
        .when(~currency.isin("GHS", "GHp") | currency.isNull(), "unknown_currency")
    )
    # Collect every repair we made into one comma-separated text, e.g.
    # "price_in_pesewas,city_trimmed". F.array builds a list of the notes (nulls
    # included) and concat_ws joins them with commas, skipping the nulls.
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

    # Build the output table. Each line is "expression.alias(name)": compute the
    # expression and call the new column <name>. Order must match
    # kk_sink.STAGE_COLUMNS because the sink copies the columns by position.
    # Timestamps, ids, quantity and price are cast to text on purpose.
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
        # the "source_*" columns keep the original, untouched text for audit
        p["c6"].alias("source_event_type"),
        p["c1"].alias("source_event_time"),
        p["c5"].alias("source_category"),
        p["c8"].alias("source_price"),
        p["c9"].alias("source_currency"),
    )

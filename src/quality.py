"""Data quality report for the silver step.

Counts, on the *raw* rows, how many rows are affected by each quality issue and
which treatment the silver step applies. The result is written next to the
silver data and is reused as-is in the report (section "Data quality").
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

import region_rules as rr


def _example(cond, col="place"):
    return F.first(F.when(cond, F.col(col)), ignorenulls=True)


def quality_report(parsed: DataFrame, n_silver: int) -> list[tuple[str, int, str, str]]:
    has_comma = F.col("place").contains(", ")
    is_eq = F.col("type") == "earthquake"
    invalid = ~(
        F.col("event_time_utc").isNotNull() & F.col("mag").between(5, 10)
        & F.col("latitude").between(-90, 90) & F.col("longitude").between(-180, 180)
        & F.col("depth").isNotNull() & F.col("id").isNotNull()
    )
    abbrev = F.col("raw_region").isin(*[k for k in rr.REGION_ALIASES if k.isupper()])
    suffix = F.col("raw_region").rlike(rr.SUFFIX_REGEX)
    not_mw = ~F.lower("magType").startswith("mw")

    r = parsed.agg(
        F.count("*").alias("n_raw"),
        F.sum((~is_eq).cast("int")).alias("non_eq"),
        F.concat_ws(", ", F.collect_set(F.when(~is_eq, F.col("type")))).alias("non_eq_types"),
        (F.count("*") - F.countDistinct("id")).alias("dup_ids"),
        F.sum(invalid.cast("int")).alias("invalid"),
        F.sum((F.col("depth") < 0).cast("int")).alias("neg_depth"),
        F.min("depth").alias("min_depth"),
        F.sum(abbrev.cast("int")).alias("abbrev"),
        _example(abbrev).alias("abbrev_ex"),
        F.sum(suffix.cast("int")).alias("suffix"),
        _example(suffix).alias("suffix_ex"),
        F.sum((~has_comma).cast("int")).alias("no_comma"),
        F.sum(((~has_comma) & ~F.col("is_oceanic")).cast("int")).alias("no_comma_mapped"),
        _example(~has_comma).alias("no_comma_ex"),
        F.sum(F.col("flag_place_encoding_loss").cast("int")).alias("enc"),
        _example(F.col("flag_place_encoding_loss")).alias("enc_ex"),
        F.sum(not_mw.cast("int")).alias("not_mw"),
        F.countDistinct("magType").alias("n_magtypes"),
        F.sum(F.col("magError").isNull().cast("int")).alias("null_magerror"),
        F.sum(F.col("nst").isNull().cast("int")).alias("null_nst"),
    ).first()

    return [
        ("raw_rows", r.n_raw, "input", ""),
        ("non_earthquake_events", r.non_eq, "dropped", r.non_eq_types),
        ("duplicate_event_ids", r.dup_ids, "dropped (keep latest 'updated')", ""),
        ("missing_or_out_of_range_key_fields", r.invalid, "dropped", "time/lat/lon/depth/mag/id"),
        ("negative_depth", r.neg_depth, "clamped to 0 km + flag_negative_depth",
         f"min depth = {r.min_depth} km"),
        ("region_abbreviation (CA, MX, OR, NV)", r.abbrev, "mapped to full name", r.abbrev_ex or ""),
        ("region_suffix (Earthquake / region / sequence)", r.suffix, "suffix removed", r.suffix_ex or ""),
        ("place_without_country", r.no_comma,
         f"{r.no_comma_mapped} mapped to a country, rest = '{rr.OCEANIC}'", r.no_comma_ex or ""),
        ("place_encoding_loss ('?' instead of accents)", r.enc, "kept, flag_place_encoding_loss",
         r.enc_ex or ""),
        ("heterogeneous_magnitude_types", r.not_mw,
         f"{r.n_magtypes} types -> mag_family column (limitation)", "rows not in Mw scale"),
        ("null_mag_error", r.null_magerror, "kept as null", ""),
        ("null_nst (nb of stations)", r.null_nst, "column not kept in silver", ""),
        ("silver_rows", n_silver, "output", ""),
    ]

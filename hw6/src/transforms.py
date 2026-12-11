"""Spark transformations for the DevOps segment and the salary mart."""

from datetime import date
from decimal import Decimal

from pyspark.sql import Window
from pyspark.sql import functions as F


ROLE = "160"
MONEY = "decimal(15,2)"
RUBLES = ("RUR", "RUB")
CHECK_DATE = date(2026, 12, 10)
SOURCE_FIELDS = ("vacancy_id", "name", "published_at", "professional_roles", "key_skills", "salary")
SPACE = r"(?U)^[\s\x1c-\x1f]+|[\s\x1c-\x1f]+$"


def stripped(value):
    return F.regexp_replace(value, SPACE, "")


def scalar(name):
    return F.get_json_object(F.concat(F.lit('{"v":'), F.col(name), F.lit("}")), "$.v")


def devops(frame):
    roles = F.from_json("professional_roles", "array<struct<id:string,name:string>>")
    return frame.withColumn("roles", roles).where(F.exists("roles", lambda role: role.id == ROLE))


def monthly_after_tax(pay):
    annual = pay * 12
    excess = F.greatest(annual - Decimal("5000000"), F.lit(0))
    tax = annual * Decimal("0.13") + excess * Decimal("0.02")
    return F.round(pay - tax / 12, 2).cast(MONEY)


def typed(frame):
    """Build both salary interpretations to isolate the changes from HW3."""
    skills = F.try_variant_get(F.try_parse_json("key_skills"), "$", "array<variant>")
    strings = F.transform(
        F.filter(skills, lambda x: F.schema_of_variant(x) == "STRING"),
        lambda x: stripped(F.try_variant_get(x, "$", "string")),
    )
    salary = F.from_json("salary", "struct<from:string,to:string,gross:string,currency:string>")
    result = (
        frame.select(
            scalar("vacancy_id").try_cast("bigint").alias("vacancy_id"),
            scalar("name").alias("title"),
            scalar("published_at").alias("published_raw"),
            F.transform("roles", lambda role: role.id).alias("role_ids"),
            F.array_sort(
                F.array_distinct(F.filter(F.coalesce(strings, F.array().cast("array<string>")), lambda x: x != ""))
            ).alias("skills"),
            ((skills.isNull() & ~F.col("key_skills").isin("", "null")) |
             F.exists(skills, lambda x: F.schema_of_variant(x) != "STRING")).alias("bad_skills"),
            salary.alias("salary"),
        )
        .withColumn("published_at", F.coalesce(
            F.to_date(F.timestamp_millis(F.col("published_raw").try_cast("bigint"))),
            F.col("published_raw").try_cast("date"),
        ))
        .withColumn("salary_from", F.col("salary.from").try_cast(MONEY))
        .withColumn("salary_to", F.col("salary.to").try_cast(MONEY))
        .withColumn("salary_currency", F.col("salary.currency"))
        .withColumn("salary_gross", F.col("salary.gross").try_cast("boolean"))
    )

    low, high = F.col("salary_from"), F.col("salary_to")
    raw_from, raw_to = F.col("salary.from"), F.col("salary.to")
    has_bound = low.isNotNull() | high.isNotNull()
    malformed = (raw_from.isNotNull() & (raw_from != "") & low.isNull()) | (
        raw_to.isNotNull() & (raw_to != "") & high.isNull()
    )
    overturned = F.coalesce(low > high, F.lit(False))
    raw_pay = F.when(low.isNotNull() & high.isNotNull(), (low + high) / 2).otherwise(F.coalesce(low, high))
    net_from = F.when(F.col("salary_gross"), monthly_after_tax(low)).otherwise(low)
    net_to = F.when(F.col("salary_gross"), monthly_after_tax(high)).otherwise(high)
    net_pay = F.when(low.isNotNull() & high.isNotNull(), (net_from + net_to) / 2).otherwise(F.coalesce(net_from, net_to))

    return (
        result.withColumn("bad_bounds", malformed | overturned)
        .withColumn("outlier", F.coalesce(
            low.isNotNull() & ~low.between(10_000, 2_000_000) |
            high.isNotNull() & ~high.between(10_000, 2_000_000), F.lit(False)
        ) & F.coalesce(F.col("salary_currency").isin(*RUBLES), F.lit(False)))
        .withColumn("salary_hw3", F.when(F.col("salary_currency").isin(*RUBLES), raw_pay).cast("decimal(16,3)"))
        .withColumn("salary_status",
            F.when(F.col("bad_bounds"), "invalid_bounds")
            .when(~has_bound, "missing")
            .when(F.col("salary_currency").isNull(), "unknown_currency")
            .when(~F.col("salary_currency").isin(*RUBLES), "foreign_currency")
            .when(F.col("outlier"), "outlier")
            .when(F.col("salary_gross").isNull(), "unknown_gross")
            .when(F.col("salary_gross") & ~F.coalesce(F.year("published_at").between(2021, 2024), F.lit(False)),
                  "unsupported_tax_year")
            .otherwise("valid")
        )
        .withColumn("salary_net_from", F.when(F.col("salary_status") == "valid", net_from))
        .withColumn("salary_net_to", F.when(F.col("salary_status") == "valid", net_to))
        .withColumn("salary_net", F.when(F.col("salary_status") == "valid", net_pay).cast("decimal(16,3)"))
        .drop("salary", "published_raw")
    )


def quality(frame, check_date=CHECK_DATE):
    bad_required = F.col("vacancy_id").isNull() | (F.col("vacancy_id") <= 0) | F.col("title").isNull() | (
        stripped(F.col("title")) == ""
    )
    bad_date = F.col("published_at").isNull() | (F.col("published_at") > F.lit(check_date))
    count_by_id = F.count("*").over(Window.partitionBy("vacancy_id"))
    bad_array = F.coalesce(F.col("bad_skills"), F.lit(False)) | F.exists(
        "skills", lambda skill: skill.isNull() | (stripped(skill) == "")
    ) | (F.array_distinct("skills") != F.col("skills"))

    checks = [
        # A usable positive ID and a title identify each vacancy. Drop rows without them.
        ("required", bad_required, "Исключить строку без положительного ID или непустого заголовка."),
        # An invalid/future date creates a false month. Null it and keep the vacancy.
        ("published_at", bad_date, "Сохранить вакансию, дату заменить на NULL."),
        # Non-string, blank and duplicate skills can corrupt stack counts. Keep normalized strings.
        ("skills_array", bad_array, "Оставить только очищенный уникальный массив строк."),
        # Bad numeric input and reversed bounds give a misleading midpoint. Exclude only the salary.
        ("salary_bounds", F.col("bad_bounds"), "Сохранить вакансию, исключить зарплату из медианы."),
        # Ruble entry outliers indicate a possible unit error. Exclude only the salary.
        ("salary_range_rub", F.col("outlier"), "Сохранить вакансию, исключить зарплату из медианы."),
        # Repeated IDs can inflate counts. Collapse identical typed rows and fail on conflicting copies.
        ("unique_id", F.col("vacancy_id").isNotNull() & (count_by_id > 1),
         "Убрать идентичные повторы; при конфликте ID остановить запись."),
        # Validate the selected segment before writing Silver. Drop any out-of-segment row.
        ("segment_160", ~F.coalesce(F.array_contains("role_ids", ROLE), F.lit(False)),
         "Исключить строку без роли 160."),
    ]
    tested = frame.select(*(expr.alias(name) for name, expr, _ in checks))
    counts = tested.agg(
        F.count("*").alias("checked"),
        *(F.count_if(name).alias(name) for name, _, _ in checks),
    ).first()
    evidence = [{"check": name, "checked": counts.checked, "failed": counts[name], "handling": handling}
                for name, _, handling in checks]
    clean = (
        frame.where(~bad_required & F.array_contains("role_ids", ROLE))
        .withColumn("published_at", F.when(~bad_date, F.col("published_at")))
        .drop("bad_skills", "bad_bounds", "outlier")
        .dropDuplicates()
    )
    if clean.groupBy("vacancy_id").count().where("count > 1").take(1):
        raise ValueError("Conflicting copies of the same vacancy ID")
    return clean, evidence


def stacks(frame):
    """Expand increasing array offsets; one row per vacancy and unordered stack."""
    singles = frame.select("*", F.posexplode("skills").alias("i", "s1"))
    pairs = singles.select("*", F.posexplode("skills").alias("j", "s2")).where("i < j")
    triples = pairs.select("*", F.posexplode("skills").alias("k", "s3")).where("j < k")
    columns = ["vacancy_id", "salary_hw3", "salary_net"]
    return (
        singles.select(*columns, F.array("s1").alias("stack"))
        .unionByName(pairs.select(*columns, F.array("s1", "s2").alias("stack")))
        .unionByName(triples.select(*columns, F.array("s1", "s2", "s3").alias("stack")))
        .withColumn("stack_size", F.size("stack"))
    )


def statistics(frame):
    return stacks(frame).groupBy("stack_size", "stack").agg(
        F.count("*").alias("vacancy_count"),
        F.count("salary_net").alias("salary_count"),
        F.median("salary_net").cast("decimal(17,4)").alias("net_exact"),
        F.count("salary_hw3").alias("hw3_salary_count"),
        F.median("salary_hw3").cast("decimal(17,4)").alias("hw3_median"),
    )


def gold(stats, threshold):
    return stats.select(
        "stack_size", "stack", "vacancy_count", "salary_count",
        F.when(F.col("salary_count") >= threshold, F.col("net_exact")).alias("median_net"),
    )

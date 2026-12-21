"""Silver rules for customers and articles, on fixtures shaped like the real files."""

from retailpulse import bronze, silver
from fixtures import PLACEHOLDER, write_raw


def _bronze(spark, tmp_path, name):
    raw = write_raw(tmp_path / "raw")
    bronze.load(spark, str(raw), str(tmp_path / "bronze"), name, "b1")
    return spark.read.format("delta").load(str(tmp_path / "bronze" / name))


def test_customers_flags_statuses_ages_and_placeholder_postcodes(spark, tmp_path):
    raw = _bronze(spark, tmp_path, "customers")
    rows = {r.customer_id[0]: r for r in silver.customers(raw, [PLACEHOLDER]).collect()}
    a, c, d = rows["a"], rows["c"], rows["d"]
    assert (a.fn_subscribed, a.is_active, c.fn_subscribed, c.is_active) == (False, False, True, True)
    assert (c.club_member_status, c.fashion_news_frequency) == ("ACTIVE", "REGULARLY")
    assert (d.club_member_status, d.fashion_news_frequency) == ("UNKNOWN", "UNKNOWN")
    assert (a.age, a.age_band, c.age_band, d.age, d.age_band) == (49, "45-54", "25-34", None, "UNKNOWN")
    assert (a.postal_code_known, c.postal_code, c.postal_code_known) == (True, None, False)


def test_placeholder_postcodes_are_found_by_their_share(spark):
    df = spark.createDataFrame([("p",)] * 30 + [(f"z{i}",) for i in range(970)], "postal_code STRING")
    assert silver.placeholder_postcodes(df, min_share=0.005) == ["p"]  # 3 % of customers; the rest 0.1 %


def test_articles_keep_ids_as_strings_and_codes_as_integers(spark, tmp_path):
    raw = _bronze(spark, tmp_path, "articles")
    df = silver.articles(raw)
    types = dict(df.dtypes)
    assert types["article_id"] == "string" and types["product_type_no"] == "int" and types["colour_group_code"] == "int"
    rows = {r.article_id: r for r in df.collect()}
    assert rows["0108775015"].colour_group_code == 9 and rows["0108775015"].has_description
    assert rows["0110065001"].garment_group_name == "Under-, Nightwear" and not rows["0110065001"].has_description


def test_unknown_members_keep_code_minus_one(spark):
    row = {"article_id": "0000000001", "product_code": "0000000", "index_code": "A", "detail_desc": None}
    row |= {c: "1" for c in silver.ARTICLE_INT_CODES} | {c: "x" for c in silver.ARTICLE_NAMES}
    row |= {"product_type_no": "-1", "product_type_name": "Unknown"}
    schema = ", ".join(f"{c} STRING" for c in row)  # bronze is all strings
    out = silver.articles(spark.createDataFrame([tuple(row.values())], schema)).first()
    assert (out.product_type_no, out.product_type_name) == (-1, "Unknown")

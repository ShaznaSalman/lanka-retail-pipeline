from pipeline.ingest import check_schema, load_contract

SALES = load_contract("sales_lines")
HEADER = list(SALES.columns)


def test_exact_header_is_accepted():
    r = check_schema(SALES, HEADER)
    assert r.ok and r.notes == []


def test_known_alias_is_renamed_and_expected_extra_dropped():
    header = [("unit_price" if c == "unit_price_lkr" else c) for c in HEADER] + ["pos_version"]
    r = check_schema(SALES, header)
    assert r.ok
    assert "renamed unit_price->unit_price_lkr" in r.notes
    assert "dropped expected extra column pos_version" in r.notes
    assert '"unit_price" AS unit_price_lkr' in r.select


def test_missing_column_rejects_the_file():
    header = [("item_code" if c == "sku" else c) for c in HEADER]
    r = check_schema(SALES, header)
    assert not r.ok
    assert "missing column sku" in r.notes
    assert "unexpected column item_code" in r.notes


def test_reordered_columns_are_noted_but_accepted():
    r = check_schema(SALES, list(reversed(HEADER)))
    assert r.ok and "columns reordered" in r.notes


def test_file_patterns():
    assert SALES.file_pattern.match("store_S01_2025-01-02.csv")["store_id"] == "S01"
    assert SALES.file_pattern.match("store_S04_2026-08-12_resend.csv")["tag"] == "resend"
    assert SALES.file_pattern.match("store_S01_2025-01-02.xlsx") is None
    assert load_contract("customers").file_pattern.match("customers_2025-01-02.csv")


def test_every_rule_has_a_valid_severity():
    for name in ("sales_lines", "customers"):
        for rule in load_contract(name).rules:
            assert rule["severity"] in ("error", "warn"), rule

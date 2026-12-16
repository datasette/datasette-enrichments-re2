import sqlite3
from unittest.mock import Mock

import pytest
import pytest_asyncio
from datasette.app import Datasette
from datasette_enrichments import Enrichment
from datasette_enrichments.utils import wait_for_job

from datasette_enrichments_re2 import Re2Enrichment

URL = "/-/enrich/demo/news/re2"
PREVIEW = URL + "/-/preview"
HAS_PREVIEW = hasattr(Enrichment, "preview_batch")
shared_preview = pytest.mark.skipif(not HAS_PREVIEW, reason="Requires shared previews")


@pytest_asyncio.fixture
async def datasette(tmpdir):
    db_path = tmpdir / "demo.db"
    db = sqlite3.connect(str(db_path))
    with db:
        db.execute("create table news (body text)")
        for text in ("example a", "example b", "example c"):
            db.execute("insert into news (body) values (?)", [text])
    db.close()
    ds = Datasette([str(db_path)])
    ds.root_enabled = True
    await ds.invoke_startup()
    await ds.refresh_schemas()
    yield ds
    if hasattr(ds, "close"):
        ds.close()
    else:
        ds.get_database("demo").close()


async def _post(datasette, data, url=URL):
    cookies = {"ds_actor": datasette.sign({"a": {"id": "root"}}, "actor")}
    # Datasette 0.65 uses a form token. The 1.0 test client handles CSRF.
    page = await datasette.client.get(URL, cookies=cookies)
    assert page.status_code == 200
    if "ds_csrftoken" in page.cookies:
        cookies["ds_csrftoken"] = page.cookies["ds_csrftoken"]
        data = {**data, "csrftoken": cookies["ds_csrftoken"]}
    return await datasette.client.post(url, data=data, cookies=cookies)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "post,expected",
    (
        (
            # mode=single
            {
                "source_column": "body",
                "regex": r"example (?P<letter>[a-z])",
                "single_column": "letter",
                "mode": "single",
            },
            [
                {"body": "example a", "letter": "a"},
                {"body": "example b", "letter": "b"},
                {"body": "example c", "letter": "c"},
            ],
        ),
        (
            # mode=replace
            {
                "source_column": "body",
                "regex": r"example (?P<letter>[a-z])",
                "single_column": "",  # Blank means same column
                "mode": "replace",
                "replacement": r"replaced \1",
            },
            [
                {"body": "replaced a"},
                {"body": "replaced b"},
                {"body": "replaced c"},
            ],
        ),
        (
            # mode=json with no named capture
            {
                "source_column": "body",
                "regex": r"example ([a-z])",
                "single_column": "letters",
                "mode": "json",
            },
            [
                {"body": "example a", "letters": '["a"]'},
                {"body": "example b", "letters": '["b"]'},
                {"body": "example c", "letters": '["c"]'},
            ],
        ),
        (
            # mode=json with named capture
            {
                "source_column": "body",
                "regex": r"example (?P<letter>[a-z])",
                "single_column": "letters",
                "mode": "json",
            },
            [
                {"body": "example a", "letters": '[{"letter": "a"}]'},
                {"body": "example b", "letters": '[{"letter": "b"}]'},
                {"body": "example c", "letters": '[{"letter": "c"}]'},
            ],
        ),
        (
            # mode=multi
            {
                "source_column": "body",
                "regex": r"(?P<example>example) (?P<letter>[a-z])",
                "mode": "multi",
            },
            [
                {"body": "example a", "example": "example", "letter": "a"},
                {"body": "example b", "example": "example", "letter": "b"},
                {"body": "example c", "example": "example", "letter": "c"},
            ],
        ),
    ),
)
async def test_re2(datasette: Datasette, post: dict, expected: list):
    if HAS_PREVIEW:
        response = await _post(datasette, post, PREVIEW)
        assert response.status_code == 200, response.text
        preview = response.json()
        assert not preview["errors"]
        assert preview["columns"][0] == "body"
        assert len(preview["rows"]) == len(expected)
        for i, row in enumerate(preview["rows"]):
            assert row[0] == f"example {'abc'[i]}"
            if post["mode"] == "replace":
                assert row[1:] == [expected[i]["body"]]
            else:
                assert row[1:] == [expected[i][name] for name in preview["columns"][1:]]
        db = datasette.get_database("demo")
        assert await db.table_columns("news") == ["body"]
        assert not await db.table_exists("_enrichment_jobs")

    response = await _post(datasette, post)
    assert response.status_code == 302
    job_id = response.headers["Location"].split("=")[-1]
    await wait_for_job(datasette, job_id, database="demo", timeout=1)
    db = datasette.get_database("demo")
    jobs = await db.execute("select * from _enrichment_jobs")
    job = dict(jobs.first())
    assert job["status"] == "finished"
    assert job["enrichment"] == "re2"
    assert job["done_count"] == 3
    results = await db.execute("select * from news order by body")
    rows = [dict(r) for r in results.rows]
    assert rows == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode,pattern,error",
    [
        ("single", "(", "Invalid regular expression"),
        ("single", "example", "Add a capture group"),
        ("multi", "(example)", "named capture groups"),
    ],
)
async def test_invalid_pattern(datasette, mode, pattern, error):
    data = {
        "source_column": "body",
        "mode": mode,
        "regex": pattern,
        "single_column": "out",
    }
    if HAS_PREVIEW:
        response = await _post(datasette, data, PREVIEW)
        assert response.status_code == 400
        assert error in response.json()["error"]
    response = await _post(datasette, data)
    assert response.status_code == 200
    assert error in response.text
    assert not await datasette.get_database("demo").table_exists("_enrichment_jobs")


@shared_preview
@pytest.mark.asyncio
async def test_preview_bounds_and_no_match(datasette):
    db = datasette.get_database("demo")
    await db.execute_write_many(
        "insert into news (body) values (?)",
        [("a" * 65,), ("a" * 4097,), (None,), (b"\xff",)],
    )
    data = {"source_column": "body", "mode": "json", "regex": "z"}
    response = await _post(datasette, data, PREVIEW + "?rowid=1")
    assert response.json()["rows"] == [["example a", None]]
    assert "No match" in response.json()["summary"]
    response = await _post(datasette, {**data, "regex": "a"}, PREVIEW + "?rowid__gt=3")
    errors = response.json()["errors"]
    assert "64 matches" in errors["1"]
    assert "4,096" in errors["2"]
    assert "text" in errors["3"]
    assert "text" in errors["4"]
    assert response.json()["rows"][3][0] == "(binary)"
    assert not await db.table_exists("_enrichment_jobs")


@shared_preview
@pytest.mark.asyncio
async def test_preview_while_editing(datasette):
    data = {"source_column": "body", "mode": "replace", "regex": ""}
    response = await _post(datasette, data, PREVIEW)
    assert response.status_code == 200 and response.json() is None
    data.update(regex="example", replacement=r"\1")
    response = await _post(datasette, data, PREVIEW)
    assert response.status_code == 400
    assert "Invalid replacement" in response.json()["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode,pattern,expected",
    [
        ("single", "example (.)", "Captured result = a"),
        (
            "multi",
            "(?P<example>example) (?P<letter>.)",
            "Captured example = example, letter = a",
        ),
        ("replace", "example", "1 replacement in result"),
        ("replace", "missing", "No match, original text saved in result"),
        ("json", "a", "Saved 2 matches in result"),
        ("single", "missing (.)", "No match"),
        ("single", "(.*)", "Captured result = (entire input)"),
        ("single", "example a(.*)", "Captured result = " + "x" * 32 + "…"),
    ],
)
async def test_activity(datasette, monkeypatch, mode, pattern, expected):
    activity = Mock()
    monkeypatch.setattr(Re2Enrichment, "activity", activity, raising=False)
    row = {"rowid": 1, "body": "example a" + "x" * 100}
    config = {
        "source_column": "body",
        "mode": mode,
        "regex": pattern,
        "replacement": "replaced",
        "single_column": "result",
    }
    await Re2Enrichment().enrich_batch(
        datasette.get_database("demo"), "news", [row], ["rowid"], config
    )
    activity.assert_called_once_with(row, expected)

"""
Tests for uploads to dataset sources, ingest status, schemas and sources.

An API without sources ignores `source` and `name` and replaces the whole
dataset, so an upload to a named source must be refused before any data is
sent to one.
"""
import pyarrow as pa
import pytest

from polyteia_sdk_python_v2 import api_utils as api
from polyteia_sdk_python_v2 import PolyteiaAPIError

TABLE = pa.table({"year": [2025], "id": [1]})

MODE_REMOVED = {"error": "mode and key are no longer supported.", "code": "dataset.upload.mode-removed"}
OLD_MODES = {"error": "mode must be one of: replace, replace_partitions, upsert"}


class Response:
    def __init__(self, body):
        self._body = body

    def json(self):
        return self._body


ADOPT_KNOWN = {"error": "adoptSchema and acceptDataLoss are true or false.",
               "code": "dataset.upload.invalid-adopt-schema"}


class Posts(list):
    """Every rest_post made, plus how the probes answer."""
    probe = (400, MODE_REMOVED)
    adopt_probe = (400, ADOPT_KNOWN)


@pytest.fixture
def posts(monkeypatch):
    sent = Posts()

    def rest_post(path, *, params=None, files=None, **kwargs):
        sent.append({"path": path, "params": params, "files": files})
        if params and "__probe__" in params.values():
            status, body = sent.probe if "mode" in params else sent.adopt_probe
            raise PolyteiaAPIError("refused", status_code=status, code=body.get("code"), body=body)
        return Response({"ok": True, "ingestId": "ing_1", "sourceId": "src_1"})

    monkeypatch.setattr(api, "rest_post", rest_post)
    return sent


def test_without_a_source_the_upload_goes_straight_to_the_dataset(posts):
    result = api.upload_file("ds_1", TABLE, "tok")

    assert len(posts) == 1
    assert posts[0]["params"] is None
    assert result["ingestId"] == "ing_1"


def test_a_source_is_checked_first_without_data(posts):
    result = api.upload_file("ds_1", TABLE, "tok", source="2026-06", name="June")

    assert [p["params"] for p in posts] == [{"mode": "__probe__"}, {"source": "2026-06", "name": "June"}]
    assert posts[0]["files"] is None and posts[1]["files"] is not None
    assert result["sourceId"] == "src_1"


@pytest.mark.parametrize("probe", [(400, OLD_MODES), (415, {"error": "Expected multipart/form-data"})])
def test_an_api_without_sources_gets_nothing(posts, probe):
    posts.probe = probe

    with pytest.raises(PolyteiaAPIError, match="Nothing was uploaded"):
        api.upload_file("ds_1", TABLE, "tok", source="2026-06")

    assert len(posts) == 1


def test_other_refusals_of_the_check_are_passed_on(posts):
    posts.probe = (403, {"error": "Forbidden"})

    with pytest.raises(PolyteiaAPIError) as exc:
        api.upload_file("ds_1", TABLE, "tok", name="June")

    assert exc.value.status_code == 403
    assert len(posts) == 1


def test_adopting_the_schema_is_checked_first_and_sent_with_the_upload(posts):
    api.upload_file("ds_1", TABLE, "tok", source="2026-06", adopt_schema=True, accept_data_loss=True)

    assert [p["params"] for p in posts] == [
        {"source": "2026-06", "adoptSchema": "__probe__"},
        {"source": "2026-06", "adoptSchema": "true", "acceptDataLoss": "true"},
    ]
    assert posts[0]["files"] is None


@pytest.mark.parametrize("probe", [(415, {"error": "Expected multipart/form-data"}), (400, {"error": "no file uploaded"})])
def test_an_api_that_cannot_adopt_gets_nothing(posts, probe):
    posts.adopt_probe = probe

    with pytest.raises(PolyteiaAPIError, match="Nothing was uploaded"):
        api.upload_file("ds_1", TABLE, "tok", adopt_schema=True)

    assert len(posts) == 1


def test_a_coded_refusal_of_the_adoption_check_is_passed_on(posts):
    posts.adopt_probe = (400, {"error": "not a key", "code": "dataset.upload.invalid-source-key"})

    with pytest.raises(PolyteiaAPIError) as exc:
        api.upload_file("ds_1", TABLE, "tok", source="bad key", adopt_schema=True)

    assert exc.value.code == "dataset.upload.invalid-source-key"
    assert len(posts) == 1


def test_data_loss_is_only_accepted_when_adopting(posts):
    with pytest.raises(ValueError):
        api.upload_file("ds_1", TABLE, "tok", accept_data_loss=True)

    assert posts == []


@pytest.fixture
def statuses(monkeypatch):
    answers = []
    monkeypatch.setattr(api, "rpc_call", lambda *a, **kw: answers.pop(0))
    monkeypatch.setattr(api.time, "sleep", lambda s: None)
    return answers


def test_waiting_returns_once_completed(statuses):
    statuses.extend([{"status": "pending"}, {"status": "running"}, {"status": "completed"}])

    assert api.wait_for_dataset_ingest("ds_1", "ing_1", "tok")["status"] == "completed"
    assert statuses == []


def test_a_failed_ingest_raises_its_message(statuses):
    statuses.extend([{"status": "running"}, {"status": "failed", "errorMessage": "could not read the file"}])

    with pytest.raises(PolyteiaAPIError, match="could not read the file"):
        api.wait_for_dataset_ingest("ds_1", "ing_1", "tok")


def test_a_file_that_does_not_fit_raises_its_problems(statuses):
    statuses.append({"status": "failed", "problems": [
        {"kind": "missing-column", "column": "year", "sourceColumn": "year"},
        {"kind": "incompatible-type", "column": "id", "sourceColumn": "id", "expected": "BIGINT"},
    ]})

    with pytest.raises(PolyteiaAPIError, match=r"does not fit the dataset's schema: missing-column: year; incompatible-type: id \(expected BIGINT\)"):
        api.wait_for_dataset_ingest("ds_1", "ing_1", "tok")


def test_a_refused_adoption_raises_its_problems(statuses):
    statuses.append({"status": "failed", "problems": [
        {"kind": "data-loss-unconfirmed", "rowCount": 12},
        {"kind": "breaks-form", "column": "year"},
    ]})

    with pytest.raises(PolyteiaAPIError, match=r"adopting the schema was refused: data-loss-unconfirmed \(12 rows of other sources\); breaks-form: year"):
        api.wait_for_dataset_ingest("ds_1", "ing_1", "tok")


def test_waiting_gives_up_after_the_timeout(statuses):
    statuses.extend([{"status": "running"}])

    with pytest.raises(PolyteiaAPIError, match="still running"):
        api.wait_for_dataset_ingest("ds_1", "ing_1", "tok", timeout=0)


class Calls(list):
    """Every rpc_call made; `answers` maps a procedure to what it returns."""
    answers: dict


@pytest.fixture
def calls(monkeypatch):
    sent = Calls()
    sent.answers = {}

    def rpc_call(router, procedure, params, **kwargs):
        sent.append((f"{router}.{procedure}", params))
        answer = sent.answers[procedure]
        return answer(params) if callable(answer) else answer

    monkeypatch.setattr(api, "rpc_call", rpc_call)
    return sent


def test_a_schema_change_is_made_against_the_current_version(calls):
    calls.answers = {"schema/get": {"id": "sv_1", "columns": []},
                     "schema/change": {"ok": True, "kind": "minor", "dataset": {"id": "ds_1"}}}

    dataset = api.change_dataset_schema("ds_1", [{"name": "year", "type": "number"}], "tok")

    assert dataset == {"id": "ds_1"}
    assert calls[-1] == ("dataset.schema/change", {
        "id": "ds_1",
        "columns": [{"name": "year", "type": "number", "required": False, "description": None, "label": "year"}],
        "expectedVersionId": "sv_1",
        "acceptDataLoss": False,
    })


def test_a_first_schema_expects_no_version(calls):
    calls.answers = {"schema/get": None, "schema/change": {"ok": True, "kind": "first", "dataset": {}}}

    api.change_dataset_schema("ds_1", [{"name": "a", "type": "text"}], "tok")

    assert calls[-1][1]["expectedVersionId"] is None


def test_a_given_version_is_expected(calls):
    calls.answers = {"schema/get": {"id": "sv_3", "columns": []},
                     "schema/change": {"ok": True, "kind": "major", "dataset": {}}}

    api.change_dataset_schema("ds_1", [{"name": "a", "type": "text"}], "tok",
                              expected_version_id="sv_2", accept_data_loss=True)

    assert calls[-1][1]["expectedVersionId"] == "sv_2"
    assert calls[-1][1]["acceptDataLoss"] is True


def test_a_column_sent_without_its_details_keeps_them(calls):
    stored = {"name": "a", "type": "text", "required": True, "description": "A", "label": "Ä",
              "physicalType": "VARCHAR"}
    calls.answers = {"schema/get": {"id": "sv_1", "columns": [stored]},
                     "schema/change": {"ok": True, "kind": "minor", "dataset": {}}}

    api.change_dataset_schema("ds_1", [{"name": "a", "type": "text"},
                                       {"name": "b", "type": "number", "label": "B"}], "tok")

    assert calls[-1][1]["columns"] == [
        {"name": "a", "type": "text", "required": True, "description": "A", "label": "Ä"},
        {"name": "b", "type": "number", "required": False, "description": None, "label": "B"},
    ]


def test_a_refused_schema_change_raises_its_reason(calls):
    calls.answers = {"schema/get": None,
                     "schema/change": {"ok": False, "reason": "data-loss-unconfirmed", "rowCount": 12}}

    with pytest.raises(PolyteiaAPIError, match=r"adopting the schema was refused: data-loss-unconfirmed \(12 rows\)") as exc:
        api.change_dataset_schema("ds_1", [{"name": "a", "type": "text"}], "tok", expected_version_id="sv_1")

    assert exc.value.code == "data-loss-unconfirmed"


def test_schema_columns_read_back_are_sent_without_their_physical_type(calls):
    calls.answers = {"schema/get": None, "schema/preview": {"kind": "none"}}
    column = {"name": "a", "type": "text", "required": True, "description": "A", "label": "Ä",
              "physicalType": "VARCHAR"}

    api.preview_dataset_schema_change("ds_1", [column], "tok")

    assert calls[-1][1]["columns"] == [{"name": "a", "type": "text", "required": True,
                                       "description": "A", "label": "Ä"}]


def test_sources_are_listed_across_pages(calls):
    items = [{"id": f"src_{i}"} for i in range(150)]
    calls.answers = {"sources/list": lambda p: {"items": items[p["offset"]:p["offset"] + p["limit"]],
                                                "total": len(items)}}

    sources = api.list_dataset_sources("ds_1", "tok", source_type="upload")

    assert [s["id"] for s in sources] == [i["id"] for i in items]
    assert [c[1]["offset"] for c in calls] == [0, 100]
    assert calls[0][1]["type"] == "upload"


def test_a_source_is_reimported(calls):
    calls.answers = {"sources/reimport": {"ingestId": "ing_2"}}

    assert api.reimport_dataset_source("ds_1", "src_1", "tok") == "ing_2"
    assert calls[0] == ("dataset.sources/reimport", {"id": "ds_1", "sourceId": "src_1"})

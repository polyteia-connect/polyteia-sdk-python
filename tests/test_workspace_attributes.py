"""Tests for the workspace attribute calls: the shapes sent and what is returned."""
import pytest

from polyteia_sdk_python_v2 import api_utils as api


class Calls(list):
    """Every rpc_call made, plus the answers to give in order."""
    answers = ()


@pytest.fixture
def calls(monkeypatch):
    recorded = Calls()

    def rpc_call(namespace, procedure, params, access_token=None, API_URL=None,
                 context=None, **kwargs):
        recorded.append({"namespace": namespace, "procedure": procedure,
                         "params": params})
        return recorded.answers[len(recorded) - 1]

    monkeypatch.setattr(api, "rpc_call", rpc_call)
    return recorded


def test_a_catalog_attribute_is_added_by_its_key(calls):
    calls.answers = [{"id": "wsattr_1", "key": "bundesland"}]

    result = api.add_system_workspace_attribute("org_1", "bundesland", "tok")

    assert calls[0]["namespace"] == "enterprise"
    assert calls[0]["procedure"] == "workspaceAttribute/addSystemDefinition"
    assert calls[0]["params"] == {"organizationId": "org_1", "definition": {
        "systemKey": "bundesland", "required": False, "workspaceAdminsCanEdit": False}}
    assert result["id"] == "wsattr_1"


def test_get_or_add_returns_an_existing_attribute_without_adding(calls):
    calls.answers = [{"definitions": [{"id": "wsattr_1", "key": "bundesland"}],
                      "activeWorkspaceCount": 2}]

    result = api.get_or_add_system_workspace_attribute("org_1", "bundesland", "tok")

    assert result["id"] == "wsattr_1"
    assert [c["procedure"] for c in calls] == ["workspaceAttribute/listDefinitions"]


def test_get_or_add_adds_a_missing_attribute(calls):
    calls.answers = [{"definitions": [{"id": "wsattr_1", "key": "bundesland"}],
                      "activeWorkspaceCount": 2},
                     {"id": "wsattr_2", "key": "regionalschluessel"}]

    result = api.get_or_add_system_workspace_attribute(
        "org_1", "regionalschluessel", "tok", required=True)

    assert result["id"] == "wsattr_2"
    assert calls[1]["params"]["definition"] == {
        "systemKey": "regionalschluessel", "required": True, "workspaceAdminsCanEdit": False}


def test_values_are_set_and_read_per_workspace(calls):
    calls.answers = [{"values": {"bundesland": "Niedersachsen"}},
                     {"workspaceId": "ws_1", "definitions": [],
                      "values": {"bundesland": "Niedersachsen"}}]

    assert api.set_workspace_attributes("ws_1", {"bundesland": "Niedersachsen"}, "tok") == {
        "bundesland": "Niedersachsen"}
    assert api.get_workspace_attributes("ws_1", "tok") == {"bundesland": "Niedersachsen"}
    assert calls[0]["procedure"] == "workspaceAttribute/setWorkspaceValues"
    assert calls[0]["params"] == {"workspaceId": "ws_1", "values": {"bundesland": "Niedersachsen"}}
    assert calls[1]["procedure"] == "workspaceAttribute/getWorkspaceValues"


def test_delete_returns_how_many_values_went(calls):
    calls.answers = [{"definitionId": "wsattr_1", "deletedValueCount": 3}]

    assert api.delete_workspace_attribute("org_1", "wsattr_1", "tok") == 3
    assert calls[0]["params"] == {"organizationId": "org_1", "definitionId": "wsattr_1"}

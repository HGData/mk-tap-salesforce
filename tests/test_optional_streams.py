"""Tests for the objects only some customers have.

Such an object comes from a package the customer installs and can uninstall. Salesforce answers
404 to a describe of one that is gone, and discovery used to fail on that answer, which stopped
the customer's leads, contacts and accounts as well.

Covered here:
- an optional object is asked for only when the customer's pull config names it
- one that Salesforce does not have is left out, and everything else is still discovered
- a missing standard object, or any other failed describe, still stops the run
- the skip is reported when the sync starts, where the log reaches us

Run with:
    pytest tests/test_optional_streams.py -v
"""

import json
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import tap_salesforce
from tap_salesforce.salesforce import Salesforce

STANDARD = ["Lead", "Contact", "Account"]
G2 = "G2Crowd__G2_Event__c"
NAMES_G2 = [{"name": "Lead", "columns": ["Id"]}, {"name": G2, "columns": ["Id"]}]
NOT_FOUND = {"statusCode": 404, "result": [{"errorCode": "NOT_FOUND", "message": "The requested resource does not exist"}]}


def make_sf(objects_config=None):
    """A Salesforce client with no connection."""
    sf = Salesforce.__new__(Salesforce)
    sf.pull_config_objects = objects_config
    sf.api_type = "REST"
    sf.api_type_overrides = {}
    sf.select_fields_by_default = True
    return sf


def described(name):
    fields = [
        {"name": "Id", "type": "id", "soapType": "tns:ID", "nillable": False},
        {"name": "SystemModstamp", "type": "datetime", "soapType": "xsd:dateTime", "nillable": False},
    ]
    return {"statusCode": 200, "result": {"name": name, "fields": fields}}


def answer(sf, replies):
    """Have Salesforce answer `replies`, and a normal describe for every other object."""
    sf.describe = MagicMock(side_effect=lambda batch: [replies.get(name, described(name)) for name in batch])
    return sf


def discover(streams, optional, replies, capsys):
    """Run discovery and return the streams it wrote."""
    tap_salesforce._do_discover_impl(answer(make_sf(), replies), streams, optional)  # noqa: SLF001
    return [entry["stream"] for entry in json.loads(capsys.readouterr().out)["streams"]]


class TestWhoIsAskedFor:
    def asked(self, config, optional=(G2,)):
        return tap_salesforce.optional_streams_asked_for(make_sf(config), list(optional))

    def test_the_pull_config_names_the_object(self):
        assert self.asked(NAMES_G2) == [G2]

    def test_the_config_is_read_from_json_too(self):
        """The config reaches the tap as a JSON string in production."""
        assert self.asked(json.dumps(NAMES_G2)) == [G2]

    @pytest.mark.parametrize("config", [
        [{"name": "Lead", "columns": ["Id"]}],
        [{"name": G2, "columns": []}],
        [{"name": G2, "columns": None}],
        [{"name": G2.lower(), "columns": ["Id"]}],
    ], ids=["another object", "no columns", "null columns", "another spelling"])
    def test_everyone_else_is_left_alone(self, config):
        assert self.asked(config) == []

    @pytest.mark.parametrize("config", [None, "", "[]", "null", "5", "{}", "[{not json", '["Lead"]'])
    def test_a_config_with_no_objects_in_it_asks_for_nothing(self, config):
        """Discovery never read the config before, so an odd one must not start to stop it."""
        assert self.asked(config) == []

    def test_an_object_we_do_not_list_is_never_asked_for(self):
        """Nothing loads it, and a describe of it that fails would stop the whole pull."""
        assert self.asked([*NAMES_G2, {"name": "Other_Package__c", "columns": ["Id"]}]) == [G2]


class TestDiscovery:
    def test_the_object_joins_the_fixed_list(self, capsys):
        assert discover(STANDARD, [G2], {}, capsys) == [*STANDARD, G2]

    def test_an_object_in_both_lists_is_asked_for_once(self, capsys):
        assert discover([*STANDARD, G2], [G2], {}, capsys) == [*STANDARD, G2]

    def test_discovering_everything_is_not_narrowed_to_the_optional_objects(self, capsys):
        """An empty list means every object the org has."""
        sf = make_sf()
        sf.describe = MagicMock(
            side_effect=lambda batch=None: [described(name) for name in batch]
            if batch
            else {"sobjects": [{"name": name} for name in STANDARD]}
        )
        tap_salesforce._do_discover_impl(sf, [], [G2])  # noqa: SLF001
        written = json.loads(capsys.readouterr().out)["streams"]
        assert {entry["stream"] for entry in written} == set(STANDARD)

    def test_a_missing_object_is_left_out_and_the_rest_is_still_discovered(self, capsys):
        assert discover(STANDARD, [G2], {G2: NOT_FOUND}, capsys) == STANDARD

    def test_the_answers_after_a_missing_object_keep_their_own_names(self, capsys):
        assert discover(STANDARD, [G2, "Other__c"], {G2: NOT_FOUND}, capsys) == [*STANDARD, "Other__c"]

    @pytest.mark.parametrize("missing", ["Contact", "Custom__c"])
    def test_a_missing_object_from_the_fixed_list_still_stops_the_run(self, missing, capsys):
        with pytest.raises(TypeError):
            discover([*STANDARD, "Custom__c"], [G2], {missing: NOT_FOUND}, capsys)

    @pytest.mark.parametrize("status", [400, 403, 500, 503])
    def test_any_other_failure_still_stops_the_run(self, status, capsys):
        """Only "does not exist" is safe to skip. Anything else may be gone on the next run."""
        failed = {"statusCode": status, "result": [{"errorCode": "X", "message": "x"}]}
        with pytest.raises(TypeError):
            discover(STANDARD, [G2], {G2: failed}, capsys)


class TestTheRun:
    """main_impl, with Salesforce answering that the object does not exist."""

    def run(self, monkeypatch, config, catalog=None):
        sf = answer(make_sf(), {G2: NOT_FOUND})
        sf.login = MagicMock()
        sf._latest_quota_used = None  # noqa: SLF001
        sf.rest_requests_attempted = sf.jobs_completed = 0
        sf.auth = SimpleNamespace(login_timer=None)

        def connect(**kwargs):
            sf.pull_config_objects = kwargs["pull_config_objects"]
            return sf

        args = SimpleNamespace(config=config, discover=catalog is None, properties=catalog, catalog=None, state={})
        monkeypatch.setattr(tap_salesforce, "CONFIG", {})
        monkeypatch.setattr(tap_salesforce.singer_utils, "parse_args", lambda required: args)
        monkeypatch.setattr(tap_salesforce, "parse_credentials", lambda config: None)
        monkeypatch.setattr(tap_salesforce, "Salesforce", connect)
        monkeypatch.setattr(tap_salesforce, "log_sync_start", lambda *a: None)
        monkeypatch.setattr(tap_salesforce, "log_sync_complete", lambda *a, **k: None)
        monkeypatch.setattr(tap_salesforce, "do_sync", lambda *a: None)
        tap_salesforce.main_impl()
        return [name for call in sf.describe.call_args_list for name in call.args[0]]

    CONFIG = {"streams_to_discover": STANDARD, "optional_streams_to_discover": [G2], "OBJECTS": json.dumps(NAMES_G2)}

    def skips(self, caplog):
        return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING and "Not pulling" in r.getMessage()]

    def test_discovery_asks_for_the_object_and_goes_on_without_it(self, monkeypatch, capsys):
        assert self.run(monkeypatch, self.CONFIG) == [*STANDARD, G2]
        assert [entry["stream"] for entry in json.loads(capsys.readouterr().out)["streams"]] == STANDARD

    @pytest.mark.parametrize("change", [
        {"optional_streams_to_discover": None},
        {"optional_streams_to_discover": []},
        {"OBJECTS": json.dumps([{"name": "Lead", "columns": ["Id"]}])},
    ], ids=["setting left empty", "empty list", "customer without the object"])
    def test_discovery_is_unchanged_for_everyone_else(self, change, monkeypatch, capsys):
        assert self.run(monkeypatch, {**self.CONFIG, **change}) == STANDARD
        capsys.readouterr()

    def test_the_sync_names_the_object_it_leaves_out(self, monkeypatch, caplog):
        catalog = {"streams": [{"stream": s, "tap_stream_id": s, "metadata": []} for s in STANDARD]}
        with caplog.at_level(logging.WARNING):
            self.run(monkeypatch, self.CONFIG, catalog)
        assert len(self.skips(caplog)) == 1
        assert G2 in self.skips(caplog)[0]

    def test_the_sync_says_nothing_when_the_object_was_found(self, monkeypatch, caplog):
        catalog = {"streams": [{"stream": s, "tap_stream_id": s, "metadata": []} for s in [*STANDARD, G2]]}
        with caplog.at_level(logging.WARNING):
            self.run(monkeypatch, self.CONFIG, catalog)
        assert self.skips(caplog) == []

"""``wcd_pipeline.tombstones.replay``: which log events hide what (no database)."""
from datetime import datetime

from wcd_pipeline.tombstones import replay


def ev(rcid, action, *, page_id=None, title=None, params=None, log_type="delete", ns=0):
    return {"rcid": rcid, "log_type": log_type, "log_action": action, "page_id": page_id, "page_namespace": ns,
            "page_title": title, "log_timestamp": datetime(2026, 1, 1, 0, 0, rcid), "log_params": params}


def hide(ids, content=True, **extra):
    return {"type": "revision", "ids": ids, "new": {"bitmask": 1 if content else 2, "content": content}, **extra}


TITLES = {(0, "Foo"): [7], (0, "Twice"): [8, 9]}


def titled(ns, title, when):
    return TITLES.get((ns, title), [])


def test_deletion_by_id_by_title_and_restoration():
    pages, revs = replay([ev(1, "delete", page_id=3), ev(2, "delete", title="Foo"), ev(3, "delete", title="Unknown"),
                          ev(4, "delete", title="Twice")], titled)
    assert sorted(pages) == [3, 7, 8, 9] and revs == {}
    assert pages[3] == (datetime(2026, 1, 1, 0, 0, 1), 1)
    pages, _ = replay([ev(1, "delete", page_id=3), ev(2, "delete", title="Foo"), ev(3, "restore", page_id=3),
                       ev(4, "restore", title="Foo")], titled)
    assert pages == {}
    # deleted again after a restoration: the later deletion counts, whatever order the rows come in
    pages, _ = replay([ev(5, "delete", page_id=3), ev(1, "delete", page_id=3), ev(3, "restore", page_id=3)], titled)
    assert pages == {3: (datetime(2026, 1, 1, 0, 0, 5), 5)}
    # a restoration by title lifts only pages held deleted
    pages, _ = replay([ev(1, "delete", page_id=8), ev(2, "restore", title="Twice")], titled)
    assert pages == {}


def test_revision_visibility():
    pages, revs = replay([ev(1, "revision", page_id=3, params=hide([10, 11])),
                          ev(2, "revision", page_id=3, params=hide([12], content=False)),       # only the comment hidden
                          ev(3, "revision", page_id=3, params={"type": "revision", "ids": [13]}),  # unreadable: hidden
                          ev(4, "revision", page_id=4, params=hide(["14", "x"]), log_type="suppress"),
                          ev(5, "revision", page_id=3, params=hide([11], content=False))], titled)  # 11 shown again
    assert pages == {} and sorted(revs) == [10, 13, 14]
    assert revs[10] == (datetime(2026, 1, 1, 0, 0, 1), 1, 3) and revs[14][2] == 4
    # bitmask alone, as older log entries have it
    _, revs = replay([ev(1, "revision", page_id=3, params={"ids": [20], "new": {"bitmask": 5}}),
                      ev(2, "revision", page_id=3, params={"ids": [21], "new": {"bitmask": 6}})], titled)
    assert sorted(revs) == [20]


def test_hidden_revisions_outlast_a_deletion_and_restoration_of_their_page():
    pages, revs = replay([ev(1, "revision", page_id=3, params=hide([10])), ev(2, "delete", page_id=3),
                          ev(3, "restore", page_id=3)], titled)
    assert pages == {} and sorted(revs) == [10]


def test_events_that_change_nothing():
    events = [ev(1, "event", params={"type": "logging", "ids": [5], "new": {"content": True}}),   # a log entry hidden
              ev(2, "revision", params={"type": "logging", "ids": [6], "new": {"content": True}}),
              ev(3, "delete_redir", title="Foo"), ev(4, "delete_redir2", title="Foo"),          # a redirect moved over
              ev(5, "move", page_id=3, log_type="move"), ev(6, "delete", page_id=3, log_type="protect"),
              ev(7, "block", log_type="suppress")]
    assert replay(events, titled) == ({}, {})


def test_hidden_contributors_follow_the_user_bit_not_the_text():
    from wcd_pipeline.tombstones import replay_contributors

    def vis(ids, **new):
        return {"type": "revision", "ids": ids, "new": new}

    events = [ev(1, "revision", page_id=3, params=vis([10], bitmask=4, content=False, user=True)),   # user only
              ev(2, "revision", page_id=3, params=vis([11], bitmask=1, content=True, user=False)),   # text only
              ev(3, "revision", page_id=3, params=vis([12], bitmask=5)),                              # both, bitmask alone
              ev(4, "revision", page_id=3, params=vis([12], bitmask=1)),                              # user shown again
              ev(5, "revision", page_id=4, params={"type": "revision", "ids": [13]}),                 # unreadable: hidden
              ev(6, "revision", page_id=3, params=vis([14], bitmask=12, content=False, user=True), log_type="suppress"),
              ev(7, "revision", params={"type": "logging", "ids": [15], "new": {"user": True}}),     # a log entry
              ev(8, "delete", page_id=3), ev(9, "restore", page_id=3)]                                # keeps them
    hidden = replay_contributors(events)
    assert sorted(hidden) == [10, 13, 14]
    assert hidden[10] == (datetime(2026, 1, 1, 0, 0, 1), 1, 3)
    # the text tombstones are unchanged by the user bit
    _, revs = replay(events, titled)
    assert sorted(revs) == [11, 12, 13]

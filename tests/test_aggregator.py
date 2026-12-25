import pytest

from session_aggregator.aggregator import SessionWindowEventAggregator


def test_first_event_opens_a_session_without_closing_anything():
    aggregator = SessionWindowEventAggregator(gap_seconds=60)
    closed = aggregator.add_event("usuario-1", timestamp=0)
    assert closed is None

    session = aggregator.open_session_for("usuario-1")
    assert session.start == 0
    assert session.end == 0
    assert session.event_count == 1


def test_event_within_gap_extends_the_same_session():
    aggregator = SessionWindowEventAggregator(gap_seconds=60)
    aggregator.add_event("usuario-1", timestamp=0)
    aggregator.add_event("usuario-1", timestamp=30)

    session = aggregator.open_session_for("usuario-1")
    assert session.end == 30
    assert session.event_count == 2


def test_event_beyond_gap_closes_session_and_returns_it():
    aggregator = SessionWindowEventAggregator(gap_seconds=60)
    aggregator.add_event("usuario-1", timestamp=0)
    aggregator.add_event("usuario-1", timestamp=10)

    closed = aggregator.add_event("usuario-1", timestamp=200)  # gap de 190s > 60s
    assert closed is not None
    assert closed.start == 0
    assert closed.end == 10
    assert closed.event_count == 2


def test_event_beyond_gap_starts_a_new_session():
    aggregator = SessionWindowEventAggregator(gap_seconds=60)
    aggregator.add_event("usuario-1", timestamp=0)
    aggregator.add_event("usuario-1", timestamp=200)  # fecha a primeira, abre a segunda

    session = aggregator.open_session_for("usuario-1")
    assert session.start == 200
    assert session.event_count == 1


def test_event_exactly_at_gap_boundary_extends_session():
    aggregator = SessionWindowEventAggregator(gap_seconds=60)
    aggregator.add_event("usuario-1", timestamp=0)
    closed = aggregator.add_event("usuario-1", timestamp=60)  # exatamente no limite

    assert closed is None
    assert aggregator.open_session_for("usuario-1").event_count == 2


def test_different_keys_have_independent_sessions():
    aggregator = SessionWindowEventAggregator(gap_seconds=60)
    aggregator.add_event("usuario-1", timestamp=0)
    aggregator.add_event("usuario-2", timestamp=0)
    aggregator.add_event("usuario-1", timestamp=30)

    assert aggregator.open_session_for("usuario-1").event_count == 2
    assert aggregator.open_session_for("usuario-2").event_count == 1


def test_session_duration_property():
    aggregator = SessionWindowEventAggregator(gap_seconds=60)
    aggregator.add_event("usuario-1", timestamp=100)
    aggregator.add_event("usuario-1", timestamp=150)

    session = aggregator.open_session_for("usuario-1")
    assert session.duration == 50


def test_flush_all_closes_all_open_sessions():
    aggregator = SessionWindowEventAggregator(gap_seconds=60)
    aggregator.add_event("usuario-1", timestamp=0)
    aggregator.add_event("usuario-2", timestamp=0)

    closed = aggregator.flush_all()
    assert len(closed) == 2
    assert aggregator.open_session_for("usuario-1") is None


def test_flush_all_with_no_open_sessions_returns_empty_list():
    aggregator = SessionWindowEventAggregator(gap_seconds=60)
    assert aggregator.flush_all() == []


def test_open_session_for_unknown_key_returns_none():
    aggregator = SessionWindowEventAggregator(gap_seconds=60)
    assert aggregator.open_session_for("fantasma") is None


def test_multiple_sessions_in_sequence_for_same_key():
    aggregator = SessionWindowEventAggregator(gap_seconds=10)
    aggregator.add_event("usuario-1", timestamp=0)
    first_closed = aggregator.add_event("usuario-1", timestamp=100)  # fecha a 1a sessao
    second_closed = aggregator.add_event("usuario-1", timestamp=300)  # fecha a 2a sessao

    assert first_closed.start == 0 and first_closed.end == 0
    assert second_closed.start == 100 and second_closed.end == 100


def test_invalid_gap_seconds_raises():
    with pytest.raises(ValueError):
        SessionWindowEventAggregator(gap_seconds=0)

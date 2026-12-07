from projects.flight_ops_intelligence.load.generator import LoadProfile, events, rate_at


def test_load_generation_is_deterministic_and_contains_requested_faults():
    profile = LoadProfile(seed=4, events_per_second=10, duration_seconds=2, aircraft=5, duplicate_percent=100)
    first, second = list(events(profile)), list(events(profile))
    assert [item["event_id"] for item in first] == [item["event_id"] for item in second]
    assert len(first) == 20
    assert len({item["event_id"] for item in first}) == 1


def test_burst_and_step_rates_are_bounded_and_explicit():
    burst = LoadProfile(pattern="burst", duration_seconds=10, events_per_second=20)
    step = LoadProfile(pattern="step", duration_seconds=10, events_per_second=20)
    assert rate_at(burst, 5) == 100
    assert rate_at(burst, 1) == 20
    assert rate_at(step, 9) == 80

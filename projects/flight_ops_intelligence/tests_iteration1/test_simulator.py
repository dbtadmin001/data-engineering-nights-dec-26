from projects.flight_ops_intelligence.modules.canonical import EventValidationError
from projects.flight_ops_intelligence.modules.opensky_ingestion import map_state_vector
from projects.flight_ops_intelligence.modules.simulator import FlightSimulator


def simulator(seed=42):
    return FlightSimulator(seed, 100, (-10, 20, 10, 40), 20, 20, 50)


def test_simulator_is_repeatable():
    assert list(simulator().states()) == list(simulator().states())
    assert list(simulator(43).states()) != list(simulator().states())


def test_simulator_exercises_required_profiles():
    states = list(simulator().states())
    valid = []
    invalid = 0
    for state in states:
        try:
            valid.append(map_state_vector(state, source="simulator"))
        except EventValidationError:
            invalid += 1
    assert invalid > 0
    assert any(event.altitude_feet is not None and event.altitude_feet < 5000 for event in valid)
    assert any(event.altitude_feet is not None and event.altitude_feet >= 10000 for event in valid)
    assert any(event.on_ground for event in valid)
    assert any(event.callsign is None or event.velocity_mps is None for event in valid)
    assert len({event.event_id for event in valid}) < len(valid)

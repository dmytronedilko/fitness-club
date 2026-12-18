"""Pure parts of lab 6: the Lamport clock, the linearizability check, the invariants of the history."""

from fitclub.coordination.check import verify
from fitclub.coordination.lamport import Lamport
from fitclub.coordination.linearizability import Op, check

# --- Lamport clock (D6.2)


def test_the_clock_grows_on_every_event():
    clock = Lamport()
    assert [clock.tick(), clock.tick(), clock.tick()] == [1, 2, 3]


def test_a_receive_jumps_over_the_timestamp_that_was_seen():
    clock = Lamport(2)
    assert clock.merge(10) == 11
    assert clock.merge(3) == 12  # an older timestamp does not move the clock back
    assert clock.tick() == 13


def test_a_send_is_before_its_receive():
    a, b = Lamport(), Lamport(40)
    sent = a.tick()
    received = b.merge(sent)
    assert sent < received


def test_concurrent_events_may_have_any_order_of_stamps():
    a, b = Lamport(), Lamport()
    assert a.tick() == b.tick() == 1  # equal stamps: nothing is said about the order, and none is claimed


# --- linearizability (D6.1)


def w(call, ret, value, client="a"):
    return Op("write", call, ret, arg=value, client=client)


def r(call, ret, value, client="b"):
    return Op("read", call, ret, result=value, client=client)


def test_a_sequential_history_is_linearizable():
    ok, order = check([w(0, 1, 1), r(2, 3, 1), w(4, 5, 2), r(6, 7, 2)])
    assert ok and [o.kind for o in order] == ["write", "read", "write", "read"]


def test_a_read_of_an_overwritten_value_is_not():
    assert check([w(0, 1, 1), w(2, 3, 2), r(4, 5, 1)])[0] is False


def test_overlapping_operations_may_go_in_any_order():
    # the read overlaps the write: it may see the old value (None) or the new one
    assert check([w(0, 10, 1), r(2, 3, None)])[0] is True
    assert check([w(0, 10, 1), r(2, 3, 1)])[0] is True


def test_a_read_cannot_go_back_in_time():
    # r1 saw 2, then (strictly later) r2 saw 1, while 1 was written before 2
    history = [w(0, 1, 1), w(2, 3, 2), r(4, 5, 2), r(6, 7, 1)]
    assert check(history)[0] is False


def test_a_read_after_the_write_returned_must_see_it():
    assert check([w(0, 1, 1), r(2, 3, None)])[0] is False  # a stale read
    assert check([w(0, 1, 1), r(2, 3, None)], initial=None)[0] is False


def test_an_operation_without_an_answer_may_have_taken_effect_or_not():
    lost = Op("write", 0, None, arg=7)
    assert check([lost, r(5, 6, 7)])[0] is True
    assert check([lost, r(5, 6, None)])[0] is True
    assert check([lost, r(5, 6, 7), r(7, 8, None)])[0] is False  # it cannot take effect and then not


def test_compare_and_swap():
    ok = Op("cas", 2, 3, arg=(1, 2), result=True)
    assert check([w(0, 1, 1), ok, r(4, 5, 2)])[0] is True
    assert check([w(0, 1, 1), Op("cas", 2, 3, arg=(9, 2), result=True)])[0] is False
    assert check([w(0, 1, 1), Op("cas", 2, 3, arg=(9, 2), result=False), r(4, 5, 1)])[0] is True


def test_the_initial_value_is_a_parameter():
    assert check([r(0, 1, 5)], initial=5)[0] is True
    assert check([r(0, 1, 5)], initial=None)[0] is False


# --- the invariants of the history of the resource


def row(seq, op, owner, generation, accepted=True, release_id=None, lamport=None):
    return {
        "seq": seq, "op": op, "owner": owner, "generation": generation, "accepted": accepted,
        "release_id": release_id, "lamport": lamport or seq,
    }  # fmt: skip


GOOD = [
    row(1, "register", "a", 5),
    row(2, "assign", "a", 5, release_id="r1"),
    row(3, "register", "b", 9),
    row(4, "assign", "a", 5, accepted=False, release_id="r2"),  # rejected: does not count
    row(5, "assign", "b", 9, release_id="r2"),
]


def test_a_correct_history_has_no_violations():
    assert verify(GOOD) == []


def test_an_accepted_write_of_an_old_generation_after_the_new_registration_is_found():
    broken = [*GOOD, row(6, "assign", "a", 5, release_id="r3")]
    assert [p[:2] for p in verify(broken)] == ["I2"]


def test_two_accepted_assignments_of_one_seat_are_found():
    broken = [*GOOD, row(6, "assign", "b", 9, release_id="r2")]
    assert [p[:2] for p in verify(broken)] == ["I3"]


def test_generations_must_grow_and_belong_to_the_owner_that_registered_them():
    assert [p[:2] for p in verify([row(1, "register", "a", 9), row(2, "register", "b", 5)])] == ["I1"]
    assert [p[:2] for p in verify([row(1, "register", "a", 5), row(2, "assign", "b", 5, release_id="r")])] == ["I5"]


def test_the_clock_of_the_resource_must_grow():
    assert [
        p[:2]
        for p in verify(
            [
                row(
                    1,
                    "register",
                    "a",
                    5,
                ),
                row(2, "assign", "a", 5, release_id="r", lamport=1),
            ]
        )
    ] == ["I4"]


def test_violations_before_the_start_of_a_run_are_not_reported_for_it():
    broken = [*GOOD, row(6, "assign", "a", 5, release_id="r3")]
    assert verify(broken, after=6) == []

"""The queue on a mutex and a condition variable, in both forms (О1.2, Д1.3)."""

import asyncio
import threading
import time

import pytest

from fitclub.compute.bounded_queue import Admission, AsyncQueue, ThreadQueue


def fill(queue, *items):
    for item in items:
        assert queue.reserve() is Admission.ACCEPTED
        queue.put(item)


@pytest.mark.parametrize("kind", [ThreadQueue, AsyncQueue])
def test_a_place_is_taken_by_the_reservation_not_by_the_put(kind):
    async def run():
        queue = kind(2)
        assert queue.reserve() is Admission.ACCEPTED
        assert queue.reserve() is Admission.ACCEPTED
        assert queue.reserve() is Admission.FULL
        queue.release()
        assert queue.reserve() is Admission.ACCEPTED

    asyncio.run(run())


@pytest.mark.parametrize("kind", [ThreadQueue, AsyncQueue])
def test_a_closed_queue_admits_nothing(kind):
    async def run():
        queue = kind(2)
        queue.close()
        assert queue.reserve() is Admission.CLOSED

    asyncio.run(run())


@pytest.mark.parametrize("kind", [ThreadQueue, AsyncQueue])
def test_put_and_release_need_a_reservation(kind):
    queue = kind(1)
    with pytest.raises(RuntimeError):
        queue.put("x")
    with pytest.raises(RuntimeError):
        queue.release()


def test_capacity_must_be_positive():
    with pytest.raises(ValueError):
        ThreadQueue(0)


def test_first_in_first_out_and_the_counts():
    queue: ThreadQueue[int] = ThreadQueue(3)
    fill(queue, 1, 2, 3)
    assert queue.counts() == (3, 0)
    assert queue.get() == 1
    assert queue.counts() == (2, 1)
    assert not queue.idle()
    queue.task_done()
    assert [queue.get(), queue.get()] == [2, 3]
    queue.task_done()
    queue.task_done()
    assert queue.idle()


def test_a_reservation_alone_means_the_queue_is_not_idle():
    queue: ThreadQueue[int] = ThreadQueue(1)
    queue.reserve()
    assert not queue.idle()


def test_an_empty_handed_worker_sleeps_until_put_wakes_it():
    queue: ThreadQueue[str] = ThreadQueue(1)
    got: list[str | None] = []
    worker = threading.Thread(target=lambda: got.append(queue.get()))
    worker.start()
    worker.join(0.2)
    assert worker.is_alive(), "get returned from an empty queue"
    fill(queue, "job")
    worker.join(2)
    assert got == ["job"]


def test_waiting_costs_no_processor_time():
    queue: ThreadQueue[str] = ThreadQueue(1)
    cpu: list[float] = []

    def work():
        before = time.thread_time()
        queue.get()
        cpu.append(time.thread_time() - before)

    worker = threading.Thread(target=work)
    worker.start()
    time.sleep(0.5)
    queue.close()
    worker.join(2)
    assert cpu and cpu[0] < 0.05


def test_close_lets_workers_drain_what_was_accepted():
    queue: ThreadQueue[int] = ThreadQueue(5)
    fill(queue, 1, 2, 3, 4, 5)
    queue.close()
    assert [queue.get() for _ in range(6)] == [1, 2, 3, 4, 5, None]


def test_close_waits_for_a_reservation_that_is_still_open():
    queue: ThreadQueue[str] = ThreadQueue(1)
    assert queue.reserve() is Admission.ACCEPTED
    queue.close()
    got: list[str | None] = []
    worker = threading.Thread(target=lambda: got.append(queue.get()))
    worker.start()
    worker.join(0.2)
    assert worker.is_alive(), "a worker left while a request was still being committed"
    queue.put("late")
    worker.join(2)
    assert got == ["late"]


def test_a_released_reservation_lets_a_closing_worker_leave():
    queue: ThreadQueue[str] = ThreadQueue(1)
    queue.reserve()
    queue.close()
    got: list[str | None] = []
    worker = threading.Thread(target=lambda: got.append(queue.get()))
    worker.start()
    worker.join(0.2)
    queue.release()
    worker.join(2)
    assert got == [None]


def test_many_producers_and_consumers_lose_and_duplicate_nothing():
    queue: ThreadQueue[int] = ThreadQueue(8)
    taken: list[int] = []
    deepest = 0

    def produce(start: int):
        nonlocal deepest
        for item in range(start, start + 500):
            while queue.reserve() is Admission.FULL:
                time.sleep(0.0005)
            queue.put(item)
            deepest = max(deepest, queue.counts()[0])

    def consume():
        while (item := queue.get()) is not None:
            taken.append(item)
            queue.task_done()

    consumers = [threading.Thread(target=consume) for _ in range(4)]
    producers = [threading.Thread(target=produce, args=(i * 500,)) for i in range(4)]
    for thread in consumers + producers:
        thread.start()
    for thread in producers:
        thread.join()
    queue.close()
    for thread in consumers:
        thread.join(5)
    assert sorted(taken) == list(range(2000))
    assert deepest <= 8


def test_coroutine_workers_wake_up_and_drain():
    async def run():
        queue: AsyncQueue[int] = AsyncQueue(10)
        taken: list[int] = []

        async def work():
            while (item := await queue.get()) is not None:
                taken.append(item)
                await asyncio.sleep(0)
                queue.task_done()

        workers = [asyncio.create_task(work()) for _ in range(3)]
        await asyncio.sleep(0.05)
        assert not any(w.done() for w in workers)
        fill(queue, *range(10))
        queue.close()
        await asyncio.wait_for(asyncio.gather(*workers), 2)
        assert sorted(taken) == list(range(10))
        assert queue.idle()

    asyncio.run(run())

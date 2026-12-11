"""Parallel midpoint, trapezoid and Simpson integration for C06."""
import json
import math
import multiprocessing as mp
import sys
import signal
from time import perf_counter


def pairwise(values):
    layer=list(values)
    while len(layer)>1:
        layer=[sum(layer[i:i+2]) for i in range(0,len(layer),2)]
    return layer[0] if layer else 0.0


def reduce_terms(values, order):
    if order=="compensated":
        return math.fsum(values)
    if order=="pairwise":
        return pairwise(values)
    return sum(values)


def numeric_partial(start, end, a, h, n, method, amplitude, base, order):
    def summands():
        for i in range(start, end):
            x = a + (i + 0.5 if method == "midpoint" else i) * h
            value = base + amplitude * math.sin(math.pi * x / 16) ** 2
            if method == "trapezoid":
                value *= 0.5 if i in (0, n) else 1
            elif method == "simpson":
                value *= 1 if i in (0, n) else (4 if i % 2 else 2)
            yield value

    # Pairwise reduction is applied to bounded chunks to keep memory bounded.
    if order=="pairwise":
        from itertools import islice
        source=summands()
        pieces=[]
        while block:=list(islice(source,8192)):
            pieces.append(pairwise(block))
        total=pairwise(pieces)
    else:
        total=reduce_terms(summands(),order)
    return total * (h/3 if method=="simpson" else h)


def work(start, end, a, h, n, method, amplitude, base, order, mode, shared, barrier, output, index, next_chunk=None):
    if next_chunk is None:
        total=numeric_partial(start,end,a,h,n,method,amplitude,base,order)
    else:
        pieces=[]
        while True:
            with next_chunk.get_lock():
                start=next_chunk.value
                next_chunk.value+=32768
            if start>=end:
                break
            pieces.append(numeric_partial(start,min(start+32768,end),a,h,n,method,amplitude,base,order))
        total=reduce_terms(pieces,order)
    if mode == "race":
        snapshot = shared.value
        barrier.wait(timeout=120)
        shared.value = snapshot + total
    elif mode == "locked":
        with shared.get_lock():
            shared.value += total
    else:
        output[index] = total


def integrate(params):
    a, b, n, workers, method, order, mode, base, amplitude = (
        params[k] for k in ("a", "b", "n", "workers", "method", "order", "mode", "A", "B")
    )
    started = perf_counter()
    ctx = mp.get_context("fork")
    shared = ctx.Value("d", 0.0, lock=(mode == "locked"))
    barrier = ctx.Barrier(workers) if mode == "race" else None
    output = ctx.Array("d", workers, lock=False)
    samples = n if method == "midpoint" else n + 1
    dynamic=params.get("schedule","static")=="dynamic"
    next_chunk=ctx.Value("q",0) if dynamic else None
    processes = [
        ctx.Process(target=work, args=(samples * i // workers, samples if dynamic else samples * (i + 1) // workers,
                   a, (b-a)/n, n, method, amplitude, base, order, mode, shared, barrier, output, i, next_chunk))
        for i in range(workers)
    ]
    def terminate(_signal, _frame):
        raise SystemExit(143)

    previous = signal.signal(signal.SIGTERM, terminate)
    try:
        for process in processes:
            process.start()
        for process in processes:
            process.join()
            if process.exitcode:
                raise RuntimeError("integration worker failed")
    finally:
        signal.signal(signal.SIGTERM, previous)
        for process in processes:
            if process.is_alive():
                process.kill()
                process.join()
    terms = list(output)
    if order == "reverse":
        terms.reverse()
    value = reduce_terms(terms,order) if mode == "local" else shared.value
    primitive = lambda t: (base + amplitude/2)*t - 4*amplitude/math.pi*math.sin(math.pi*t/8)
    reference = primitive(b) - primitive(a)
    return dict(value=value, reference=reference, error=abs(reference-value),
                time_ms=(perf_counter()-started)*1000, workers=workers, method=method, mode=mode)


if __name__ == "__main__":
    print(json.dumps(integrate(json.loads(sys.argv[1]))))

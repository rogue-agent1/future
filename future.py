#!/usr/bin/env python3
"""future - Future/Promise implementation with chaining and combinators."""
import sys, threading, time

class Future:
    def __init__(self):
        self._result = None
        self._error = None
        self._done = threading.Event()
        self._callbacks = []

    def set_result(self, value):
        self._result = value
        self._done.set()
        for cb in self._callbacks:
            cb(value)

    def set_error(self, err):
        self._error = err
        self._done.set()

    def result(self, timeout=None):
        self._done.wait(timeout=timeout)
        if self._error:
            raise self._error
        return self._result

    def is_done(self):
        return self._done.is_set()

    def then(self, fn):
        next_f = Future()
        def callback(value):
            try:
                next_f.set_result(fn(value))
            except Exception as e:
                next_f.set_error(e)
        if self._done.is_set():
            callback(self._result)
        else:
            self._callbacks.append(callback)
        return next_f

    def catch(self, fn):
        next_f = Future()
        def on_done():
            self._done.wait()
            if self._error:
                try:
                    next_f.set_result(fn(self._error))
                except Exception as e:
                    next_f.set_error(e)
            else:
                next_f.set_result(self._result)
        threading.Thread(target=on_done, daemon=True).start()
        return next_f

    @staticmethod
    def all(futures):
        result_f = Future()
        results = [None] * len(futures)
        done = [0]
        lock = threading.Lock()
        if not futures:
            result_f.set_result([])
            return result_f
        for i, f in enumerate(futures):
            def make_cb(idx):
                def cb(val):
                    with lock:
                        results[idx] = val
                        done[0] += 1
                        if done[0] == len(futures):
                            result_f.set_result(results)
                return cb
            f._callbacks.append(make_cb(i))
            if f.is_done():
                make_cb(i)(f._result)
        return result_f

    @staticmethod
    def race(futures):
        result_f = Future()
        set_once = [False]
        lock = threading.Lock()
        for f in futures:
            def cb(val):
                with lock:
                    if not set_once[0]:
                        set_once[0] = True
                        result_f.set_result(val)
            f._callbacks.append(cb)
            if f.is_done():
                cb(f._result)
        return result_f

def test():
    f = Future()
    threading.Thread(target=lambda: (time.sleep(0.01), f.set_result(42)), daemon=True).start()
    assert f.result(timeout=1) == 42
    f2 = Future()
    f2.set_result(10)
    f3 = f2.then(lambda x: x * 2).then(lambda x: x + 1)
    assert f3.result(timeout=1) == 21
    futures = []
    for i in range(3):
        fi = Future()
        fi.set_result(i)
        futures.append(fi)
    all_f = Future.all(futures)
    assert all_f.result(timeout=1) == [0, 1, 2]
    fa = Future(); fb = Future()
    fb.set_result("fast")
    race_f = Future.race([fa, fb])
    assert race_f.result(timeout=1) == "fast"
    empty = Future.all([])
    assert empty.result(timeout=1) == []
    print("All tests passed!")

if __name__ == "__main__":
    test() if "--test" in sys.argv else print("future: Future/Promise. Use --test")

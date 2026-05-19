"""
ASYNC LINK CHECKER — Learning Project
======================================

A concurrent URL checker built in 4 stages.
Each stage adds one async concept on top of the previous.

REQUIREMENTS:
    pip install aiohttp

USAGE:
    python link_checker.py
"""

import asyncio
import time
from dataclasses import dataclass
from typing import Optional

import aiohttp


# ─────────────────────────────────────────────────────────────────
# STAGE 1: One URL at a time (proves we can do async HTTP at all)
# ─────────────────────────────────────────────────────────────────

async def check_one_v1(url: str) -> None:
    """Fetch a single URL and print its status. This is the 'hello world'."""
    async with aiohttp.ClientSession() as session:
        async with session.get(url) as response:
            print(f"{url} -> {response.status}")


# Notice `async with`:
#   - aiohttp.ClientSession() must be opened and closed asynchronously.
#   - Same for the response.
#   - `async with` is just `with` for async context managers — anything
#     that needs setup/teardown that might involve I/O.


# ─────────────────────────────────────────────────────────────────
# STAGE 2: Check many URLs concurrently with gather()
# ─────────────────────────────────────────────────────────────────

async def check_one_v2(session: aiohttp.ClientSession, url: str) -> None:
    """Note we now PASS IN the session. Don't create one per request!
    Creating sessions is expensive; share one across the whole run."""
    async with session.get(url) as response:
        print(f"{url} -> {response.status}")


async def check_many_v2(urls: list[str]) -> None:
    async with aiohttp.ClientSession() as session:
        # gather schedules ALL of these concurrently and waits for all.
        await asyncio.gather(*(check_one_v2(session, u) for u in urls))


# The `*(...)` unpacks the generator into separate arguments for gather.
# gather(coro1, coro2, coro3, ...) — that's its signature.


# ─────────────────────────────────────────────────────────────────
# STAGE 3: Return structured results + handle errors
# ─────────────────────────────────────────────────────────────────

@dataclass
class LinkResult:
    url: str
    status: Optional[int]      # None if it failed
    elapsed: float             # seconds
    error: Optional[str]       # None if success


async def check_one_v3(session: aiohttp.ClientSession, url: str) -> LinkResult:
    """Now it returns a result instead of just printing. Handles errors."""
    start = time.perf_counter()
    try:
        # timeout=10 means abort the request if it takes longer than 10s.
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as response:
            elapsed = time.perf_counter() - start
            return LinkResult(url=url, status=response.status, elapsed=elapsed, error=None)
    except asyncio.TimeoutError:
        return LinkResult(url, None, time.perf_counter() - start, "timeout")
    except aiohttp.ClientError as e:
        return LinkResult(url, None, time.perf_counter() - start, f"client error: {e}")
    except Exception as e:
        return LinkResult(url, None, time.perf_counter() - start, f"other: {e}")


# Key lesson: exceptions inside a coroutine propagate just like regular
# functions. Wrap them in try/except so ONE bad URL doesn't kill the batch.
# (If you don't, asyncio.gather will raise and cancel the others — bad UX.)


# ─────────────────────────────────────────────────────────────────
# STAGE 4: Final version with concurrency limit (Semaphore) + report
# ─────────────────────────────────────────────────────────────────

async def check_one_final(
    session: aiohttp.ClientSession,
    semaphore: asyncio.Semaphore,
    url: str,
) -> LinkResult:
    """A Semaphore caps how many can run at once. If max_concurrent=10
    and you have 1000 URLs, only 10 run at a time. The rest wait.
    Without this, you'd open 1000 sockets and probably crash or get
    rate-limited."""
    async with semaphore:   # waits here if 10 are already running
        return await check_one_v3(session, url)


async def check_links(urls: list[str], max_concurrent: int = 10) -> list[LinkResult]:
    semaphore = asyncio.Semaphore(max_concurrent)
    async with aiohttp.ClientSession() as session:
        tasks = [
            asyncio.create_task(check_one_final(session, semaphore, url))
            for url in urls
        ]
        # gather on tasks works the same as on coroutines.
        return await asyncio.gather(*tasks)


def print_report(results: list[LinkResult]) -> None:
    """Pure synchronous function — no async needed here, just printing."""
    print("\n" + "═" * 60)
    print(f"{'URL':<40} {'STATUS':<10} {'TIME':<8}")
    print("═" * 60)

    ok = slow = broken = 0
    for r in results:
        if r.error:
            icon, label, broken = "Broken", r.error, broken + 1
        elif r.status and 200 <= r.status < 300:
            if r.elapsed > 2.0:
                icon, label, slow = "Slow ", f"{r.status} slow", slow + 1
            else:
                icon, label, ok = "Ok", str(r.status), ok + 1
        else:
            icon, label, broken = "Broken", str(r.status), broken + 1

        url_short = r.url if len(r.url) <= 38 else r.url[:35] + "..."
        print(f"{icon} {url_short:<37} {label:<10} {r.elapsed:.2f}s")

    print("═" * 60)
    print(f"Total: {len(results)} | OK: {ok} | Slow: {slow} | Broken: {broken}")


# ─────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────

async def main() -> None:
    urls = [
        "https://www.python.org",
        "https://docs.python.org/3/library/asyncio.html",
        "https://realpython.com",
        "https://httpbin.org/delay/3",        # forces ~3s -> "slow"
        "https://httpbin.org/status/404",     # broken
        "https://httpbin.org/status/500",     # broken
        "https://this-domain-does-not-exist-12345.com",  # DNS error
        "https://github.com",
        "https://news.ycombinator.com",
        "https://www.wikipedia.org",
    ]

    start = time.perf_counter()
    results = await check_links(urls, max_concurrent=5)
    elapsed = time.perf_counter() - start

    print_report(results)
    print(f"\nTotal wall time: {elapsed:.2f}s")
  


if __name__ == "__main__":
    asyncio.run(main())

"""
Proves the async conversion (core/llm_client.py + agent/planner.py) delivers
real concurrency, not just `async def` keywords with blocking calls hidden
inside. Two calls with a simulated 0.5s LLM latency each should complete in
~0.5s total when run concurrently, not ~1.0s.
"""
import asyncio
import time


class _FakeSlowLLM:
    def __init__(self, delay=0.3):
        self.delay = delay
        self.call_count = 0

    async def generate_sql(self, messages, max_retries=3):
        self.call_count += 1
        await asyncio.sleep(self.delay)
        return {"sql": "SELECT COUNT(*) as n FROM customers", "reasoning": "counting"}, "{}"


def test_concurrent_agentic_loop_calls_are_faster_than_sequential(app_module, tmp_path):
    agent = app_module.agent
    agent.llm = _FakeSlowLLM(delay=0.3)

    csv_path = tmp_path / "customers.csv"
    csv_path.write_text("id,name\n1,alice\n2,bob\n")
    agent.spark_engine.register_file(str(csv_path), "t_x__customers")
    table_map = {"customers": "t_x__customers"}

    async def run():
        t0 = time.monotonic()
        await agent.run_agentic_loop("q1", table_map)
        await agent.run_agentic_loop("q2", table_map)
        sequential = time.monotonic() - t0

        t0 = time.monotonic()
        await asyncio.gather(
            agent.run_agentic_loop("q3", table_map),
            agent.run_agentic_loop("q4", table_map),
        )
        concurrent = time.monotonic() - t0
        return sequential, concurrent

    sequential, concurrent = asyncio.run(run())

    # Generous threshold to absorb test overhead -- the point is a clear,
    # unmistakable gap, not a precise 2x.
    assert concurrent < sequential * 0.75, (
        f"expected concurrent ({concurrent:.2f}s) to be meaningfully faster than "
        f"sequential ({sequential:.2f}s) -- if not, something is blocking the event loop"
    )

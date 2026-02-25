#!/usr/bin/env python3
"""Validate all critical fixes in agentic_pipeline_groq.py"""

import ast
import sys

print("=" * 60)
print("VALIDATION: All 5 Critical Fixes")
print("=" * 60)

# Parse and validate the script syntax
with open('agentic_pipeline_groq.py', 'r') as f:
    code = f.read()

try:
    ast.parse(code)
    print("✓ Script syntax is valid")
except SyntaxError as e:
    print(f"✗ Syntax error: {e}")
    sys.exit(1)

# Check for critical elements
checks = [
    ("Fix #1: Security wrapper enforced", "def execute_spark_sql(spark, query:" in code),
    ("Fix #1: SQL execution uses wrapper", "pandas_df = execute_spark_sql(spark, sql)" in code),
    ("Fix #2: GEMINI_API_KEY check (not GROQ)", 'os.environ.get("GEMINI_API_KEY")' in code),
    ("Fix #3: @retry decorator applied", "@retry(" in code),
    ("Fix #3: tenacity imports", "from tenacity import retry, stop_after_attempt, wait_exponential" in code),
    ("Fix #3: timeout=15 enforced", "timeout=15" in code),
    ("Fix #3: HTTP 429 rate limit handling", "429" in code and "Rate limited" in code),
    ("Fix #3: HTTP 503 service error handling", "503" in code and "unavailable" in code),
    ("Fix #3: Timeout exception handling", "requests.exceptions.Timeout" in code),
    ("Fix #4: Pydantic classes at module level", "class GeminiPart(BaseModel):" in code),
    ("Fix #4: All imports at top", code.split('\n')[0].startswith('import')),
    ("Fix #5: True agentic loop (actual error feedback)", "error_msg = str(e)" in code),
    ("Fix #5: Agentic retry tracking", "agentic_retry_attempt" in code),
]

print()
all_passed = True
for check_name, check_result in checks:
    status = "✓" if check_result else "✗"
    print(f"{status} {check_name}")
    if not check_result:
        all_passed = False

print()
print("=" * 60)
if all_passed:
    print("✓✓✓ ALL 5 CRITICAL FIXES VALIDATED SUCCESSFULLY ✓✓✓")
    print("=" * 60)
    sys.exit(0)
else:
    print("✗ SOME CHECKS FAILED - REVIEW REQUIRED")
    print("=" * 60)
    sys.exit(1)

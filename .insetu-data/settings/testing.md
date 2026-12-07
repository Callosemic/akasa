---
commands:
  unit:
    template: "python3 tests/run_unit_tests.py {tests} --junitxml={junit_xml}"
    timeout: 300
---

Test commands that inSetu's Tests tab may run for this repository (ADR 0108). A person approves each template once in the Tests tab before it runs; a changed template needs a new approval.

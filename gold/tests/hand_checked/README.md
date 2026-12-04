# Hand-checked cases

Each test here returns the expected rows that gold does not reproduce, so a
pass means every row matched. The expected values were worked out by querying
silver (`data/silver/stop_events`) and the reference tables directly, not
through these models, on service date 2026-11-30. They need the real data, so
the pytest fixture run leaves them out with `--exclude tag:hand_checked`.

Times are UTC. 2026-11-30 is a Monday and Boston is UTC-5, so 11:57 UTC is
06:57 local and hour of week 6.

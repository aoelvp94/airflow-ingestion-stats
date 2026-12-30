# Benchmark notes

Details for the overhead numbers in the README. The numbers themselves are not repeated here;
see [README Overhead](../README.md#overhead) and the raw runs in
[bench/results/2026-12-04-m4.json](../bench/results/2026-12-04-m4.json) and
[bench/results/2026-12-04-m4.csv](../bench/results/2026-12-04-m4.csv).

## How the run was prepared

The command was `just bench --runs 5 --sizes 100000 1000000 --out 2026-12-04-m4.json`, after
`docker pause` on the 28 unrelated containers that were running on this machine. Those containers
were unpaused when the run finished. The project's own three compose services stayed up.

`just bench` starts the local services first. Pause other containers on the machine if you can;
this run did.

## Machine and software

Machine: Mac16,1, Apple M4, 10 cores, 25,769,803,776 bytes of RAM (24 GiB), macOS 27.2.1. Docker
client 28.5.1, server 29.9.2, Docker Desktop with 10 CPUs and 14,636,097,536 bytes of memory.
Python 3.12.12, Apache Airflow 3.4.0, providers common-sql 2.4.0, amazon 9.39.0, http 6.3.0,
postgres 7.1.1, openlineage 2.21.0, psycopg 3.3.6, airflow-ingestion-stats 0.1.0. Local services:
`postgres:17.6` and `rustfs/rustfs:1.0.7`.

## Load averages

Load averages: 5.14, 9.74, 16.04 after the 240 s pause wait, before `just bench`. At the start of
the measured runs (after seeding): 5.2890625, 9.689453125, 15.98291015625. During the 130 measured
runs, load 1 ranged from 5.255859375 to 11.908203125, median 7.993408203125. At the end:
11.0693359375, 8.81689453125, 9.767578125.

## Method notes kept next to the table

The README still states the comparison modes, median aggregation, OpenLineage/StatsD setup, HTTP
payload sizes, and how to re-run the benchmark. Those belong with the numbers; this file only holds
the machine noise that a first-time reader can skip.

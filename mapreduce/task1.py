"""
Task 1 - mrjob MapReduce implementation.

Input: taxi_1m.csv (also reused for Task 4 at 100k/500k/1m/2m row sizes).

Required computation: for every non-null PULocationID, compute
  (i) trip_count  = number of trips
  (ii) avg_fare    = average fare_amount
considering only rows where fare_amount is non-null and fare_amount >= 0.

Output columns: PULocationID, trip_count, avg_fare (as key, [trip_count, avg_fare])

Mapper key/value and shuffle boundary (see observations.pdf Task 1 write-up):
  - Mapper key   = PULocationID (int)
  - Mapper value = fare_amount (float) for that single trip
  - What crosses the shuffle boundary: every (PULocationID, fare_amount) pair
    emitted by every mapper is grouped by PULocationID, so each reducer
    invocation receives one PULocationID plus an iterator over every
    fare_amount value routed to that key from all mappers combined.

Run with the mrjob local runner from the project root:
  python mapreduce/task1.py data/taxi_1m.csv > /tmp/task1_mrjob_out.jsonl
"""

# AI-ASSISTED: A1 (see ai/ai_usage.md)

import csv
from io import StringIO

from mrjob.job import MRJob

PULOCATIONID_COL = 7
FARE_AMOUNT_COL = 10


class Task1Aggregation(MRJob):
    def mapper(self, _, line):
        try:
            row = next(csv.reader(StringIO(line)))
        except StopIteration:
            return
        if len(row) <= FARE_AMOUNT_COL:
            return

        pu_raw = row[PULOCATIONID_COL]
        fare_raw = row[FARE_AMOUNT_COL]
        if not pu_raw or not fare_raw:
            return

        try:
            pu_location_id = int(pu_raw)
            fare_amount = float(fare_raw)
        except ValueError:
            # Header row (non-numeric fields) or malformed row - skip.
            return

        if fare_amount < 0:
            return

        yield pu_location_id, fare_amount

    def reducer(self, pu_location_id, fare_amounts):
        count = 0
        total = 0.0
        for fare_amount in fare_amounts:
            count += 1
            total += fare_amount
        yield pu_location_id, [count, total / count]


if __name__ == "__main__":
    Task1Aggregation.run()

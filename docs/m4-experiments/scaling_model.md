# Scaling model

All numeric results are labelled Measured, Calculated, or Assumed. The model is a planning estimate based on the experiment files and the exam workload.

## Inputs

| Input | Value | Label |
|---|---:|---|
| Processor drain capacity | 113 to 120 records/s | Measured, E2 step and F1 drain |
| Ingestion capacity | At least 244 records/s with 0 failed | Measured, E2 step |
| National peak | 815 records/s | Assumed from exam requirement |
| National average | 611 records/s | Assumed from exam requirement |
| Headroom | 30% | Assumed planning margin |
| Existing partitions | 6 | Measured from topic status during E3 investigation |
| Database quorum baseline | 3 nodes, majority 2 of 3 | Assumed from prototype design |

## Calculations

Peak with headroom: Calculated 815 x 1.30 = 1,059.5 records/s.

Average with headroom: Calculated 611 x 1.30 = 794.3 records/s.

Processors: Calculated ceiling(1,059.5 / 113) = 10 processor instances. Using the measured high end of 120 records/s gives 9. I recommend 10, using the lower observed capacity.

Partitions: Calculated minimum 10 to keep work available for 10 processor instances. Assumed deployment choice: 12 partitions for extra distribution and rebalance room. The measured prototype had 6 and would need repartitioning. More partitions do not raise database write capacity by themselves.

Ingestion APIs: The measured 244 records/s was accepted by the existing 2 API instances. Calculated capacity per API under an even split is 244 / 2 = 122 records/s. Calculated ceiling(1,059.5 / 122) = 9 API instances. This assumes linear scaling and that the broker and network do not bottleneck first.

Database nodes: Assumed minimum 3 nodes to keep the tested 2 of 3 quorum. The experiment files do not measure a per-node database write limit, so they do not support a capacity-based node count above this minimum. Benchmark database writes before increasing this number.

## Where linear scaling may fail

A single hot district can overload one key or range. Database write capacity may become the limit before API capacity. Cross-zone latency increases replicated write time. Coordination overhead grows as processors, partitions, and database ranges are added. Partitioning cannot fix a single hot key.

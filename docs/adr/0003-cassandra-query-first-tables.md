# ADR 0003: Cassandra query-first tables

## Status
Accepted

## Decision
Denormalize into `fixture_placement_by_club` and `item_placement_by_club_item`; TWCS for history.

## Rationale
Same technology as supplier MDM (#1) but **different data model** — wide rows for spatial queries, not golden-record survivorship.

# Readers ledger

Rows classified `reader` in `docs/spec_ledger.md`. They are not storage. A future readers crate consumes the claim feed; this file is the list that crate has to port. The core does not implement them.

| file | test | status | task | note |
|---|---|---|---|---|
| hypergraph_m7 | flow_vector_derivation_directed_only | reader | F5 | flow vectors leave the core; the example reader is the port |
| hypergraph_m7 | quantized_direction_region_scan | reader | F5 | flow vectors leave the core |
| hypergraph_m7 | anomaly_forbidden_direction_bbox | reader | F5 | flow-vector anomaly scan leaves the core |
| hypergraph_m7 | bus_idempotency_reopen_rebuilds_flow_index | reader | F5 | flow-vector index leaves the core |
| space_tower | wave1_registry_tree_and_catalog | reader | READERS | placement, density, mirror, flow (D-050-7) |
| space_tower | wave3_register_or_get_racing_id | reader | READERS | placement, density, mirror, flow (D-050-7) |
| space_tower | wave3_density_tracks_writes | reader | READERS | placement, density, mirror, flow (D-050-7) |
| space_tower | wave3_density_durable_after_reopen | reader | READERS | placement, density, mirror, flow (D-050-7) |
| space_tower | wave3_descent_conformance_fixture | reader | READERS | placement, density, mirror, flow (D-050-7) |
| space_tower | wave4_cross_space_flow_vector | reader | READERS | placement, density, mirror, flow (D-050-7) |
| space_tower | wave4_same_space_flow_vector_regression | reader | READERS | placement, density, mirror, flow (D-050-7) |
| space_tower | wave4_no_common_ancestor_no_vector | reader | READERS | placement, density, mirror, flow (D-050-7) |
| universe_invariants | inv_nex_endpoint_exists_blocks_space_removal | reader | READERS | universe module (D-050-7) |
| universe_invariants | inv_nex_append_only_tombstone_as_of | reader | READERS | universe module (D-050-7) |
| universe_invariants | inv_uni_void_ratio_statistics | reader | READERS | universe module (D-050-7) |
| universe_invariants | pin_roundtrip_embedded | reader | READERS | universe module (D-050-7) |
| universe_invariants | inv_epi_append_only_observe_after_projected | reader | READERS | universe module (D-050-7) |
| universe_plan | inv_uni_projected_placement_edges | reader | READERS | universe module (D-050-7) |
| universe_plan | nexus_write_visible_in_graph | reader | READERS | universe module (D-050-7) |
| universe_plan | inv_uni_void_empty_universe | reader | READERS | universe module (D-050-7) |
| universe_plan | ephemeris_append_and_presence | reader | READERS | universe module (D-050-7) |
| universe_probe | path_of_five_is_one_constellation | reader | READERS | universe module (D-050-7) |
| universe_probe | detection_respects_edge_weights | reader | READERS | universe module (D-050-7) |
| universe_probe | contract_keeps_every_crossing_edge | reader | READERS | universe module (D-050-7) |
| universe_probe | center_periphery_is_byte_stable | reader | READERS | universe module (D-050-7) |
| universe_probe | sorted_edges_include_endpoints_in_key | reader | READERS | universe module (D-050-7) |
| universe_punchlist | placement_edge_order_is_stable_across_instances | reader | READERS | universe module (D-050-7) |
| universe_punchlist | graze_nexus_ids_distinct_for_transposed_pairs | reader | READERS | universe module (D-050-7) |
| universe_punchlist | inv_eph_unclustered_zero_weight_graze | reader | READERS | universe module (D-050-7) |
| universe_punchlist | thousand_hyperedges_on_one_endpoint_all_survive | reader | READERS | universe module (D-050-7) |
| universe_punchlist | hyperedge_ids_72_and_200_both_survive | reader | READERS | universe module (D-050-7) |
| universe_punchlist | coords_72_and_200_have_disjoint_incidence | reader | READERS | universe module (D-050-7) |
| universe_punchlist | transfer_resumes_from_injected_copying_phase | reader | READERS | universe module (D-050-7) |
| universe_punchlist | universe_graph_rebuilds_are_byte_stable | reader | READERS | universe module (D-050-7) |
| universe_punchlist | ephemeris_frame_queries_testimony | reader | READERS | universe module (D-050-7) |

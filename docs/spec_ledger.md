# Spec-port ledger

One row per 0.4.1 integration test (30 files, still on branch `0.4.x` at tag `v0.4.1`).
Status is **core** (ported in the named task), **reader** (moves to `READERS_PLAN.md`), **retired** (the decision record in the note), or **sync** (0.5.3).
`scripts/check.sh` fails if any row has another status.
Unit tests inside `src/` travel with the module they sit in; they are not a second ledger.

| file | test | status | task | note |
|---|---|---|---|---|
| concurrent_db_phase_c | lazy_hilbert_shards_spawn_on_first_write | retired | R1 | D-SC3: shards are hash(id) mod N, not lazy Hilbert ranges |
| concurrent_db_phase_c | parallel_branch_writes_no_overlap | core | T3 | branch and merge semantics |
| concurrent_db_phase_c | merge_fast_forward_non_conflicting | core | T3 | branch and merge semantics |
| concurrent_db_phase_c | merge_conflict_detection | core | T3 | branch and merge semantics |
| concurrent_db_phase_c | merge_prefer_higher_revision | core | T3 | branch and merge semantics |
| concurrent_db_phase_c | shard_parallel_same_branch | core | T3 | branch and merge semantics |
| concurrent_db_phase_c | query_bbox_on_branch_sees_overlay_not_main | core | T3 | branch and merge semantics |
| concurrent_db | fire_and_forget_insert_visible_after_sync | core | S1 | CRCW facade semantics |
| concurrent_db | concurrent_enqueues_from_multiple_threads | core | S1 | CRCW facade semantics |
| concurrent_db | concurrent_reads_while_writing | core | S1 | CRCW facade semantics |
| concurrent_db | v4_format_written_on_create | retired | R5 | D-ID5: V4 create is refused; R5 asserts format V6 |
| concurrent_db | durability_after_reopen | core | S1 | CRCW facade semantics |
| crcw_correctness | tombstone_resurrection | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | tombstone_resurrection_across_seal_boundary | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | latest_wins | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | include_tombstones_regression | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | seal_window_no_duplicate_records_under_load | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | read_txn_repeatable_under_concurrent_writes | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | stable_advances_past_failed_group_commit | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | failed_group_not_resurrected_on_reopen | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | query_bbox_respects_space_hilbert_precision_in_shard_prune | retired | R1 | D-SC3: shard prune by curve key |
| crcw_correctness | allocation_registration_not_visible_to_stable | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | stable_revision_lag_and_catch_up | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | endpoint_space_multi_shard_writes_isolated | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | large_space_id_register_and_write | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | branch_overlay_keys_do_not_collide | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | insert_many_round_trip | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | lazy_shard_provisioning | retired | R1 | D-SC3: hash shards are not lazily provisioned ranges |
| crcw_correctness | branch_overlay_survives_reopen | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | as_of_survives_auto_compaction_with_keep_all | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | latest_only_compaction_drops_history | retired | W5 | D-050-36: LatestOnly is retired; history is never dropped |
| crcw_correctness | branch_base_blocks_survive_main_compaction | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | compaction_removes_superseded_blocks_without_branches | retired | W5 | D-050-36: compaction keeps superseded blocks (see compaction_keeps_superseded_revisions) |
| crcw_correctness | sync_barrier_publishes_enqueued_writes | core | W5 | watermarks, compaction, repeatable read |
| crcw_correctness | origin_point_hilbert_key_cached_on_insert | retired | C1 | D-SC3: cached Hilbert key is not identity |
| derivation_phase6 | per_session_watermark_independent_advance | core | F1 | internal derivation bus |
| derivation_phase6 | pipeline_lag_one_session_only | core | F1 | internal derivation bus |
| derivation_phase6 | backpressure_isolates_flooding_session | core | F1 | internal derivation bus |
| derivation_phase6 | crash_recovery_per_session_gap | core | F1 | internal derivation bus |
| derivation_phase6 | delete_tombstone_ordering_cross_session | core | F1 | internal derivation bus |
| derivation_phase6 | hash_partition_preserves_per_edge_order | core | F1 | internal derivation bus |
| durability | writes_visible_after_sync_and_reopen | core | W2 | durability across reopen |
| durability | flushed_data_survives_reopen | core | W2 | durability across reopen |
| durability | branches_persist_across_restart | core | W2 | durability across reopen |
| durability | branch_counter_unique_after_restart | core | W2 | durability across reopen |
| fast_path_phase7 | fast_path_disabled_uses_wal | core | W2 | timed fast path and retirement gates |
| fast_path_phase7 | fast_path_seal_within_deadline | core | W2 | timed fast path and retirement gates |
| fast_path_phase7 | fast_path_timeout_falls_back_to_wal | core | W2 | timed fast path and retirement gates |
| fast_path_phase7 | fast_path_injected_sync_failure_surfaces_error | core | W2 | timed fast path and retirement gates |
| fast_path_phase7 | fast_path_crash_before_checkpoint_quarantines | core | W2 | timed fast path and retirement gates |
| fast_path_phase7 | fast_path_crash_after_commit_survives_reopen | core | W2 | timed fast path and retirement gates |
| fast_path_phase7 | fast_path_regression_uncommitted_not_visible_until_checkpoint | core | W2 | timed fast path and retirement gates |
| fast_path_phase7 | fast_path_regression_commit_session_wal_and_intent | core | W2 | timed fast path and retirement gates |
| fast_path_phase7 | fast_path_regression_durable_without_checkpoint_surfaces_error | core | W2 | timed fast path and retirement gates |
| frame_session_phase5 | session_scope_admits_only_listed_sessions | core | T1 | session-scoped frames |
| frame_session_phase5 | cross_session_supersession_by_authorship_not_arrival | core | T1 | session-scoped frames |
| frame_session_phase5 | select_contested_surfaces_conflict_under_session_scope | core | T1 | session-scoped frames |
| frame_session_phase5 | version_vector_pin_excludes_later_fast_session_writes | core | T1 | session-scoped frames |
| frame_session_phase5 | retrospective_session_trajectory_by_as_of | core | T1 | session-scoped frames |
| frame_session_phase5 | session_scope_persists_after_reopen | core | T1 | session-scoped frames |
| frame_session_phase5 | empty_session_scope_rejected | core | T1 | session-scoped frames |
| frame_session_phase5 | cross_session_staleness_when_upstream_superseded | core | T1 | session-scoped frames |
| hardening_epoch_reads | read_txn_sees_session_write_after_sync | core | T6 | epoch-safe reads and dormant sessions |
| hardening_epoch_reads | read_txn_hides_session_minted_after_open | core | T6 | epoch-safe reads and dormant sessions |
| hardening_epoch_reads | read_txn_repeatable_across_concurrent_writes | core | T6 | epoch-safe reads and dormant sessions |
| hardening_epoch_reads | dormant_session_visible_after_reopen_and_new_session_write | core | T6 | epoch-safe reads and dormant sessions |
| hardening_legacy_embed | legacy_roundtrip_above_u32 | core | C1 | legacy revision embedding |
| hardening_legacy_embed | legacy_order_preserved_across_u32_boundary | core | C1 | legacy revision embedding |
| hardening_legacy_embed | legacy_ceiling_below_real_hlc_era | core | C1 | legacy revision embedding |
| hardening_retirement | retirement_requires_gates_through_highest_revision | core | W2 | embedded commit certifies the gates; a live writer still blocks unlink |
| hardening_retirement | append_after_gates_blocks_retirement | core | W2 | close refuses a pending intent |
| hardening_wave_e | reserved_arbiter_id_rejected | core | T2 | reserved arbiter threshold |
| hardening_wave_e | try_insert_hyperedge_surfaces_derivation_backpressure | core | F1 | derivation backpressure |
| hardening_wave_e | purge_resolved_errors_respects_retention_policy | core | W6 | error retention |
| hlc_revision | v4_database_open_and_allocate_legacy_embedded | retired | R5 | D-ID5: opening a V4 directory returns UnsupportedFormat |
| hlc_revision | legacy_orders_before_hlc_era_stamps | core | C1 | revision order |
| hlc_revision | global_allocator_monotone_in_session_zero | core | C1 | revision order |
| hypergraph_m1 | hyperedge_insert_query_and_delete | core | C4 | local hyperedge validation |
| hypergraph_m1 | endpoint_index_returns_incident_edges_only | core | C4 | local hyperedge validation |
| hypergraph_m1 | directed_hub_post_filter | core | C4 | local hyperedge validation |
| hypergraph_m1 | typed_insert_enforces_oblig_directed | core | C4 | local hyperedge validation |
| hypergraph_m1 | v1_payload_decodes_as_undirected_after_insert_via_codec | core | C4 | local hyperedge validation |
| hypergraph_m1 | directed_edge_missing_tail_rejected | core | C4 | local hyperedge validation |
| hypergraph_m2 | v2_index_point_layout_integration | retired | F2 | endpoint index layouts V1/V2/V3 are replaced |
| hypergraph_m2 | directional_incidence_index_resident_hub | core | F2 | incidence semantics |
| hypergraph_m2 | symmetric_incidence_matches_v1_semantics | core | F2 | incidence semantics |
| hypergraph_m2 | delete_tombstones_polarity_specific_rows | core | F2 | incidence semantics |
| hypergraph_m2 | dual_layout_mixed_era | retired | F2 | endpoint index layouts V1/V2/V3 are replaced |
| hypergraph_m2 | compaction_lazy_rewrite_migrates_v1_rows | retired | F2 | endpoint index layouts V1/V2/V3 are replaced |
| hypergraph_m2 | degree_count_matches_incidence_without_extra_fetch | core | F2 | incidence semantics |
| hypergraph_m2 | upgrade_endpoint_index_layout_persists | retired | F2 | endpoint index layouts V1/V2/V3 are replaced |
| hypergraph_m3 | forward_chain_levels | core | T5 | frame-scoped traversal |
| hypergraph_m3 | backward_chain_levels | core | T5 | frame-scoped traversal |
| hypergraph_m3 | both_mode_symmetric_undirected | core | T5 | frame-scoped traversal |
| hypergraph_m3 | co_tail_reported_not_expanded | core | T5 | frame-scoped traversal |
| hypergraph_m3 | b_connectivity_conjunctive | core | T5 | frame-scoped traversal |
| hypergraph_m3 | kind_filter | core | T5 | frame-scoped traversal |
| hypergraph_m3 | max_depth_truncation | core | T5 | frame-scoped traversal |
| hypergraph_m3 | acyclic_dag_and_cycle | core | T5 | frame-scoped traversal |
| hypergraph_m3 | v1_index_layout_traversal | core | T5 | frame-scoped traversal |
| hypergraph_m3 | inactive_edge_excluded | core | T5 | frame-scoped traversal |
| hypergraph_m4 | derivation_bus_processes_on_sync | core | F1 | derivation, import, delta-merge |
| hypergraph_m4 | index_only_matches_full_query_after_sync | core | F1 | derivation, import, delta-merge |
| hypergraph_m4 | delete_tombstone_ordering_on_bus | core | F1 | derivation, import, delta-merge |
| hypergraph_m4 | bulk_import_applicative_errors_and_commit | core | F1 | derivation, import, delta-merge |
| hypergraph_m4 | bulk_import_over_budget_aborts | core | F1 | derivation, import, delta-merge |
| hypergraph_m4 | delete_not_visible_after_delta_merge_before_derivation | core | F1 | derivation, import, delta-merge |
| hypergraph_m4 | delete_recovery_on_reopen_rederives_tombstone | core | F1 | derivation, import, delta-merge |
| hypergraph_m4 | crash_recovery_reopen_rederives_index | core | F1 | derivation, import, delta-merge |
| hypergraph_m4 | backpressure_rejects_writes_when_pending_flooded | core | F1 | derivation, import, delta-merge |
| hypergraph_m5 | v3_provenance_roundtrip_after_reopen | core | T2 | judgments, provenance, errors |
| hypergraph_m5 | judgment_pin_rejects_wrong_revision | core | T2 | judgments, provenance, errors |
| hypergraph_m5 | judgment_region_query_finds_colocated_record | core | T2 | judgments, provenance, errors |
| hypergraph_m5 | import_errors_persist_in_companion_error_space | core | T2 | judgments, provenance, errors |
| hypergraph_m5 | per_space_error_isolation | core | T2 | judgments, provenance, errors |
| hypergraph_m5 | resolve_operation_error_tombstones_record | core | T2 | judgments, provenance, errors |
| hypergraph_m6 | frame_register_roundtrip_after_reopen | core | T1 | frames and overlays |
| hypergraph_m6 | suppress_policy_removes_condemned_edges | core | T1 | frames and overlays |
| hypergraph_m6 | annotate_policy_keeps_edges_with_judgments | core | T1 | frames and overlays |
| hypergraph_m6 | select_contested_surfaces_conflict_judgments | core | T1 | frames and overlays |
| hypergraph_m6 | provenance_diagnosis_in_frame_query | core | T1 | frames and overlays |
| hypergraph_m6 | performance_contract_scan_count_bounded | core | T1 | frames and overlays |
| hypergraph_m6 | traverse_in_frame_skips_suppressed_edges | core | T1 | frames and overlays |
| hypergraph_m6 | retrospective_frame_lists_all_judgments | core | T1 | frames and overlays |
| hypergraph_m6 | duplicate_frame_name_rejected | core | T1 | frames and overlays |
| hypergraph_m7 | v4_computation_roundtrip_after_reopen | core | T4 | staleness and computation provenance |
| hypergraph_m7 | flow_vector_derivation_directed_only | reader | F5 | flow vectors leave the core; the example reader is the port |
| hypergraph_m7 | quantized_direction_region_scan | reader | F5 | flow vectors leave the core |
| hypergraph_m7 | pipeline_lag_delta_merge_matches_full | core | T4 | staleness and computation provenance |
| hypergraph_m7 | backward_freshness_stale_when_input_superseded | core | T4 | staleness and computation provenance |
| hypergraph_m7 | forward_closure_marks_downstream_stale | core | T4 | staleness and computation provenance |
| hypergraph_m7 | anomaly_forbidden_direction_bbox | reader | F5 | flow-vector anomaly scan leaves the core |
| hypergraph_m7 | bus_idempotency_reopen_rebuilds_flow_index | reader | F5 | flow-vector index leaves the core |
| intent_checkpoint | uncommitted_session_writes_not_visible_until_checkpoint | core | W2 | durable intents |
| intent_checkpoint | commit_session_wal_and_intent_persists_on_reopen | core | W2 | durable intents |
| intent_checkpoint | durable_without_checkpoint_surfaces_error_on_reopen | core | W2 | durable intents |
| intent_checkpoint | commit_requires_durable_wal_sync | core | W2 | durable intents |
| intent_checkpoint | session_wal_retains_intent_checkpoint_frame | core | W2 | checkpoint durable through shard publish, then the live WAL is truncated |
| server_executor | server_config_defaults | core | S2 | request executor |
| server_executor | submit_returns_handler_response | core | S2 | request executor |
| server_executor | submit_runs_concurrently_not_serial_on_blocked_job | core | S2 | request executor |
| server_executor | no_head_of_line_blocking_on_single_tokio_worker | core | S2 | request executor |
| server_executor | shutdown_joins_cleanly | core | S2 | request executor |
| server_executor | queue_full_sheds_to_busy | core | S2 | request executor |
| server_executor | per_connection_request_order | core | S2 | request executor |
| server_phase_d | tcp_roundtrip_ping | core | S2 | wire round-trip |
| server_phase_d | tcp_query_write_roundtrip | core | S2 | wire round-trip |
| server_phase_d | concurrent_connections_parallel_writes | core | S2 | wire round-trip |
| server_phase_d | two_node_sync_merge | sync | 0.5.3 | D-050-3 |
| server_phase_d | conflict_survives_restart | sync | 0.5.3 | D-050-3: ConflictQueue |
| session_stamping | implicit_session_zero_stays_legacy_compatible | core | W1 | HLC sessions |
| session_stamping | open_session_mints_distinct_hlc_stamps | core | W1 | HLC sessions |
| session_stamping | concurrent_session_stamps_are_monotone_per_session | core | W1 | HLC sessions |
| session_stamping | read_txn_pins_per_session_vector | core | W1 | HLC sessions |
| session_stamping | per_session_watermarks_are_independent | core | W1 | HLC sessions |
| session_wal | insert_with_session_survives_reopen | core | W4 | session WAL recovery |
| session_wal | quarantine_corrupt_session_wal_does_not_block_open | core | W4 | session WAL recovery |
| session_wal | retirement_requires_all_three_gates | core | W4 | embedded drop retires; Required still needs the replication mark |
| space_tower | wave1_registry_tree_and_catalog | reader | READERS | placement, density, mirror, flow (D-050-7) |
| space_tower | wave2_precision_ceiling_rejects_33_bits | retired | V5 | D-SC3: curve-address precision ceiling |
| space_tower | wave2_coordinate_overflow_rejected_before_write | retired | V3 | D-SC3: coordinate overflow on curve keys |
| space_tower | wave3_register_or_get_racing_id | reader | READERS | placement, density, mirror, flow (D-050-7) |
| space_tower | wave3_density_tracks_writes | reader | READERS | placement, density, mirror, flow (D-050-7) |
| space_tower | wave3_density_durable_after_reopen | reader | READERS | placement, density, mirror, flow (D-050-7) |
| space_tower | wave3_mirror_structural_only_interlock | retired | — | D-SC5: center reservation |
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
| void_presence | inv_void_decidable_never_written | core | F2 | presence (silent, buried, present) at a sealed cut, D-050-38 |
| void_presence | inv_void_tombstone_distinct_write_delete | core | F2 | presence (silent, buried, present) at a sealed cut, D-050-38 |
| void_presence | inv_void_polymorphic_container_levels | core | F2 | presence (silent, buried, present) at a sealed cut, D-050-38 |
| void_presence | inv_void_div_undefined_density_void | core | F2 | presence (silent, buried, present) at a sealed cut, D-050-38 |
| void_presence | server_get_presence_round_trip | core | F2 | presence (silent, buried, present) at a sealed cut, D-050-38 |

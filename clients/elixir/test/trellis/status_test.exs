defmodule Trellis.StatusTest do
  use ExUnit.Case, async: true

  # The atoms `Trellis.Status.status/0` documents are exactly the ones the
  # NIF can return, which it allocates from the engine's own status list.
  test "the documented statuses are exactly the engine's" do
    assert Trellis.Native.status_names() ==
             {:ok,
              [:waiting_to_backfill, :backfilling, :catching_up, :live, :quarantined, :paused]}
  end

  test "a backfill failure's retry time becomes a DateTime" do
    status =
      Trellis.Status.from_native(%{
        status: :waiting_to_backfill,
        backfill_failure: %{
          source_table: "public.orders",
          attempts: 3,
          last_error: "permission denied",
          next_attempt_at_micros: 1_727_222_400_654_321
        },
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: nil,
        source_index_gaps: [],
        extreme_index_gaps: [],
        correcting: [],
        paused_upstream_columns: [],
        build_wait_xid: nil,
        version_handover: nil,
        below_catalog_floor: nil,
        maintenance_refusals: [],
        join: nil,
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert %Trellis.Status{
             status: :waiting_to_backfill,
             backfill_failure: %Trellis.BackfillFailure{
               source_table: "public.orders",
               attempts: 3,
               last_error: "permission denied",
               next_attempt_at: next_attempt_at
             }
           } = status

    assert next_attempt_at == ~U[2024-09-25 00:00:00.654321Z]
  end

  test "a capture wait, a capture failure and held keys become structs with DateTimes" do
    status =
      Trellis.Status.from_native(%{
        status: :catching_up,
        backfill_failure: nil,
        capture_wait: %{
          table: "public.orders",
          operation: "widen",
          lock_mode: "ShareRowExclusiveLock",
          waiting_since_micros: 1_727_222_400_654_321,
          observed_at_micros: 1_727_222_400_654_322,
          blockers: ["pid 42 holds RowExclusiveLock"]
        },
        capture_failure: %{
          kind: :capture,
          source_table: "public.lines",
          columns: ["qty"],
          error: "column \"qty\" was dropped",
          detected_at_micros: 1_727_222_400_654_321
        },
        held_keys: %{count: 2, oldest_poisoned_at_micros: 1_727_222_400_654_323},
        drain_failure: nil,
        source_index_gaps: [],
        extreme_index_gaps: [],
        correcting: [],
        paused_upstream_columns: [],
        build_wait_xid: nil,
        version_handover: nil,
        below_catalog_floor: nil,
        maintenance_refusals: [],
        join: nil,
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert %Trellis.Status{
             status: :catching_up,
             backfill_failure: nil,
             capture_wait: %Trellis.CaptureWait{
               table: "public.orders",
               operation: "widen",
               lock_mode: "ShareRowExclusiveLock",
               waiting_since: ~U[2024-09-25 00:00:00.654321Z],
               observed_at: ~U[2024-09-25 00:00:00.654322Z],
               blockers: ["pid 42 holds RowExclusiveLock"]
             },
             capture_failure: %Trellis.CaptureFailure{
               kind: :capture,
               source_table: "public.lines",
               columns: ["qty"],
               error: "column \"qty\" was dropped",
               detected_at: ~U[2024-09-25 00:00:00.654321Z]
             },
             held_keys: %Trellis.HeldKeys{
               count: 2,
               oldest_poisoned_at: ~U[2024-09-25 00:00:00.654323Z]
             }
           } = status
  end

  test "a drain failure becomes a struct with DateTimes" do
    status =
      Trellis.Status.from_native(%{
        status: :live,
        backfill_failure: nil,
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: %{
          seg_seq: 17,
          tables: ["public.lines", "public.orders"],
          error: "permission denied for function audit_hook",
          sqlstate: "42501",
          since_micros: 1_727_222_400_654_321,
          last_seen_micros: 1_727_222_400_654_322,
          attempts: 5
        },
        source_index_gaps: [],
        extreme_index_gaps: [],
        correcting: [],
        paused_upstream_columns: [],
        build_wait_xid: nil,
        version_handover: nil,
        below_catalog_floor: nil,
        maintenance_refusals: [],
        join: nil,
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert status.drain_failure == %Trellis.DrainFailure{
             seg_seq: 17,
             tables: ["public.lines", "public.orders"],
             error: "permission denied for function audit_hook",
             sqlstate: "42501",
             since: ~U[2024-09-25 00:00:00.654321Z],
             last_seen: ~U[2024-09-25 00:00:00.654322Z],
             attempts: 5
           }
  end

  test "a source index gap becomes a struct" do
    status =
      Trellis.Status.from_native(%{
        status: :live,
        backfill_failure: nil,
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: nil,
        source_index_gaps: [
          %{
            table: "public.orders",
            columns: ["customer_id"],
            role: :join_joined,
            opted_out: false,
            fix: ~s|create index on "public"."orders" ("customer_id")|
          }
        ],
        extreme_index_gaps: [],
        correcting: [],
        paused_upstream_columns: [],
        build_wait_xid: nil,
        version_handover: nil,
        below_catalog_floor: nil,
        maintenance_refusals: [],
        join: nil,
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert status.source_index_gaps == [
             %Trellis.SourceIndexGap{
               table: "public.orders",
               columns: ["customer_id"],
               role: :join_joined,
               opted_out: false,
               fix: ~s|create index on "public"."orders" ("customer_id")|
             }
           ]
  end

  test "an extreme index gap becomes a struct" do
    gap = %{
      table: "public.src",
      columns: ["g", "v"],
      argument: "v",
      opted_out: false,
      fix: ~s|create index on "public"."src" ("g", "v")|
    }

    status =
      Trellis.Status.from_native(%{
        status: :live,
        backfill_failure: nil,
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: nil,
        source_index_gaps: [],
        extreme_index_gaps: [gap],
        correcting: [],
        paused_upstream_columns: [],
        build_wait_xid: nil,
        version_handover: nil,
        below_catalog_floor: nil,
        maintenance_refusals: [],
        join: nil,
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert status.extreme_index_gaps == [struct!(Trellis.ExtremeIndexGap, gap)]
  end

  test "a node under correction becomes a struct with a DateTime" do
    status =
      Trellis.Status.from_native(%{
        status: :backfilling,
        backfill_failure: nil,
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: nil,
        source_index_gaps: [],
        extreme_index_gaps: [],
        correcting: [
          %{node: "public.items_p1", since_micros: 1_727_222_400_654_321, keys_remaining: 5},
          %{node: "public.items_p2", since_micros: 1_727_222_400_654_322, keys_remaining: nil}
        ],
        paused_upstream_columns: ["t.total"],
        build_wait_xid: nil,
        version_handover: nil,
        below_catalog_floor: nil,
        maintenance_refusals: [],
        join: nil,
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert status.paused_upstream_columns == ["t.total"]

    assert status.correcting == [
             %Trellis.CorrectingNode{
               node: "public.items_p1",
               since: ~U[2024-09-25 00:00:00.654321Z],
               keys_remaining: 5
             },
             %Trellis.CorrectingNode{
               node: "public.items_p2",
               since: ~U[2024-09-25 00:00:00.654322Z],
               keys_remaining: nil
             }
           ]
  end

  test "a build waiting on a fence keeps its transaction id" do
    status =
      Trellis.Status.from_native(%{
        status: :backfilling,
        backfill_failure: nil,
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: nil,
        source_index_gaps: [],
        extreme_index_gaps: [],
        correcting: [],
        paused_upstream_columns: [],
        build_wait_xid: 4_294_967_301,
        version_handover: nil,
        below_catalog_floor: nil,
        maintenance_refusals: [],
        join: nil,
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert status.build_wait_xid == 4_294_967_301
    assert status.version_handover == nil
  end

  test "a version handover becomes a struct naming the owner, its processes and the claim time" do
    status =
      Trellis.Status.from_native(%{
        status: :live,
        backfill_failure: nil,
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: nil,
        source_index_gaps: [],
        extreme_index_gaps: [],
        correcting: [],
        paused_upstream_columns: [],
        build_wait_xid: nil,
        version_handover: %{
          this_version: "0.2.0",
          owner: "0.1.0",
          by_rollback: true,
          processes: [
            %{worker_id: "trellis-host-17-ab12", version: "0.1.0"},
            %{worker_id: "trellis-host-18-cd34", version: nil}
          ],
          claims_at_micros: 1_727_222_400_000_007
        },
        below_catalog_floor: nil,
        maintenance_refusals: [],
        join: nil,
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert status.build_wait_xid == nil

    assert status.version_handover == %Trellis.VersionHandover{
             this_version: "0.2.0",
             owner: "0.1.0",
             by_rollback: true,
             processes: [
               %Trellis.OtherProcess{worker_id: "trellis-host-17-ab12", version: "0.1.0"},
               %Trellis.OtherProcess{worker_id: "trellis-host-18-cd34", version: nil}
             ],
             claims_at: Trellis.Time.from_micros(1_727_222_400_000_007)
           }
  end

  test "a catalog floor becomes a struct naming the floor and this version" do
    status =
      Trellis.Status.from_native(%{
        status: :live,
        backfill_failure: nil,
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: nil,
        source_index_gaps: [],
        extreme_index_gaps: [],
        correcting: [],
        paused_upstream_columns: [],
        build_wait_xid: nil,
        version_handover: nil,
        below_catalog_floor: %{floor: "0.3.0", this_version: "0.2.0"},
        maintenance_refusals: [],
        join: nil,
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert status.below_catalog_floor == %Trellis.BelowCatalogFloor{
             floor: "0.3.0",
             this_version: "0.2.0"
           }
  end

  test "a refused maintenance step becomes a struct naming what to grant" do
    status =
      Trellis.Status.from_native(%{
        status: :live,
        backfill_failure: nil,
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: nil,
        source_index_gaps: [],
        extreme_index_gaps: [],
        correcting: [],
        paused_upstream_columns: [],
        build_wait_xid: nil,
        version_handover: nil,
        below_catalog_floor: nil,
        maintenance_refusals: [
          %{
            step: "retire_drained_segments",
            role: "worker",
            object: "seg_0",
            missing: ["TRUNCATE"],
            error: "permission denied for table seg_0"
          }
        ],
        join: nil,
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert status.maintenance_refusals == [
             %Trellis.RefusedStep{
               step: "retire_drained_segments",
               role: "worker",
               object: "seg_0",
               missing: ["TRUNCATE"],
               error: "permission denied for table seg_0"
             }
           ]
  end

  test "a join status keeps its tables, warnings and build step" do
    status =
      Trellis.Status.from_native(%{
        status: :live,
        backfill_failure: nil,
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: nil,
        source_index_gaps: [],
        extreme_index_gaps: [],
        correcting: [],
        paused_upstream_columns: [],
        build_wait_xid: nil,
        version_handover: nil,
        below_catalog_floor: nil,
        maintenance_refusals: [],
        join: %{
          hidden_tables: [
            %{table: "P", name: "join_7_p", estimated_rows: 5_000_000_011, bytes: 9_000_000_017},
            %{table: "M", name: "join_7_m", estimated_rows: 21, bytes: 8192}
          ],
          partials_warning: %{partials_rows: 6_000_000_013, fact_rows: 7_000_000_019},
          fan_out_warnings: [
            %{position: 1, key: "42,eu", rows: 3_000_000_023, threshold: 250_000},
            %{position: 3, key: "7", rows: 300_001, threshold: 250_000}
          ],
          building: %{
            step: :side,
            side: :joined,
            part: :leaf,
            leaf: "public.items_p2",
            remaining: nil,
            position: nil
          }
        },
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert status.join == %Trellis.JoinStatus{
             hidden_tables: [
               %Trellis.HiddenTable{
                 table: "P",
                 name: "join_7_p",
                 estimated_rows: 5_000_000_011,
                 bytes: 9_000_000_017
               },
               %Trellis.HiddenTable{
                 table: "M",
                 name: "join_7_m",
                 estimated_rows: 21,
                 bytes: 8192
               }
             ],
             partials_warning: %Trellis.PartialsWarning{
               partials_rows: 6_000_000_013,
               fact_rows: 7_000_000_019
             },
             fan_out_warnings: [
               %Trellis.FanOutWarning{
                 position: 1,
                 key: "42,eu",
                 rows: 3_000_000_023,
                 threshold: 250_000
               },
               %Trellis.FanOutWarning{position: 3, key: "7", rows: 300_001, threshold: 250_000}
             ],
             building: %Trellis.JoinBuildStep{
               step: :side,
               side: :joined,
               part: :leaf,
               leaf: "public.items_p2",
               remaining: nil,
               position: nil
             }
           }
  end

  test "a 1-1 join's chunk step keeps how many chunks remain, and a join with no warnings has none" do
    status =
      Trellis.Status.from_native(%{
        status: :backfilling,
        backfill_failure: nil,
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: nil,
        source_index_gaps: [],
        extreme_index_gaps: [],
        correcting: [],
        paused_upstream_columns: [],
        build_wait_xid: nil,
        version_handover: nil,
        below_catalog_floor: nil,
        maintenance_refusals: [],
        join: %{
          hidden_tables: [],
          partials_warning: nil,
          fan_out_warnings: [],
          building: %{
            step: :chunks,
            side: nil,
            part: nil,
            leaf: nil,
            remaining: 4_294_967_301,
            position: nil
          }
        },
        floor: "0.2.0",
        filter: nil,
        ring: nil
      })

    assert status.join == %Trellis.JoinStatus{
             hidden_tables: [],
             partials_warning: nil,
             fan_out_warnings: [],
             building: %Trellis.JoinBuildStep{
               step: :chunks,
               side: nil,
               part: nil,
               leaf: nil,
               remaining: 4_294_967_301,
               position: nil
             }
           }
  end

  test "a 1-1 join's M pass step keeps the joined position it passes over" do
    step =
      Trellis.JoinBuildStep.from_native(%{
        step: :joined_null_keys,
        side: nil,
        part: nil,
        leaf: nil,
        remaining: nil,
        position: 2
      })

    assert step == %Trellis.JoinBuildStep{
             step: :joined_null_keys,
             side: nil,
             part: nil,
             leaf: nil,
             remaining: nil,
             position: 2
           }
  end

  test "a transform's floor and filter keep what the engine reports" do
    status =
      Trellis.Status.from_native(%{
        status: :live,
        backfill_failure: nil,
        capture_wait: nil,
        capture_failure: nil,
        held_keys: nil,
        drain_failure: nil,
        source_index_gaps: [],
        extreme_index_gaps: [],
        correcting: [],
        paused_upstream_columns: ["upstream.amount"],
        build_wait_xid: nil,
        version_handover: nil,
        below_catalog_floor: nil,
        maintenance_refusals: [],
        join: nil,
        floor: "0.3.1",
        filter: "(qty > 0)",
        ring: nil
      })

    assert status.floor == "0.3.1"
    assert status.filter == "(qty > 0)"
    assert status.paused_upstream_columns == ["upstream.amount"]
  end

  test "a definition summary's halt becomes a capture failure of kind halt" do
    summary =
      Trellis.DefinitionSummary.from_native(%{
        target_table: "public.t",
        status: :paused,
        created_at_micros: 1_727_222_400_654_321,
        backfill_failure: nil,
        halt: %{
          kind: :halt,
          source_table: "public.s",
          columns: [],
          error: "the drain halted",
          detected_at_micros: 1_727_222_400_654_321
        }
      })

    assert %Trellis.DefinitionSummary{
             status: :paused,
             halt: %Trellis.CaptureFailure{
               kind: :halt,
               source_table: "public.s",
               columns: [],
               error: "the drain halted",
               detected_at: ~U[2024-09-25 00:00:00.654321Z]
             }
           } = summary
  end

  test "a ring crosses as a struct with its age in milliseconds and its warning" do
    ring = %{
      bytes: 3_221_225_472,
      oldest_undrained_age_ms: 5_400_000_000,
      pending_fan_out: 3,
      oldest_fan_out_age_ms: 7_000,
      warn_bytes: 1_073_741_824,
      warning: %{
        kind: :drain_behind,
        tables: ["public.orders"],
        writers: [],
        lockers: []
      }
    }

    assert Trellis.RingStatus.from_native(ring) == %Trellis.RingStatus{
             bytes: 3_221_225_472,
             oldest_undrained_age_ms: 5_400_000_000,
             pending_fan_out: 3,
             oldest_fan_out_age_ms: 7_000,
             warn_bytes: 1_073_741_824,
             warning: %Trellis.RingWarning{
               kind: :drain_behind,
               tables: ["public.orders"],
               writers: [],
               lockers: []
             }
           }

    idle = %{
      bytes: 8192,
      oldest_undrained_age_ms: nil,
      pending_fan_out: 0,
      oldest_fan_out_age_ms: nil,
      warn_bytes: 0,
      warning: nil
    }

    assert %Trellis.RingStatus{oldest_undrained_age_ms: nil, warning: nil} =
             Trellis.RingStatus.from_native(idle)
  end
end

import ast
import json
import os
import types
import unittest


SCRIPT = os.path.join(os.path.dirname(__file__), "vram-llama-quickcal")
tree = ast.parse(open(SCRIPT, encoding="utf-8").read())
names = {"sweep_concurrencies", "should_continue_sweep", "choose_slots", "job_cards",
         "_job_priority", "schedule_lanes", "context_for_streams", "sweep_stop",
         "yield_requested", "budget_allows", "measured_run_seconds", "save_incrementally", "slot_file_identity",
         "slot_cost_cached", "import_slot_cost_records", "split_from_memory",
         "memory_parts", "pool_from_kv", "keep_previous", "previous_is_larger", "confirmation_batches", "route_run_cap", "candidate_sets_weight",
         "mixed_gpu_cards", "simulated_jobs", "print_simulated_timeline", "memory_limited_curve",
         "split_perturbation", "available_calibration_port", "route_for", "write_progress_document", "finish_progress", "amd_memory", "log_memory", "overcommitted",
         "choose_flash_attn", "prefetch_room", "default_prefetch_cap", "served_jobs_per_min", "select_confirm_flash_attn", "confirmed_flash_attn_record",
         "flash_attn_curve_point", "calibration_record_current", "speckv_enabled", "speckv_record_current", "unfit_progress_row",
         "tokenizer_signature", "tokenizer_compatible", "choose_speckv_candidate", "choose_draft_probe"}
patterns = {"_BUFFER", "_CLIP", "_KV_HEADER", "_N_SWA"}
module = ast.Module(body=[node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names
                          or isinstance(node, ast.Assign) and any(getattr(t, "id", None) in patterns for t in node.targets)], type_ignores=[])
quickcal = types.ModuleType("quickcal")
quickcal.TEST_CONTEXT = 8192
quickcal.SERVER_SLOTS = 8
quickcal.math = __import__("math")
quickcal.PREFETCH_RESERVE = 8 << 30
quickcal.CALIBRATION_PORT_BASE = 8191
quickcal.RUN_CAP_FORMULA = "N + 3 * (MAX_SET_CARDS + 2)"
quickcal.MAX_SET_CARDS = 4
quickcal.DEFAULT_RUN_SECONDS = 120.0
quickcal.os = os
quickcal.re = __import__("re")
quickcal.json = json
quickcal.sys = __import__("sys")
quickcal.time = __import__("time")
quickcal.PROGRESS = {"document": None, "path": None, "published": False}
exec(compile(ast.fix_missing_locations(module), SCRIPT, "exec"), quickcal.__dict__)

PLACEMENT = os.path.join(os.path.dirname(__file__), "vram-llama-placement")
placement_tree = ast.parse(open(PLACEMENT, encoding="utf-8").read())
placement_module = ast.Module(body=[node for node in placement_tree.body
                                    if isinstance(node, ast.FunctionDef) and node.name == "sweep_placed"],
                              type_ignores=[])
placement = types.ModuleType("placement")
exec(compile(ast.fix_missing_locations(placement_module), PLACEMENT, "exec"), placement.__dict__)

ONBOARD = os.path.join(os.path.dirname(__file__), "vram-gpu-onboard")
onboard_tree = ast.parse(open(ONBOARD, encoding="utf-8").read())
onboard_module = ast.Module(body=[node for node in onboard_tree.body
                                  if isinstance(node, ast.FunctionDef) and node.name == "route_slot_limit"],
                            type_ignores=[])
onboard = types.ModuleType("onboard")
onboard.BASE_SLOTS = 60
exec(compile(ast.fix_missing_locations(onboard_module), ONBOARD, "exec"), onboard.__dict__)


class SweepTests(unittest.TestCase):
    def test_flash_attention_choice_uses_prompt_speed_with_five_percent_generation_floor(self):
        on = {"prompt_per_second": 900, "predicted_per_second": 60}
        off = {"prompt_per_second": 700, "predicted_per_second": 58}
        self.assertEqual(quickcal.choose_flash_attn(on, off), "on")
        self.assertEqual(quickcal.choose_flash_attn({**on, "predicted_per_second": 54.9}, off), "off")
        self.assertEqual(quickcal.choose_flash_attn({**on, "prompt_per_second": 650}, off), "off")

    def test_confirm_flash_attention_selection_requires_fit_and_guards_smaller_pool(self):
        on = {"fits": True, "pool": 32768, "slots": 4,
              "prompt_per_second": 120, "predicted_per_second": 60}
        off = {"fits": True, "pool": 32768, "slots": 4,
               "prompt_per_second": 700, "predicted_per_second": 57}
        self.assertEqual(quickcal.select_confirm_flash_attn(on, {**off, "fits": False}, 8192), "on")
        self.assertEqual(quickcal.select_confirm_flash_attn(on, off, 8192), "off")
        smaller = {**off, "pool": 16384, "slots": 2}
        self.assertEqual(quickcal.select_confirm_flash_attn(on, smaller, 8192), "off")
        self.assertEqual(quickcal.select_confirm_flash_attn(on, {**smaller, "prompt_per_second": 179}, 8192), "on")
        self.assertEqual(quickcal.select_confirm_flash_attn(on, {**smaller, "predicted_per_second": 56}, 8192), "on")
        self.assertEqual(quickcal.select_confirm_flash_attn(on, {**smaller, "pool": 4096}, 8192), "on")
        # a failed on probe must not cost the route its confirmed pool
        self.assertEqual(quickcal.select_confirm_flash_attn({"fits": False}, off, 8192), "off")
        self.assertIsNone(quickcal.select_confirm_flash_attn({"fits": False}, {"fits": False}, 8192))
        self.assertNotIn("flash-attn", quickcal.confirmed_flash_attn_record({"fits": False}, None, 8192))
        record = quickcal.confirmed_flash_attn_record(on, smaller, 8192)
        self.assertEqual(record["flash-attn"], "off")
        self.assertEqual(record["flash_attn_probe"], {"on": on, "off": smaller})

    def test_sweep_runs_with_default_flash_attention(self):
        node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "run_config")
        with open(SCRIPT, encoding="utf-8") as source_file:
            source = ast.get_source_segment(source_file.read(), node)
        self.assertNotIn("--flash-attn", source)
        self.assertNotIn("load_and_probe(\"off\"", source)

    def test_flash_attention_record_curve_and_preset_round_trip_with_legacy_compatibility(self):
        record = json.loads(json.dumps({"device": "Vulkan0", "flash-attn": "off", "curve": [{"concurrency": 4, "flash-attn": "off"}]}))
        preset = placement.sweep_placed(record)
        self.assertEqual(preset["flash-attn"], "off")
        self.assertEqual(record["curve"][0]["flash-attn"], "off")
        legacy = {"device": "Vulkan0", "curve": [{"concurrency": 4}]}
        self.assertNotIn("flash-attn", placement.sweep_placed(legacy))
        self.assertTrue(quickcal.calibration_record_current({**legacy, "build": "same"}, "same", 3))
        self.assertFalse(quickcal.calibration_record_current({**legacy, "build": "old"}, "same", 3))
        self.assertEqual(quickcal.flash_attn_curve_point(2, [
            {"predicted_per_second": 10, "prompt_per_second": 100},
            {"predicted_per_second": 11, "prompt_per_second": 110},
        ], "off"), {"concurrency": 2, "flash-attn": "off", "tg": 21, "pp": 210})

    def test_speckv_is_opt_in_and_pending_only_when_enabled(self):
        record = {"build": "same", "curve": [{}]}
        self.assertFalse(quickcal.speckv_enabled([], {}))
        self.assertTrue(quickcal.speckv_enabled(["quickcal", "--speckv"], {}))
        self.assertTrue(quickcal.speckv_enabled([], {"QUICKCAL_SPECKV": "1"}))
        self.assertFalse(quickcal.speckv_record_current(record))
        current = {**record, "cache-type-k": "f16", "cache-type-v": "f16", "speckv_probe": [], "draft_probe": {"skipped": True}}
        self.assertTrue(quickcal.speckv_record_current(current))

    def test_speckv_prefers_a_much_bigger_pool_at_nearly_the_same_speed(self):
        candidates = [
            {"cache_type": "f16", "fits": True, "pool": 175104, "served_tps": 202.7},
            {"cache_type": "q8_0", "fits": True, "pool": 262144, "served_tps": 195.4},
        ]
        self.assertEqual(quickcal.choose_speckv_candidate(candidates)["cache_type"], "q8_0")
        slower = [dict(candidates[0]), dict(candidates[1], served_tps=150)]
        self.assertEqual(quickcal.choose_speckv_candidate(slower)["cache_type"], "f16")

    def test_speckv_winner_uses_throughput_and_rejects_quality_failure(self):
        candidates = [
            {"cache_type": "f16", "fits": True, "served_tps": 100},
            {"cache_type": "q8_0", "fits": True, "served_tps": 120},
            {"cache_type": "q4_0", "fits": True, "quality_ok": False, "served_tps": 160},
        ]
        self.assertEqual(quickcal.choose_speckv_candidate(candidates)["cache_type"], "q8_0")
        self.assertEqual(quickcal.choose_draft_probe({"fits": True, "served_tps": 100},
                         {"fits": True, "served_tps": 110})["served_tps"], 110)
        self.assertEqual(quickcal.choose_draft_probe({"fits": True, "served_tps": 100},
                         {"fits": True, "served_tps": 99})["served_tps"], 100)

    def test_draft_requires_matching_gguf_tokenizer_metadata(self):
        base = {"tokenizer.ggml.model": "llama", "tokenizer.ggml.pre": "default",
                "tokenizer.ggml.tokens": ["a", "b", "c"]}
        self.assertTrue(quickcal.tokenizer_compatible(base, dict(base)))
        self.assertFalse(quickcal.tokenizer_compatible(base, {**base, "tokenizer.ggml.pre": "other"}))
        self.assertFalse(quickcal.tokenizer_compatible(base, {"tokenizer.ggml.model": "llama"}))

    def test_preset_carries_measured_cache_and_external_draft_keys(self):
        record = {"device": "CUDA0", "cache-type-k": "q8_0", "cache-type-v": "q8_0",
                  "model-draft": "/models/draft.gguf", "draft-max": "4"}
        preset = placement.sweep_placed(record)
        self.assertEqual(preset["cache-type-k"], "q8_0")
        self.assertEqual(preset["cache-type-v"], "q8_0")
        self.assertEqual(preset["model-draft"], "/models/draft.gguf")
        self.assertEqual(preset["draft-max"], "4")

    def test_amd_spill_needs_full_vram(self):
        # 2026-10-27: RADV put 9.7 GB of a 64-stream Gemma 4 26B in system RAM
        # instead of failing the load (VRAM full); calibration recorded 47
        # tok/s, not 110. A 4B model also stages ~1.6 GB there with VRAM free.
        import tempfile
        def card(drm, name, gtt, used, total):
            os.makedirs(os.path.join(drm, name, "device"))
            for key, value in (("gtt_used", gtt), ("vram_used", used), ("vram_total", total)):
                with open(os.path.join(drm, name, "device", "mem_info_" + key), "w") as f:
                    f.write(str(value << 20))
        with tempfile.TemporaryDirectory() as drm:
            card(drm, "card0", 1600, 5000, 20480)
            os.makedirs(os.path.join(drm, "card0-DP-1"))
            self.assertEqual(quickcal.amd_memory(drm), (1600, False))
            card(drm, "card1", 9735, 20451, 20480)
            self.assertEqual(quickcal.amd_memory(drm), (11335, True))
        self.assertEqual(quickcal.amd_memory("/nonexistent"), (0, False))
        with open(SCRIPT, encoding="utf-8") as f:
            source = f.read()
        self.assertIn("over or (vram_full and spilled > SPILL_MIB)", source)

    def test_overcommitted_uses_llama_buffer_sizes(self):
        # Gemma 4 31B at 16 streams: buffers past the 20 GB card, RADV served
        # the rest from system RAM at 12.5 instead of 29.5 tok/s.
        log = ["load_tensors:      Vulkan0 model buffer size = 16833.12 MiB",
               "llama_kv_cache:    Vulkan0 KV buffer size =  3200.00 MiB",
               "sched_reserve:     Vulkan0 compute buffer size =   600.00 MiB"]
        memory, _ = quickcal.log_memory(log, None)
        self.assertEqual(round(sum(memory["Vulkan0"].values())), 20633)
        self.assertEqual(quickcal.overcommitted(memory, ["Vulkan0"], {"Vulkan0": 19968}), ["Vulkan0"])
        self.assertEqual(quickcal.overcommitted(memory, ["Vulkan0"], {"Vulkan0": 24000}), [])
        self.assertEqual(quickcal.overcommitted(memory, ["Vulkan0"], {}), [])

    def test_prefetch_uses_free_ram_minus_reserve(self):
        gib = 1 << 30
        # 93 GB free: a 22 GB model fits; after pins took RAM down to 20 GB free, it waits
        self.assertTrue(quickcal.prefetch_room(22 * gib, 93 * gib, 0, None, 8 * gib))
        self.assertFalse(quickcal.prefetch_room(22 * gib, 20 * gib, 60 * gib, None, 8 * gib))
        self.assertFalse(quickcal.prefetch_room(22 * gib, 93 * gib, 20 * gib, 32 * gib, 8 * gib))  # cap
        self.assertTrue(quickcal.prefetch_room(4 * gib, None, 20 * gib, None, 8 * gib))  # unknown RAM: old 32 GiB rule

    def test_default_prefetch_cap_is_a_quarter_of_ram(self):
        # 64 GB worker locked 31 GB and was OOM-killed (2026-11-09)
        import tempfile
        with tempfile.NamedTemporaryFile("w", suffix=".meminfo", delete=False) as f:
            f.write("MemTotal:       65687592 kB\nMemFree:        1000 kB\n")
        try:
            self.assertEqual(quickcal.default_prefetch_cap(f.name), 65687592 * 1024 // 4)
        finally:
            os.unlink(f.name)
        self.assertIsNone(quickcal.default_prefetch_cap(f.name + ".missing"))

    def test_served_jobs_per_min_prefers_more_slots_when_curve_scales(self):
        curve = [{"concurrency": 1, "tg": 117}, {"concurrency": 8, "tg": 230}, {"concurrency": 12, "tg": 278}]
        measured = {"pp": 1574, "tg1": 117}
        self.assertGreater(quickcal.served_jobs_per_min(curve, measured, 12), quickcal.served_jobs_per_min(curve, measured, 8))
        self.assertEqual(quickcal.served_jobs_per_min([], {"pp": 0, "tg1": 0}, 4), 0.0)
        # measured Qwen3.8 27B on the RTX 5090: flat past 8 streams, 6 interpolates below 8
        flat = [{"concurrency": 1, "tg": 111}, {"concurrency": 2, "tg": 164}, {"concurrency": 4, "tg": 263},
                {"concurrency": 8, "tg": 348}, {"concurrency": 12, "tg": 349}, {"concurrency": 16, "tg": 350}]
        m = {"pp": 1487, "tg1": 111}
        self.assertGreater(quickcal.served_jobs_per_min(flat, m, 8), quickcal.served_jobs_per_min(flat, m, 6))

    def test_stopped_run_is_not_left_running(self):
        # A crashed or SIGTERMed quickcal must not show as running forever.
        import tempfile
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "calibration.json")
            document = {"run_id": "r", "outcome": "running",
                        "models": [{"model": "a", "phase": "benchmark"}, {"model": "b", "phase": "done"},
                                   {"model": "c", "phase": "does_not_fit"}]}
            quickcal.PROGRESS.update(document=document, path=path, published=False)
            quickcal.finish_progress("interrupted")
            self.assertFalse(os.path.exists(path))  # never published: --check, nothing to do
            quickcal.PROGRESS["published"] = True
            quickcal.finish_progress("interrupted")
            with open(path, encoding="utf-8") as stream:
                saved = json.load(stream)
            self.assertEqual(saved["outcome"], "interrupted")
            self.assertEqual([m["phase"] for m in saved["models"]], ["interrupted", "done", "does_not_fit"])
            self.assertIn("finished_at", saved)

    def test_calibration_progress_document_round_trip(self):
        import tempfile
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "calibration.json")
            document = {"run_id": "run-1", "trigger": "autocal", "cards": ["gpu0"],
                        "models": [{"model": "m", "phase": "benchmark", "progress": 65}]}
            quickcal.write_progress_document(path, document)
            with open(path, encoding="utf-8") as stream:
                self.assertEqual(json.load(stream), document)
            self.assertFalse(os.path.exists(path + ".tmp"))

    def test_unfit_model_is_visible_without_becoming_pending_work(self):
        row = quickcal.unfit_progress_row({"model": "large", "needs_gib": 33.26, "largest_gib": 31.75,
                                           "cards": 2, "weights_bytes": 30, "projector_bytes": 2,
                                           "minimum_kv_bytes": 4})
        self.assertEqual(row["phase"], "does_not_fit")
        self.assertEqual(row["result"]["needs_gib"], 33.3)
        self.assertEqual(row["result"]["largest_usable_set_gib"], 31.8)

    def test_slot_cost_cache_identity_and_import(self):
        import tempfile
        with tempfile.NamedTemporaryFile() as model:
            identity = quickcal.slot_file_identity(model.name)
            record = {"slot_tokens": 123, "file_identity": identity}
            self.assertTrue(quickcal.slot_cost_cached({"slot": record}, "slot", identity))
            self.assertFalse(quickcal.slot_cost_cached({"slot": record}, "slot", {**identity, "size": 99}))
            destination = {}
            quickcal.import_slot_cost_records(destination, {"slot": record, "noise": {"pool": 1}})
            self.assertEqual(destination, {"slot": record})

    def test_split_uses_per_device_memory_and_capacity(self):
        parts = quickcal.split_from_memory(
            {"3080": {"model": 8800, "compute": 700}, "2080ti": {"model": 9200, "compute": 300}},
            ["3080", "2080ti"], {"3080": 10240, "2080ti": 11264})
        self.assertEqual(sum(parts), 100)
        self.assertGreaterEqual(parts[0], 46)
        self.assertLessEqual(parts[0], 47)

    def test_n_way_split_and_single_perturbation_sum_to_one_hundred(self):
        devices = ["a", "b", "c", "d"]
        memory = {d: {"compute": 1000 + i * 100, "KV": 500} for i, d in enumerate(devices)}
        parts = quickcal.split_from_memory(memory, devices, {d: 24000 - i * 1000 for i, d in enumerate(devices)})
        changed = quickcal.split_perturbation(parts, devices, ["d", "c", "b", "a"])
        self.assertEqual(sum(parts), 100)
        self.assertEqual(sum(changed), 100)
        self.assertEqual(sum(a != b for a, b in zip(parts, changed)), 2)

    def test_candidate_sets_are_greedy_prefixes_and_bounded(self):
        capacities = {str(i): 24000 for i in range(8)}
        for count in (4, 8, 32):
            devices = [str(i) for i in range(count)]
            sets = quickcal.candidate_sets_weight(50000, devices, capacities, False, allow_larger=True)
            self.assertLessEqual(len(sets), 3 + 3)
            self.assertEqual(sets[0], devices[:3])
            self.assertIn(devices[:4], sets)
            self.assertIn(devices[1:4], sets)
        self.assertEqual(quickcal.candidate_sets_weight(10000, ["a", "b", "c"],
                         {"a": 24000, "b": 12000, "c": 11000}, True, allow_larger=True),
                         [["a", "b"]])

    def test_memory_limited_curve_gate_requires_stream_cap_and_growth(self):
        self.assertTrue(quickcal.memory_limited_curve({"stream_limit": 4, "stream_cap": 8, "curve": [
            {"tg": 20}, {"tg": 24}]}))
        self.assertFalse(quickcal.memory_limited_curve({"stream_limit": 8, "stream_cap": 8, "curve": [
            {"tg": 20}, {"tg": 24}]}))
        self.assertFalse(quickcal.memory_limited_curve({"stream_limit": 4, "stream_cap": 8, "curve": [
            {"tg": 20}, {"tg": 20}]}))

    def test_routes_are_named_stably_for_any_card_index(self):
        role, ordered = quickcal.route_for(["c", "a", "b"], {}, {"a": 0, "b": 4, "c": 7})
        self.assertEqual(role, "gpus0-4-7")
        self.assertEqual(ordered, ["a", "b", "c"])

    def test_onboard_port_capacity_grows_with_route_count(self):
        self.assertEqual(onboard.route_slot_limit(8, 20), 60)
        self.assertGreater(onboard.route_slot_limit(80, 100), 60)

    def test_calibration_ports_are_unique_and_recycled_with_node_width(self):
        base = quickcal.CALIBRATION_PORT_BASE
        occupied = list(range(base, base + 7))
        self.assertEqual(quickcal.available_calibration_port(occupied, 8), base + 7)
        occupied.remove(base + 3)
        self.assertEqual(quickcal.available_calibration_port(occupied, 8), base + 3)

    def test_mixed_4_and_8_card_simulations_obey_linear_run_cap_and_schedule(self):
        sizes = {"small": 9000, "medium": 30000, "large": 51000, "huge": 90000}
        totals = {}
        for count in (4, 8):
            cards = quickcal.mixed_gpu_cards(count)
            per_model, jobs = quickcal.simulated_jobs(sizes, cards)
            timeline = quickcal.schedule_lanes(jobs)
            self.assertTrue(all(runs <= quickcal.route_run_cap(count) for runs in per_model.values()))
            self.assertLessEqual(sum(per_model.values()), len(sizes) * (count + 6))
            totals[count] = sum(per_model.values())
            for index, left in enumerate(timeline):
                for right in timeline[index + 1:]:
                    if quickcal.job_cards(left["job"]) & quickcal.job_cards(right["job"]):
                        self.assertTrue(left["finish"] <= right["start"] or right["finish"] <= left["start"])
        self.assertLessEqual(totals[8], len(sizes) * (8 + 6))
        self.assertLessEqual(totals[8] - totals[4], len(sizes) * (8 - 4))

    def test_simulation_prints_per_model_totals_and_timeline_for_both_nodes(self):
        import contextlib
        import io
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            quickcal.print_simulated_timeline({"small": 9000, "large": 51000})
        report = output.getvalue()
        self.assertIn("simulated 4-card node", report)
        self.assertIn("simulated 8-card node", report)
        self.assertIn("small: 8.8 GiB;", report)
        self.assertIn("total:", report)
        self.assertIn("start small:gpu:", report)

    def test_pool_computed_from_kv_bytes_per_token(self):
        memory = {"a": {"KV": 8192, "model": 2048, "compute": 1024},
                  "b": {"KV": 4096, "model": 1024, "compute": 1024}}
        pool = quickcal.pool_from_kv(memory, 8192, ["a", "b"], {"a": 12288, "b": 12288}, safety_mib=1024)
        self.assertEqual(pool, 8192)

    def test_pool_counts_sliding_window_cache_as_fixed(self):
        # loaded at 8192 cells for both caches; SWA is 5x the global KV
        memory = {"a": {"KV": 1000, "SWA_KV": 5000, "model": 9000, "compute": 500}}
        swa = {"cells": 8192, "n_swa": 1024}
        lumped = quickcal.pool_from_kv({"a": {"KV": 6000, "model": 9000, "compute": 500}}, 8192, ["a"], {"a": 16384}, safety_mib=1024)
        pool = quickcal.pool_from_kv(memory, 8192, ["a"], {"a": 16384}, safety_mib=1024, swa=swa)
        self.assertLess(lumped, 8192)
        self.assertGreater(pool, 3 * lumped)
        slots = min(8, pool // 8192)
        swa_mib = 5000 / 8192 * (-(-(1024 * slots + 512) // 256) * 256)
        self.assertLessEqual(9000 + 500 + swa_mib + 1000 / 8192 * pool + 1024, 16384 + 1)

    def test_script_has_no_control_characters_and_parses_swa_header(self):
        import re
        raw = open(SCRIPT, "rb").read()
        self.assertFalse([c for c in raw if c < 9 or 13 < c < 32], "control character in vram-llama-quickcal")
        line = [l for l in raw.decode("utf-8").splitlines() if l.startswith("_N_SWA = ")][0]
        pattern = re.compile(eval(line.split("re.compile(", 1)[1].rsplit(")", 1)[0]))
        match = pattern.search("0.01.615.796 I print_info: n_swa                 = 1024")
        self.assertIsNotNone(match)
        self.assertEqual(match.group(1), "1024")

    def test_load_probe_talks_to_the_port_it_started_on(self):
        # confirm loads run on their own ports; a hardcoded 8098 health URL
        # made every parallel confirm wait out its timeout and fail
        src = open(os.path.join(os.path.dirname(__file__), "vram-llama-placement"), encoding="utf-8").read()
        start = src.index("def loads_on_gpus(")
        body = src[start:src.index(chr(10) + "def ", start + 10)]
        self.assertNotIn("127.0.0.1:8098", body)
        self.assertIn('"--port", str(port)', body)

    def test_smaller_confirm_keeps_larger_production_record(self):
        quickcal.POOL_VERSION = 5
        results = {"k": {"pool": 49408, "slots": 4, "sizing": 5}, "s": {"skip": True},
                   "old": {"pool": 31685, "slots": 2}}  # written before the sizing fixes
        self.assertTrue(quickcal.previous_is_larger(results, "k", {"pool": 23886}))
        self.assertFalse(quickcal.previous_is_larger(results, "old", {"pool": 29440}))
        self.assertFalse(quickcal.previous_is_larger(results, "k", {"pool": 60000}))
        self.assertFalse(quickcal.previous_is_larger(results, "s", {"pool": 100}))
        self.assertFalse(quickcal.previous_is_larger(results, "missing", {"pool": 100}))
        # more slots on a smaller pool is a throughput choice, not a failed probe
        self.assertFalse(quickcal.previous_is_larger(results, "k", {"pool": 19456, "slots": 8}))
        self.assertTrue(quickcal.previous_is_larger(results, "k", {"pool": 19456, "slots": 4}))

    def test_recurrent_state_scales_with_slots(self):
        # qwen-like hybrid: 64-slot test server holds 64 slots of RS
        memory = {"a": {"model": 9000, "compute": 400, "KV": 512, "RS": 64 * 196}}
        lumped = quickcal.pool_from_kv(memory, 8192, ["a"], {"a": 16384}, safety_mib=256)
        scaled = quickcal.pool_from_kv(memory, 8192, ["a"], {"a": 16384}, safety_mib=256, slots_loaded=64)
        self.assertEqual(lumped, 0)
        self.assertGreater(scaled, 8192)

    def test_budget_never_blocks_the_first_run(self):
        self.assertTrue(quickcal.budget_allows(64, 676, 600, started_any=False))
        self.assertFalse(quickcal.budget_allows(64, 676, 600, started_any=True))

    def test_run_estimate_comes_from_measured_runs(self):
        results = {"role|split|qwen|1|2|x": {"run_s": 90.3}, "role|gpu0|qwen|1|2|x": {"run_s": 23.8},
                   "role|split|gemma|1|2|x": {"run_s": 300}, "sweep|qwen|1|2|x": {"run_s": 999}}
        self.assertEqual(quickcal.measured_run_seconds(results, "qwen"), 90.3)
        self.assertEqual(quickcal.measured_run_seconds({}, "qwen"), quickcal.DEFAULT_RUN_SECONDS)

    def test_failed_confirm_keeps_production_record(self):
        results = {"k": {"pool": 49408, "slots": 4}, "s": {"skip": True}, "small": {"pool": 4096}}
        self.assertTrue(quickcal.keep_previous(results, "k", 8192))
        self.assertFalse(quickcal.keep_previous(results, "s", 8192))
        self.assertFalse(quickcal.keep_previous(results, "small", 8192))
        self.assertFalse(quickcal.keep_previous(results, "missing", 8192))

    def test_confirmation_batches_parallelize_disjoint_cards(self):
        batches = quickcal.confirmation_batches([
            {"device": "a", "id": 1}, {"device": "b", "id": 2}, {"device": "a,b", "id": 3},
            {"device": "c", "id": 4}])
        self.assertEqual({job["id"] for job in batches[0]}, {1, 2, 4})
        self.assertEqual([job["id"] for job in batches[1]], [3])

    def test_sweep_progression_and_noise_stop_rule(self):
        self.assertEqual(quickcal.sweep_concurrencies(64), [1, 2, 4, 8, 12, 16, 24, 32, 64])
        self.assertTrue(quickcal.should_continue_sweep(100, 96))
        self.assertFalse(quickcal.should_continue_sweep(100, 94))

    def test_slots_choose_highest_aggregate_within_pool(self):
        curve = [{"concurrency": 1, "tg": 10}, {"concurrency": 2, "tg": 22},
                 {"concurrency": 4, "tg": 38}, {"concurrency": 8, "tg": 35}]
        self.assertEqual(quickcal.choose_slots(curve, 4 * 8192), 4)
        self.assertEqual(quickcal.choose_slots(curve, 2 * 8192), 2)

    def test_context_covers_32_full_streams(self):
        self.assertEqual(quickcal.context_for_streams(32, 768, 256), 32768)

    def test_sweep_stop_reasons(self):
        self.assertEqual(quickcal.sweep_stop(100, 94), "aggregate fell")
        self.assertEqual(quickcal.sweep_stop(None, 0, error=True), "server error")
        self.assertEqual(quickcal.sweep_stop(None, 0, memory_limit=True), "memory")

    def test_continuous_preview_releases_cards_immediately(self):
        jobs = [
            {"name": "slow-a", "device": "a", "duration": 10},
            {"name": "short-b", "device": "b", "duration": 2},
            {"name": "follow-b", "device": "b", "duration": 1},
        ]
        timeline = quickcal.schedule_lanes(jobs)
        follow = next(item for item in timeline if item["job"]["name"] == "follow-b")
        self.assertEqual(follow["start"], 2)
        for index, left in enumerate(timeline):
            for right in timeline[index + 1:]:
                if quickcal.job_cards(left["job"]) & quickcal.job_cards(right["job"]):
                    self.assertTrue(left["finish"] <= right["start"] or right["finish"] <= left["start"])

    def test_multicard_job_never_overlaps_a_shared_card(self):
        timeline = quickcal.schedule_lanes([
            {"name": "a", "device": "a", "duration": 10},
            {"name": "b", "device": "b", "duration": 2},
            {"name": "ab", "device": "a,b", "duration": 3},
        ])
        for index, left in enumerate(timeline):
            for right in timeline[index + 1:]:
                if quickcal.job_cards(left["job"]) & quickcal.job_cards(right["job"]):
                    self.assertTrue(left["finish"] <= right["start"] or right["finish"] <= left["start"])

    def test_pairs_and_disjoint_single_lanes_start_together(self):
        jobs = [
            {"name": "pair", "device": "a,b", "duration": 10},
            {"name": "single-c", "device": "c", "duration": 8},
            {"name": "single-d", "device": "d", "duration": 8},
        ]
        timeline = quickcal.schedule_lanes(jobs)
        self.assertEqual({item["job"]["name"] for item in timeline if item["start"] == 0},
                         {"pair", "single-c", "single-d"})

    def test_budget_does_not_start_run_that_would_cross_limit(self):
        self.assertTrue(quickcal.budget_allows(20, 30, 50))
        self.assertFalse(quickcal.budget_allows(20, 31, 50))

    def test_incremental_save_runs_after_each_record(self):
        records = {"one": 1}
        snapshots = []
        quickcal.save_incrementally(records, lambda value: snapshots.append(dict(value)))
        records["two"] = 2
        quickcal.save_incrementally(records, lambda value: snapshots.append(dict(value)))
        self.assertEqual(snapshots, [{"one": 1}, {"one": 1, "two": 2}])

    def test_yield_when_ack_is_withdrawn(self):
        import tempfile
        with tempfile.TemporaryDirectory() as directory:
            ack = os.path.join(directory, "ack")
            with open(ack, "w", encoding="utf-8") as stream:
                stream.write("withdrawn")
            old = {key: os.environ.get(key) for key in ("QUICKCAL_MAINTENANCE_ACK", "QUICKCAL_MAINTENANCE_TOKEN")}
            try:
                os.environ["QUICKCAL_MAINTENANCE_ACK"] = ack
                os.environ["QUICKCAL_MAINTENANCE_TOKEN"] = "owned"
                self.assertTrue(quickcal.yield_requested())
            finally:
                for key, value in old.items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value


if __name__ == "__main__":
    unittest.main()


class RealJobShapeTest(unittest.TestCase):
    def test_real_run_jobs_on_different_cards_run_together(self):
        jobs = [{"model": "a", "config": {"device": "CUDA0"}, "duration": 10},
                {"model": "a", "config": {"device": "CUDA1"}, "duration": 10}]
        self.assertEqual(quickcal.job_cards(jobs[0]), {"CUDA0"})
        timeline = quickcal.schedule_lanes(jobs)
        self.assertEqual([item["start"] for item in timeline], [0.0, 0.0])

    def test_jobs_without_a_device_never_share_a_fake_card(self):
        self.assertEqual(quickcal.job_cards({"model": "a"}), set())


class AlternativeSetTest(unittest.TestCase):
    def test_model_needing_two_cards_also_gets_a_set_without_the_lead_card(self):
        caps = {"CUDA0": 12000, "Vulkan1": 16000, "CUDA1": 11000}
        sets = quickcal.candidate_sets_weight(17600, ["Vulkan1", "CUDA0", "CUDA1"], caps, False)
        self.assertIn(["Vulkan1", "CUDA1"], sets)  # without the 4070
        self.assertTrue(any("CUDA0" not in s for s in sets))
        self.assertTrue(any("Vulkan1" not in s for s in sets))


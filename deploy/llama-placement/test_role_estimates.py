"""Offline role estimate regressions; no GPU or calibration sweep is used."""
import configparser
import importlib.machinery
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from contextlib import ExitStack
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
loader = importlib.machinery.SourceFileLoader("role_estimate_placement", str(HERE / "vram-llama-placement"))
spec = importlib.util.spec_from_loader(loader.name, loader)
P = importlib.util.module_from_spec(spec)
loader.exec_module(P)


class RoleEstimateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.model = self.root / "model.gguf"
        self.model.write_bytes(b"weights")
        self.cards = [("CUDA0", 24000), ("CUDA1", 24000)]
        self.resolved = {"gpu0": ["CUDA0"], "gpu1": ["CUDA1"], "gpus0-1": ["CUDA0", "CUDA1"]}

    def run_role(self, role="gpu1", *, records=None, override=None, metadata=True,
                 pool=(16384, 2, 8192, {}), resolved=None, cards=None, vision=False,
                 embedded=False, unresolved=None, kv=None, real_mtp=False,
                 argv_extra=None, model_paths=None, mtp_metadata=False):
        cards = cards or self.cards
        resolved = resolved or self.resolved
        out = self.root / "preset.ini"
        pools = self.root / "pools.json"
        roles_file = self.root / "roles.json"
        roles_file.write_text(json.dumps({k: {"cards": [f"gpu{i}" for i in range(len(v))]} for k, v in resolved.items()}))
        base = configparser.ConfigParser(interpolation=None, strict=False)
        base.optionxform = str
        if embedded or override:
            base.add_section("model")
            if embedded:
                base["model"]["embeddings"] = "1"
            if override:
                base["model"].update(override)
        role_links = []
        fit_calls = []
        def fit_pool(*args, **kwargs):
            fit_calls.append((args[4], kwargs.get("fit_cache_cards")))
            if callable(pool):
                return pool(*args, **kwargs)
            return pool
        role_dir = self.root / "links"
        patches = {
            "BASE": str(self.root / "base.ini"), "OUT": str(out), "POOLS": str(pools),
            "ROLES": str(roles_file), "GPU_VRAM_RESERVE": str(self.root / "reserve.json"),
            "SLOT_SAVE_PATH": "", "role_model_allowlist": lambda _: None,
            "devices": lambda: cards, "models": lambda: model_paths or {"model": str(self.model)},
            "load_roles": lambda _cards: resolved,
            "device_identities": lambda _cards: P.DeviceIdentityMap({}, unresolved=unresolved or set()),
            "load_calibration": lambda: records or {},
            "role_key": lambda _role, model, _path, _cards, _resolved: f"role|{role}|{model}",
            "placement": lambda _model, _path, _base, available, _context: ({"device": available[0][0]}, "estimate"),
            "context_pool": fit_pool,
            "with_mtp": P.with_mtp if real_mtp else lambda _m, _p, placed, _b, _c, p, s, mr, extra: (p, s, mr, extra, ""),
            "reserved_pool": lambda _p, _o, record, _cards: record["pool"],
            "read_gguf_metadata": (lambda _p: {"general.architecture": "test", "test.context_length": 32768, **({"test.nextn_predict_layers": 1} if mtp_metadata else {})}) if metadata else (lambda _p: (_ for _ in ()).throw(ValueError("bad metadata"))),
            "kv_cache_bytes": kv or (lambda _meta, tokens, *_args: tokens * 1024),
            "mtp_settings": P.mtp_settings if real_mtp else lambda *_args: {},
            "mmproj_path": lambda _p: str(self.root / "mmproj.gguf") if vision else None,
            "mmproj_bytes": lambda _p: 1024 if vision else 0,
            "reserve_mib": lambda _name, _cards: 0,
            "link_role_models": lambda _dir, included: role_links.extend(included),
        }
        with ExitStack() as stack:
            for name, value in patches.items():
                stack.enter_context(patch.object(P, name, value))
            stack.enter_context(patch.dict(os.environ, {"VG_LLAMA_ROLE": role, "VG_LLAMA_ROLE_MODELS_DIR": str(role_dir)}))
            stack.enter_context(patch.object(P.sys, "argv", ["placement"] + (argv_extra or [])))
            stack.enter_context(patch.object(P, "MIN_CONTEXT", 8192))
            if base.sections():
                with open(self.root / "base.ini", "w") as f:
                    base.write(f)
            P.main()
        return out.read_text() if out.exists() else "", json.loads(pools.read_text()) if pools.exists() else {}, role_links, fit_calls

    def test_nonprimary_estimate_uses_its_resolved_card_and_node_fit_cache_key(self):
        out, pools, links, calls = self.run_role()
        self.assertIn("device = CUDA1", out)
        self.assertEqual(set(pools), {"model"})
        self.assertEqual([name for name, _ in links], ["model"])
        self.assertEqual(calls[0][0], [("CUDA1", 24000)])
        self.assertEqual(calls[0][1], self.cards)

    def test_estimate_that_cannot_fit_minimum_is_published_nowhere(self):
        out, pools, links, _ = self.run_role(cards=[("CUDA1", 1)], resolved={"gpu1": ["CUDA1"]})
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_nonprimary_vision_uses_measured_pool_exclusion(self):
        with patch.object(P, "needs_measured_pool", return_value=True) as gate:
            out, pools, links, _ = self.run_role(vision=True)
        gate.assert_called()
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_nonprimary_embeddings_are_not_spread_to_each_gpu(self):
        out, pools, links, _ = self.run_role(embedded=True)
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_gpu0_vision_pins_projector_and_accounts_memory(self):
        out, _, _, calls = self.run_role(role="gpu0", resolved=self.resolved, vision=True)
        self.assertIn("device = CUDA0", out)
        self.assertIn("mmproj-device = CUDA0", out)
        self.assertEqual(calls[0][0], [("CUDA0", 24000)])

    def test_context_pool_charges_projector_to_its_configured_card(self):
        base = configparser.ConfigParser(interpolation=None)
        base.optionxform = str
        cards = [("CUDA0", 24000), ("CUDA1", 700)]
        with patch.object(P, "read_gguf_metadata", return_value={"general.architecture": "test", "test.context_length": 32768}), \
             patch.object(P, "kv_cache_bytes", side_effect=lambda _meta, tokens, *_args: tokens * 1024), \
             patch.object(P, "reserve_mib", return_value=0), \
             patch.object(P, "mmproj_bytes", return_value=32 * (1 << 20)), \
             patch.object(P, "fitted_context", return_value=None):
            without_projector = P.context_pool("model", str(self.model), {"device": "CUDA1"}, base, cards)[0]
            on_role_card = P.context_pool("model", str(self.model), {"device": "CUDA1", "mmproj-device": "CUDA1"}, base, cards)[0]
        self.assertGreater(without_projector, on_role_card)

    def test_multi_card_role_remains_calibration_only(self):
        out, pools, links, _ = self.run_role(role="gpus0-1")
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_calibrated_multi_card_device_order_is_preserved_and_compared_as_a_set(self):
        record = {"pool": 16384, "slots": 2, "device": "CUDA1,CUDA0",
                  "tensor-split": "40,60", "tg1": 20, "pp": 100}
        out, pools, links, _ = self.run_role(role="gpus0-1", records={"role|gpus0-1|model": record})
        self.assertIn("device = CUDA1,CUDA0", out)
        self.assertIn("tensor-split = 40,60", out)
        self.assertEqual(set(pools), {"model"})
        self.assertEqual([name for name, _ in links], ["model"])

        for device in ("CUDA0,CUDA2", "CUDA0,CUDA0"):
            with self.subTest(device=device):
                rejected = dict(record, device=device)
                out, pools, links, _ = self.run_role(role="gpus0-1", records={"role|gpus0-1|model": rejected})
                self.assertNotIn("[model]", out)
                self.assertEqual(pools, {})
                self.assertEqual(links, [])

    def test_unreadable_metadata_skips_instead_of_estimate(self):
        out, pools, links, _ = self.run_role(metadata=False)
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_base_override_device_is_checked_after_merge(self):
        out, pools, links, _ = self.run_role(override={"device": "CUDA0"})
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_base_override_projector_device_is_checked_after_merge(self):
        out, pools, links, _ = self.run_role(role="gpu0", vision=True, override={"mmproj-device": "CUDA1"})
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_base_override_context_cannot_exceed_validated_pool(self):
        out, pools, links, _ = self.run_role(override={"ctx-size": "50000"})
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_gpu0_unsafe_old_single_card_estimate_is_now_rejected(self):
        out, pools, links, _ = self.run_role(role="gpu0", cards=[("CUDA0", 1)], resolved={"gpu0": ["CUDA0"]})
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_reserve_clamp_failure_publishes_nothing(self):
        cards = [("CUDA1", 550)]
        expensive_kv = lambda _meta, tokens, *_args: tokens * 1024 if tokens <= 8192 else tokens * 32768
        out, pools, links, _ = self.run_role(cards=cards, resolved={"gpu1": ["CUDA1"]},
                                             pool=(100000, 4, 32768, {}), kv=expensive_kv)
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_unresolved_role_keeps_previous_preset_and_absent_role_writes_empty(self):
        out_path = self.root / "preset.ini"
        out_path.write_text("previous preset")
        out, pools, links, _ = self.run_role(unresolved={"gpu0"})
        self.assertEqual(out, "previous preset")
        self.assertEqual(pools, {})
        self.assertEqual(links, [])
        out, pools, links, _ = self.run_role(resolved={"gpu1": []})
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_calibrated_and_skip_records_keep_existing_behavior(self):
        record = {"pool": 8192, "slots": 1, "device": "CUDA1", "tg1": 20, "pp": 100}
        out, pools, links, _ = self.run_role(records={"role|gpu1|model": record})
        self.assertIn("device = CUDA1", out)
        self.assertEqual(set(pools), {"model"})
        self.assertEqual(len(links), 1)
        out, pools, links, _ = self.run_role(records={"role|gpu1|model": dict(record, skip=True)})
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_failed_non_role_pool_is_omitted_from_pools_output(self):
        def failed_pool(*_args, **_kwargs):
            raise RuntimeError("fit failed")

        out, pools, _, _ = self.run_role(role="", pool=failed_pool)
        self.assertIn("[model]", out)
        self.assertNotIn("model", pools)

    def test_whole_node_mtp_pool_is_clamped_to_smaller_role_card_fit(self):
        for capacity, fit_pool in ((521, 8192), (8000, 16384), (24000, 32768)):
            with self.subTest(capacity=capacity, fit_pool=fit_pool):
                cards = [("CUDA0", 24000), ("CUDA1", capacity)]
                stat = self.model.stat()
                key = (f"mtp|model|{stat.st_size}|{int(stat.st_mtime)}|"
                       f"CUDA0:24000;CUDA1:{capacity}|")
                records = {key: {"pool": 46336, "slots": 2, "device": "CUDA0"}}

                out, pools, _, _ = self.run_role(role="gpu1", cards=cards, records=records,
                                                 real_mtp=True,
                                                 pool=(fit_pool, 2, fit_pool, {}))

                # The role's own fit remains the hard ceiling across different
                # card capacities, even when the shared record is much larger.
                self.assertIn("measured pool", out)
                self.assertLessEqual(pools["model"]["pool_tokens"], fit_pool)
                self.assertLess(pools["model"]["pool_tokens"], records[key]["pool"])

    def test_whole_node_mtp_record_preserves_fresh_cpu_spill_fit(self):
        cards = [("CUDA0", 24000), ("CUDA1", 521)]
        stat = self.model.stat()
        key = (f"mtp|model|{stat.st_size}|{int(stat.st_mtime)}|"
               "CUDA0:24000;CUDA1:521|")
        records = {key: {"pool": 16384, "slots": 2, "device": "CUDA0"}}

        out, pools, _, _ = self.run_role(role="gpu1", cards=cards, records=records,
                                         real_mtp=True,
                                         pool=(8192, 1, 8192, {"n-gpu-layers": "20"}))

        self.assertEqual(pools["model"]["pool_tokens"], 8192)
        self.assertIn("n-gpu-layers = 20", out)

    def test_base_pinned_prefix_flag_survives_measured_cached_value(self):
        with patch.object(P, "measured_prefix_settings", return_value={"cache-idle-slots": "0"}):
            out, _, _, _ = self.run_role(override={"cache-idle-slots": "1"})
        self.assertIn("cache-idle-slots = 1", out)
        self.assertFalse(P.prefix_changed({"cache-idle-slots": "1"},
                                          {"cache-idle-slots": "0"},
                                          {"cache-idle-slots": "1"}))

    def test_spent_estimate_budget_keeps_calibrated_model_and_skips_uncalibrated(self):
        second = self.root / "second.gguf"
        second.write_bytes(b"other")
        third = self.root / "third.gguf"
        third.write_bytes(b"another")
        model_paths = {"model": str(self.model), "second": str(second), "third": str(third)}
        calibrated = {"pool": 8192, "slots": 1, "device": "CUDA1", "tg1": 20, "pp": 100}
        records = {"role|gpu1|second": calibrated}
        ticks = iter((0, 1, 2, 3, 421, 510))
        with patch.object(P.time, "monotonic", side_effect=lambda: next(ticks)):
            out, pools, links, _ = self.run_role(records=records, model_paths=model_paths)
        self.assertIn("[model]", out)
        self.assertIn("[second]", out)
        self.assertNotIn("[third]", out)
        self.assertEqual(pools.keys(), {"model", "second"})
        self.assertEqual([name for name, _ in links], ["model", "second"])

    def test_budget_expiring_during_fit_skips_mtp_preflight(self):
        with patch.object(P, "estimated_role_pool", return_value=(16384, 2, 8192, {})), \
             patch.object(P, "with_mtp") as mtp, \
             patch.object(P.time, "monotonic", side_effect=(0, 1, 2, 421)):
            out, pools, links, _ = self.run_role()
        mtp.assert_not_called()
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])

    def test_prefix_probe_is_skipped_for_rejected_estimate(self):
        calls = []
        with patch.object(P, "measured_prefix_settings",
                          side_effect=lambda *a, **k: calls.append((a, k)) or {}):
            out, pools, links, _ = self.run_role(override={"device": "CUDA0"},
                                                  argv_extra=["--calibrate-prefix"])
        self.assertNotIn("[model]", out)
        self.assertEqual(pools, {})
        self.assertEqual(links, [])
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()

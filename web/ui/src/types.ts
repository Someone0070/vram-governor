export type RuntimeCapabilities = Record<string, boolean>;
export type Accelerator = {
  id:string; node_id:string; vendor:string; model:string; driver?:string;memory_kind?:string;
  vram_used_mb:number; vram_total_mb:number; vram_free_mb:number;
  utilization_pct:number; temperature_c:number; runtime_capabilities?:RuntimeCapabilities;
  power_draw_w?:number;power_limit_w?:number;fan_speed_pct?:number;graphics_clock_mhz?:number;memory_clock_mhz?:number;pcie_generation?:number;pcie_width?:number;performance_state?:string;
};
export type SystemTelemetry = {hostname?:string;os?:string;kernel?:string;architecture?:string;cpu_model?:string;cpu_logical?:number;cpu_utilization_pct?:number;load_1?:number;load_5?:number;load_15?:number;ram_total_mb?:number;ram_used_mb?:number;ram_available_mb?:number;swap_total_mb?:number;swap_used_mb?:number;root_disk_total_mb?:number;root_disk_used_mb?:number;root_disk_free_mb?:number;network_addresses?:string[];network_rx_bytes_per_second?:number;network_tx_bytes_per_second?:number;uptime_seconds?:number;sampled_at?:string};
export type LogEntry = {timestamp:string;level:string;message:string;attributes?:Record<string,unknown>};
export type FleetNode = {
  id:string; name:string; location_class:"local"|"remote"; priority_tier:string; scheduling_state:string;
  desired:{scheduling_enabled:boolean;power:string;desired_pool?:string;auto_reconcile:boolean;power_control_mode:string};
  observed:{connectivity:string;lifecycle:string;power:string;ready?:boolean;last_heartbeat?:string;last_seen_at?:string;agent_version?:string;system?:SystemTelemetry;agent_logs?:LogEntry[];ai_mode?:{supported:boolean;enabled:boolean;until:string}};
  accelerators:Accelerator[]; registered_at:string; updated_at:string; setup_status?:string;
};
export type Target = {
  id:string;adapter:string;endpoint?:string;accelerator_id?:string;capability_error?:string;models?:string[];resident_models?:string[];cloud:boolean;
  enabled:boolean;quarantined:boolean;context_limit?:number;slots:number;active?:number;capacity_source?:string;
  capacity_verified:boolean;supports_model_lifecycle:boolean;supports_accelerator_reclaim?:boolean;supports_runtime_profile_switch?:boolean;sharing_enabled:boolean;guarded_exploration:boolean;
  standalone_vram_mb?:number;standalone_vram_source?:string;standalone_vram_verified?:boolean;accelerator_vram_mb?:number;vram_reserve_mb?:number;predicted_slowdown?:number;
  max_slowdown?:number;safety_critical?:boolean;circuit_state?:string;circuit_open_until?:string;circuit_failures?:number;queue_running?:number;queue_pending?:number;
  runtime_profiles?:{id:string;context_limit:number;slots:number}[];active_runtime_profile?:string;
  model_pools?:Record<string,ModelPool>;comfy_ui?:boolean;companion_accelerator_ids?:string[];
};
// Per-model shared context pool (llama.cpp unified KV): requests draw tokens
// from pool_tokens, at most max_request_tokens each, up to slots at once.
export type ModelPool = {pool_tokens:number;slots:number;max_request_tokens:number;decode_tps?:number;prompt_tps?:number};
export type ExecutionPerformance = {duration_ms?:number;ttft_ms?:number;prompt_tokens?:number;completion_tokens?:number;total_tokens?:number;prompt_tps?:number;decode_tps?:number;total_tps?:number;source?:string};
export type Workload = {
  request:{id:string;owner_id:string;plane:string;adapter:string;workload_type:string;priority:number;qos?:string;disruption?:string;created_at:string;bounds?:{context_tokens?:number;max_output?:number;frames?:number;width?:number;height?:number;steps?:number}};
  status:string;progress?:number;progress_stage?:string;progress_current?:number;progress_total?:number;progress_node?:string;error?:string;
  decision?:{blocker?:string;target_id?:string;accelerator_id?:string;estimated_start?:string;estimated_end?:string;confidence?:number};
  plan?:{target_id:string;accelerator_id?:string;model?:string;target_context_limit?:number;target_slots?:number};
  execution?:{external_id?:string;started_at:string;performance?:ExecutionPerformance};
  created_at:string;started_at?:string;updated_at:string;finished_at?:string;execution_attempts?:number;actual_cost_cents?:number;
};
export type Residency = {id:string;target_id:string;accelerator_id?:string;model:string;desired_tier:string;observed_tier:string;policy:string;use_count:number;last_used_at?:string;last_error?:string;warm_ram_supported:boolean};
export type ResidencyTransition = {id:string;idempotency_key:string;target_id:string;accelerator_id?:string;model:string;from_tier:string;to_tier:string;reason:string;status:"planned"|"running"|"succeeded"|"failed";error?:string;created_at:string;started_at?:string;finished_at?:string};
export type AuditEvent = {id:string;type:string;severity:string;timestamp:string;workload_id?:string;actor_id?:string;payload?:unknown};
export type Incident = {id:string;severity:string;confidence:number;summary:string;evidence_refs?:string[];status:string;proposal?:unknown;analysis_workload_id?:string;actual_provider?:string;actual_model?:string;updated_at:string};
export type Readiness = {mode:string;state_backend:string;artifact_backend:string;release_gate:string;checks:{id:string;label:string;status:"ready"|"partial"|"missing"|"off";detail:string}[]};
export type Integrations = {integrations:{id:string;label:string;enabled:boolean;ready:boolean;detail:string;secret_bindings?:Record<string,boolean>;allowed?:string[]}[];residency:{enabled:boolean;idle_unload_seconds:number;min_residency_seconds:number;quiet_hours_start?:string;quiet_hours_end?:string};restart_required_fields:string[]};
export type Overview = {
  readiness?:Readiness;nodes:FleetNode[];targets:Target[];workloads:Workload[];events:AuditEvent[];
  model_residencies:Residency[];residency_transitions:ResidencyTransition[];
  budget_reservations:{workload_id:string;reserved_cents:number;actual_cents:number;status:string}[];
  scheduler_learning_samples:{id:number;accelerator_id:string;workload_class:string;outcome:string;created_at:string}[];
  interference_profiles:{key:string;accelerator_id:string;runtime_version:string;workload_classes:string[];p95_vram_mb:number;p95_duration_ms:number;predicted_slowdown:number;samples:number;successes:number;rollbacks:number;confidence:number;version:number}[];
  performance_profiles:{id:string;hardware:{gpu_model:string;vram_total_mb:number;host_cpu?:string;host_ram_mb?:number;pcie_info?:string};runtime_name:string;runtime_version:string;model_artifact_id:string;context_profile:number;concurrency:number;prefill:{context_tokens?:number;tok_per_sec:number}[];decode:{concurrency?:number;tok_per_sec:number}[];measured_at:string;sample_count:number;notes?:string[]}[];
  transition_plans:{id:string;workload_id:string;victim_workload_id?:string;reason:string;status:string;error?:string;created_at:string}[];
  node_commands:{id:string;node_id:string;command:string;args?:Record<string,unknown>;issued_by:string;status:string;created_at:string;completed_at?:string;result?:unknown;error?:string}[];
  incidents:Incident[];incident_counts?:{total:number;unresolved?:number};notifications:{id:string;event_type:string;attempts:number;last_error?:string;delivered_at?:string}[];
  accelerator_reservations?:AcceleratorReservation[];
  /** each waiting LLM job's 1-based place in the scheduler's dispatch order */
  queue_order?:Record<string,number>;
};
export type TelemetrySnapshot = {timestamp:string;system:SystemTelemetry;accelerators:Accelerator[]};
export type TelemetryHistory = {node_id:string;range_minutes:number;samples:TelemetrySnapshot[]};
export type SmartPlug = {node_id:string;configured:boolean;control_enabled:boolean;reachable:boolean;power:string;voltage_v?:number;current_a?:number;active_power_w?:number;apparent_power_va?:number;reactive_power_var?:number;power_factor?:number;energy_today_kwh?:number;energy_yesterday_kwh?:number;energy_total_kwh?:number;observed_at?:string;error?:string};
export type NodePower = {node_id:string;node_name:string;plug_configured:boolean;plug_control_enabled:boolean;poweroff_ssh_configured:boolean;poweroff_ssh_restart:boolean;plug_cut_delay_seconds:number;idle_off_seconds:number;burst_mode:string;disabled_reason?:string;running_jobs:number;hang_recovery:{enabled:boolean;phase:string;last_cycle?:string;attempts_in_window:number;reason?:string};state:{phase:string;phase_since:string;last_decision?:string;override?:string;last_on?:string;last_off?:string;disabled_reason?:string}};
export type NodeEnrollment = {node_id:string;node_name:string;status:"active"|"revoked";created_at:string;updated_at:string};
export type AcceleratorModels = {accelerator_id:string;models:string[];set_by?:string;set_at?:string};
export type AcceleratorModelsDetail = AcceleratorModels & {offered:string[]};
export type CloudProviderModel = {
  lb_model:string;provider_model:string;input_usd_per_m:number;cached_usd_per_m:number;output_usd_per_m:number;context_limit?:number;
  price_source?:string;price_at?:string;price_locked?:boolean;quantization?:string;price_error?:string;openrouter_model?:string;disabled?:boolean;
};
export type CloudProviderSpend = {day:string;provider_id:string;spent_micros:number;granted_micros:number;requests:number;prompt_tokens:number;cached_tokens:number;completion_tokens:number};
export type CloudProviderCatalogEntry = {
  provider_model:string;context_length?:number;suggested_lb_model?:string;confidence?:number;
  input_usd_per_m?:number;cached_usd_per_m?:number;output_usd_per_m?:number;quantization?:string;price_source?:string;price_at?:string;price_error?:string;
};
export type CloudProviderCatalog = {models:CloudProviderCatalogEntry[];lb_models:string[]};
export type CloudProviderRecent = {
  at:string;lb_model:string;provider_model:string;status:"ok"|"retried"|"failed"|"cancelled";
  prompt_tokens:number;cached_tokens:number;completion_tokens:number;cost_micros:number;duration_ms:number;error?:string;
};
export type CloudProvider = {
  id:string;label:string;base_url:string;enabled:boolean;slots:number;models:CloudProviderModel[];daily_cap_usd:number;requests_per_minute?:number;requests_per_day?:number;requests_last_minute?:number;requests_started_today?:number;
  key_last4?:string;key_set_at?:string;created_at:string;updated_at:string;
  ready:boolean;not_ready_reason?:string;target_id:string;today:CloudProviderSpend;
  cap_micros:number;reserved_micros:number;remaining_micros:number;in_flight:number;recent:CloudProviderRecent[];
  pricing_source?:{openrouter_provider?:string};catalog?:CloudProviderCatalogEntry[];catalog_at?:string;catalog_base_url?:string;
};
export type CloudProviderTest = {models:string[];http_status:number;latency_ms:number;error?:string};


/** Work kinds a card may take. An empty list means any work. */
export type CardUse="llm"|"comfy"|"speech"|"mining";
export type AcceleratorReservation={accelerator_id:string;reserved_for?:"comfy"|"llm"|"mining"|"none";uses?:CardUse[];set_by?:string;set_at?:string};

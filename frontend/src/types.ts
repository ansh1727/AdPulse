export interface TimePoint {
  ts: string;
  eps: number;
  lag: number;
  e2e_p95_ms: number;
  ai_p95_ms: number;
  actual_ctr: number;
  pred_ctr: number;
}

export interface CampaignRow {
  campaign_id: string;
  campaign_name: string;
  advertiser: string;
  impressions: number;
  clicks: number;
  conversions: number;
  spend_usd: number;
  actual_ctr: number;
  pred_ctr: number;
}

export interface H3Cell {
  h3_index: string;
  city: string;
  lat: number;
  lng: number;
  impressions: number;
  clicks: number;
  actual_ctr: number;
  pred_ctr: number;
  spend_usd: number;
}

export interface PartitionInfo {
  partition: number;
  latest_offset: number;
  committed_offset: number;
  lag: number;
}

export interface WorkerInfo {
  worker_id: string;
  alive: boolean;
  partitions: number[];
  processed_count: number;
}

export interface RecentEvent {
  event_id: string;
  event_type: string;
  campaign_name: string;
  city: string;
  h3_index: string;
  site_category: string;
  device_model: string;
  bid_usd: number;
  pred_ctr: number;
  is_click: number;
  fraud_flag: number;
}

export interface FraudAlert {
  event_id: string;
  campaign_id: string;
  city: string;
  h3_index: string;
  device_ip: string;
  ts: number;
}

export interface LivePayload {
  kpis: {
    total_events: number;
    total_clicks: number;
    total_conversions: number;
    total_spend_usd: number;
    total_fraud: number;
    overall_actual_ctr: number;
    overall_pred_ctr: number;
    current_eps: number;
    redis_connected: boolean;
  };
  latency: {
    e2e_p50_ms: number;
    e2e_p95_ms: number;
    e2e_p99_ms: number;
    ai_p50_ms: number;
    ai_p95_ms: number;
    ai_p99_ms: number;
  };
  broker: {
    mode: string;
    num_partitions: number;
    total_produced: number;
    total_committed: number;
    total_lag: number;
    partitions: PartitionInfo[];
  };
  workers: {
    rebalance_count: number;
    workers: WorkerInfo[];
  };
  simulator: {
    running: boolean;
    target_rate: number;
    actual_eps: number;
    total_emitted: number;
    fraud_mode: boolean;
  };
  model_meta: {
    model_type?: string;
    val_roc_auc?: number;
    val_log_loss?: number;
    feature_dim?: number;
  };
  sla: {
    target_eps: number;
    target_e2e_p95_ms: number;
    target_ai_p95_ms: number;
    e2e_ok: boolean;
    ai_ok: boolean;
    zero_loss_ok: boolean;
  };
  campaigns: CampaignRow[];
  h3_cells: H3Cell[];
  recent_events: RecentEvent[];
  fraud_alerts: FraudAlert[];
  timeseries: TimePoint[];
}

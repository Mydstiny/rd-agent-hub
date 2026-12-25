pub mod errors;
pub mod events;
pub mod methods;
pub mod models;
pub mod ts_gen;

pub use errors::*;
pub use events::*;
pub use methods::*;
pub use models::*;

/// Hub Protocol v2 constants (02-protocol.md).
pub const PROTOCOL_VERSION: u32 = 2;
pub const DEFAULT_PORT: u16 = 9450;
pub const MDNS_SERVICE_TYPE: &str = "_rdagenthub._tcp.local.";
pub const SAS_DOMAIN: &[u8] = b"rdhub-sas-v1";
pub const MAX_PAIRED_DEVICES: usize = 16;
pub const MAX_INFLIGHT_REQUESTS: usize = 32;
pub const MAX_WATCHED_SESSIONS: usize = 8;
pub const MAX_TEXT_FRAME_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_MESSAGE_TEXT_BYTES: usize = 256 * 1024;
pub const MAX_ATTACHMENTS_PER_MESSAGE: usize = 8;
pub const MAX_IMAGE_UPLOAD_BYTES: usize = 10 * 1024 * 1024;
pub const MAX_FILE_UPLOAD_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_BLOB_DOWNLOAD_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_FS_READ_BYTES: usize = 512 * 1024;
pub const MAX_DIFF_BYTES: usize = 2 * 1024 * 1024;
/// Total inline patch budget for one `git.diff` response with `allPatches: true` (1.5 MiB).
pub const MAX_ALL_PATCHES_BYTES: usize = 1536 * 1024;
/// Maximum untracked files listed by `git.state` / `git.diff` before the list is capped.
pub const MAX_UNTRACKED_LISTED: usize = 2000;
pub const DEFAULT_MAX_MANAGED_SESSIONS: usize = 12;
pub const MAX_PER_SESSION_PROCESSES: usize = 6;
pub const INVITE_TTL_SECS: u64 = 120;
pub const DEVICE_CERT_VALIDITY_DAYS: u32 = 180;
pub const DEVICE_CERT_RENEW_WINDOW_DAYS: u32 = 45;
pub const SERVER_CERT_VALIDITY_DAYS: u32 = 397;
pub const SERVER_CERT_RENEW_WINDOW_DAYS: u32 = 30;
pub const CA_CERT_VALIDITY_DAYS: u32 = 3650;
pub const WS_PING_INTERVAL_SECS: u64 = 20;
pub const WS_CLIENT_IDLE_TIMEOUT_SECS: u64 = 45;
pub const WS_HUB_IDLE_TIMEOUT_SECS: u64 = 60;
pub const WS_CLOSE_REPLACED: u16 = 4001;
pub const WS_CLOSE_REVOKED: u16 = 4003;
pub const WS_CLOSE_BACKPRESSURE: u16 = 4008;
pub const TEXT_HELPER_LEASE_TTL_MS: u64 = 15_000;
pub const TEXT_HELPER_MAX_LEASES_PER_DEVICE: usize = 8;
pub const TEXT_HELPER_MAX_LEASES_GLOBAL: usize = 32;

/// Root bundle used for generating the complete JSON Schema.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HubProtocolV2Schema {
    // Pairing REST DTOs
    pub pair_invite: PairInvitePayload,
    pub pair_request: PairRequest,
    pub pair_response: PairResponse,
    pub pair_start_request: PairStartRequest,
    pub pair_start_response: PairStartResponse,
    pub pair_reveal_request: PairRevealRequest,
    pub pair_reveal_response: PairRevealResponse,
    pub pair_finish_request: PairFinishRequest,
    pub pair_finish_pending: PairFinishPendingResponse,

    // Wire frames & enums
    pub client_frame: ClientFrame,
    pub server_frame: ServerFrame,
    pub method_name: MethodName,
    pub event_kind: EventKind,
    pub error_code: ErrorCode,
    pub device_auth_error_code: DeviceAuthErrorCode,
    pub notice_code: NoticeCode,

    // Core models
    pub hub_info: HubInfo,
    pub harness_info: HarnessInfo,
    pub project: Project,
    pub session_summary: SessionSummary,
    pub turn: Turn,
    pub item: Item,
    pub quota: Quota,
    pub git_state: GitState,
    pub checkpoint: Checkpoint,
    pub bg_state: BgState,
    pub env_state: EnvState,
    pub fs_entry: FsEntry,

    // 8.1 Connection & global RPC DTOs
    pub hub_hello_params: HubHelloParams,
    pub hub_hello_result: HubHelloResult,
    pub blob_begin_params: BlobBeginParams,
    pub blob_begin_result: BlobBeginResult,
    pub hub_state_result: HubStateResult,
    pub op_read_params: OpReadParams,
    pub op_read_result: OpReadResult,
    pub device_renew_params: DeviceRenewParams,
    pub device_renew_result: DeviceRenewResult,
    pub device_rename_params: DeviceRenameParams,
    pub harness_models_params: HarnessModelsParams,
    pub harness_models_result: HarnessModelsResult,
    pub hub_set_cap_params: HubSetCapParams,
    pub harness_set_source_params: HarnessSetSourceParams,
    pub harness_set_source_result: HarnessSetSourceResult,
    pub hub_set_cap_result: HubSetCapResult,
    pub quota_read_params: QuotaReadParams,
    pub quota_read_result: QuotaReadResult,

    // 8.2 Projects & files RPC DTOs
    pub project_list_result: ProjectListResult,
    pub project_browse_params: ProjectBrowseParams,
    pub project_browse_result: ProjectBrowseResult,
    pub fs_list_params: FsListParams,
    pub fs_list_result: FsListResult,
    pub fs_read_params: FsReadParams,
    pub fs_read_result: FsReadResult,
    pub fs_search_params: FsSearchParams,
    pub fs_search_result: FsSearchResult,

    // 8.3 Sessions & 8.4 Turns RPC DTOs
    pub send_input: SendInput,
    pub session_config_patch: SessionConfigPatch,
    pub session_list_params: SessionListParams,
    pub session_list_result: SessionListResult,
    pub session_read_params: SessionReadParams,
    pub session_read_result: SessionReadResult,
    pub session_watch_params: SessionWatchParams,
    pub session_create_params: SessionCreateParams,
    pub sid_result: SidResult,
    pub sid_params: SidParams,
    pub session_take_params: SessionTakeParams,
    pub session_rename_params: SessionRenameParams,
    pub session_fork_params: SessionForkParams,
    pub session_config_params: SessionConfigParams,
    pub session_config_result: SessionConfigResult,
    pub session_handoff_params: SessionHandoffParams,
    pub session_agents_result: SessionAgentsResult,
    pub session_agent_items_params: SessionAgentItemsParams,
    pub session_agent_items_result: SessionAgentItemsResult,
    pub session_artifacts_result: SessionArtifactsResult,
    pub session_bg_result: SessionBgResult,
    pub session_bg_stop_params: SessionBgStopParams,
    pub session_env_result: SessionEnvResult,
    pub turn_send_params: TurnSendParams,
    pub turn_send_result: TurnSendResult,
    pub queue_remove_params: QueueRemoveParams,
    pub queue_promote_params: QueuePromoteParams,
    pub turn_interrupt_params: TurnInterruptParams,
    pub turn_interrupt_result: TurnInterruptResult,
    pub bg_queue_meta: BgQueueMeta,
    pub approval_answer_params: ApprovalAnswerParams,
    pub state_result: StateResult,
    pub question_answer_params: QuestionAnswerParams,

    // 8.5 Git, worktrees & checkpoints RPC DTOs
    pub git_state_result: GitStateResult,
    pub git_diff_params: GitDiffParams,
    pub git_diff_result: GitDiffResult,
    pub git_draft_result: GitDraftResult,
    pub git_commit_params: GitCommitParams,
    pub git_commit_result: GitCommitResult,
    pub git_pr_params: GitPrParams,
    pub git_pr_result: GitPrResult,
    pub worktree_remove_params: WorktreeRemoveParams,
    pub checkpoint_list_result: CheckpointListResult,
    pub checkpoint_restore_params: CheckpointRestoreParams,
    pub checkpoint_restore_result: CheckpointRestoreResult,

    // 8.6 Text Input Helper RPC DTOs
    pub text_helper_bind_params: TextHelperBindParams,
    pub text_helper_bind_result: TextHelperBindResult,
    pub text_helper_snapshot_params: TextHelperSnapshotParams,
    pub text_helper_snapshot_result: TextHelperSnapshotResult,
    pub text_helper_release_params: TextHelperReleaseParams,

    // 10 Event payload DTOs
    pub session_upserted_event: SessionUpsertedEvent,
    pub session_removed_event: SessionRemovedEvent,
    pub approval_pending_event: ApprovalPendingEvent,
    pub approval_resolved_event: ApprovalResolvedEvent,
    pub quota_updated_event: QuotaUpdatedEvent,
    pub harness_updated_event: HarnessUpdatedEvent,
    pub hub_updated_event: HubUpdatedEvent,
    pub turn_event: TurnEvent,
    pub item_event: ItemEvent,
    pub item_updated_event: ItemUpdatedEvent,
    pub item_delta_event: ItemDeltaEvent,
    pub usage_updated_event: UsageUpdatedEvent,
    pub git_updated_event: GitUpdatedEvent,
    pub bg_updated_event: BgUpdatedEvent,
    pub env_updated_event: EnvUpdatedEvent,
    pub spectate_state_event: SpectateStateEvent,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn frame_serialization_round_trip() {
        let req = ClientFrame {
            t: RequestTag::Req,
            id: "01J00000000000000000000001".to_string(),
            m: MethodName::SessionList,
            p: serde_json::json!({}),
            op: None,
        };
        let encoded = serde_json::to_string(&req).unwrap();
        assert!(encoded.contains("\"t\":\"req\""));
        assert!(encoded.contains("\"m\":\"session.list\""));
        let decoded: ClientFrame = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded.id, req.id);
        assert_eq!(decoded.m, MethodName::SessionList);
    }

    #[test]
    fn item_union_serialization_uses_kind_tag() {
        let item = Item {
            id: "it-1".to_string(),
            turn: "t-1".to_string(),
            seq: 1,
            ts: 1_795_723_001_000,
            status: ItemStatus::Done,
            agent: None,
            payload: ItemPayload::Assistant {
                text: "Hello".to_string(),
            },
        };
        let value = serde_json::to_value(&item).unwrap();
        assert_eq!(value["kind"], "assistant");
        assert_eq!(value["text"], "Hello");
        let round: Item = serde_json::from_value(value).unwrap();
        assert_eq!(round.id, "it-1");
    }

    #[test]
    fn capability_variants_serialize_as_spec() {
        let caps = Capabilities::default();
        let val = serde_json::to_value(&caps).unwrap();
        assert_eq!(val["streaming"], true);
        let coarse = Capabilities {
            streaming: StreamingCap::Coarse,
            approvals: ApprovalCap::Extension,
            native_queue: NativeQueueCap::ClearOnly,
            subagents: ReadCap::Read,
            computer: ComputerCap::Actions,
            rewind_conversation: RewindCap::Fork,
            usage: UsageCap::Context,
            images: ImageCap::Route,
            ..Capabilities::default()
        };
        let cval = serde_json::to_value(&coarse).unwrap();
        assert_eq!(cval["streaming"], "coarse");
        assert_eq!(cval["approvals"], "extension");
        assert_eq!(cval["nativeQueue"], "clear_only");
        assert_eq!(cval["subagents"], "read");
        assert_eq!(cval["computer"], "actions");
        assert_eq!(cval["rewindConversation"], "fork");
        assert_eq!(cval["usage"], "context");
        assert_eq!(cval["images"], "route");
    }

    #[test]
    fn checked_in_schema_matches_generator() {
        let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let json_path = workspace_root.join("schema/hub-v2.schema.json");
        let ts_path = workspace_root.join("schema/hub-v2.d.ts");
        if json_path.exists() && ts_path.exists() {
            let expected_json = ts_gen::generate_json_schema();
            let expected_ts = ts_gen::generate_typescript_defs();
            assert_eq!(
                std::fs::read_to_string(&json_path).unwrap(),
                expected_json,
                "schema/hub-v2.schema.json is out of date; run gen_schema"
            );
            assert_eq!(
                std::fs::read_to_string(&ts_path).unwrap(),
                expected_ts,
                "schema/hub-v2.d.ts is out of date; run gen_schema"
            );
        }
    }
}

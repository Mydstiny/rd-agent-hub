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
    pub pair_invite: PairInvitePayload,
    pub pair_request: PairRequest,
    pub pair_response: PairResponse,
    pub pair_start_request: PairStartRequest,
    pub pair_start_response: PairStartResponse,
    pub pair_reveal_request: PairRevealRequest,
    pub pair_reveal_response: PairRevealResponse,
    pub pair_finish_request: PairFinishRequest,
    pub pair_finish_pending: PairFinishPendingResponse,
    pub client_frame: ClientFrame,
    pub server_frame: ServerFrame,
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
    pub method_name: MethodName,
    pub event_kind: EventKind,
    pub error_code: ErrorCode,
    pub notice_code: NoticeCode,
    pub text_helper_bind_params: TextHelperBindParams,
    pub text_helper_bind_result: TextHelperBindResult,
    pub text_helper_snapshot_params: TextHelperSnapshotParams,
    pub text_helper_snapshot_result: TextHelperSnapshotResult,
    pub text_helper_release_params: TextHelperReleaseParams,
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

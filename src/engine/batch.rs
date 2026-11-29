//! Batch operations (StartBatchOperation, StopBatchOperation, DescribeBatchOperation,
//! ListBatchOperations), as the Go server runs them.
//!
//! A batch job is a system workflow run in the target namespace, exactly like on the Go server:
//! type `temporal-sys-batch-workflow-protobuf`, task queue `temporal-sys-per-ns-tq`, hidden from
//! ordinary listings by `TemporalNamespaceDivision = 'TemporalBatcher'`, with the operation type,
//! reason, query or executions in its memo. An in-process worker (one per namespace with open
//! batch jobs) plays the part of the Go server's per-namespace batcher worker: it runs the batch
//! workflow (one activity, then the stats memo and the result) and the batch activity, which
//! selects runs page by page with the visibility query and applies the operation to each through
//! the same handlers as the public API, with the Go batcher's rate limit, concurrency, retries
//! and heartbeated progress. Stopping a job terminates its run.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration as StdDuration;

use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::Instant;
use tonic::{Request, Status};

use super::Engine;
use super::sadefs;
use crate::proto::temporal::api::batch::v1 as batch_pb;
use crate::proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowService;
use crate::service::Svc;
use crate::util::*;

use wsv1::start_batch_operation_request::Operation as Op;

pub const WF_TYPE: &str = "temporal-sys-batch-workflow-protobuf";
pub const WF_TYPE_LEGACY: &str = "temporal-sys-batch-workflow";
pub const TASK_QUEUE: &str = "temporal-sys-per-ns-tq";
pub const DIVISION: &str = "TemporalBatcher";
const ADMIN_DIVISION: &str = "TemporalAdminBatcher";
const ACTIVITY_TYPE: &str = "BatchActivityWithProtobuf";
const INPUT_TYPE: &str = "temporal.server.api.batch.v1.BatchOperationInput";
const IDENTITY: &str = "temporal-system@rustify";

const MEMO_TYPE: &str = "batch_operation_type";
const MEMO_REASON: &str = "batch_operation_reason";
const MEMO_STATS: &str = "batch_operation_stats";
const MEMO_QUERY: &str = "batch_operation_visibility_query";
const MEMO_EXECUTIONS: &str = "batch_operation_executions";

// Go dynamic config defaults.
/// frontend.MaxConcurrentBatchOperationPerNamespace
const MAX_CONCURRENT: i64 = 1;
/// worker.batcherRPS
const BATCHER_RPS: f64 = 50.0;
/// worker.batcherConcurrency
const BATCHER_CONCURRENCY: i64 = 5;
/// frontend.visibilityMaxPageSize
const MAX_PAGE_SIZE: i32 = 1000;
/// The batch activity's page size.
const PAGE_SIZE: i32 = 1000;
const DEFAULT_ATTEMPTS: i64 = 50;
const DEFAULT_HEARTBEAT_TIMEOUT_S: i64 = 10;
/// Long poll of the in-process worker, so it notices when it has nothing left to run.
const WORKER_POLL: &str = "5S";

const STATUS_FILTER: &str = "ExecutionStatus='Running' OR ExecutionStatus='Paused'";

/// What the Go frontend counts to enforce the concurrent-job limit.
fn open_batch_query() -> String {
    format!(
        "{} = '{DIVISION}' AND ExecutionStatus = {}",
        sadefs::NAMESPACE_DIVISION,
        enums::WorkflowExecutionStatus::Running as i32
    )
}

/// The batch workflow's input (`temporal.server.api.batch.v1.BatchOperationInput`, without the
/// admin request this server never makes).
#[derive(Clone, PartialEq, Message)]
pub struct BatchOperationInput {
    #[prost(string, tag = "1")]
    pub namespace_id: String,
    #[prost(int64, tag = "2")]
    pub concurrency: i64,
    #[prost(int64, tag = "3")]
    pub attempts_on_retryable_error: i64,
    #[prost(message, optional, tag = "4")]
    pub activity_heartbeat_timeout: Option<prost_types::Duration>,
    #[prost(string, repeated, tag = "5")]
    pub non_retryable_errors: Vec<String>,
    #[prost(enumeration = "enums::BatchOperationType", tag = "6")]
    pub batch_type: i32,
    #[prost(message, optional, tag = "7")]
    pub request: Option<wsv1::StartBatchOperationRequest>,
}

/// The batch activity's progress (Go's `batcher.HeartBeatDetails`, JSON with Go field names).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct Hbd {
    #[serde(rename = "PageToken", with = "b64")]
    page_token: Option<Vec<u8>>,
    #[serde(rename = "CurrentPage")]
    current_page: i64,
    #[serde(rename = "TotalEstimate")]
    total_estimate: i64,
    #[serde(rename = "SuccessCount")]
    success_count: i64,
    #[serde(rename = "ErrorCount")]
    error_count: i64,
}

/// A `commonpb.Execution` as Go's encoding/json writes it.
#[derive(Serialize)]
struct ExecJson {
    #[serde(rename = "type", skip_serializing_if = "is_zero")]
    r#type: i32,
    #[serde(skip_serializing_if = "String::is_empty")]
    business_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    run_id: String,
}

fn is_zero(v: &i32) -> bool {
    *v == 0
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Stats {
    #[serde(rename = "NumSuccess")]
    num_success: i64,
    #[serde(rename = "NumFailure")]
    num_failure: i64,
}

/// Go's encoding/json for `[]byte`: base64, `null` when nil.
mod b64 {
    use serde::{Deserialize, Deserializer, Serializer};
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

    pub fn serialize<S: Serializer>(v: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
        match v {
            None => s.serialize_none(),
            Some(b) => s.serialize_str(&encode(b)),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
        let s: Option<String> = Option::deserialize(d)?;
        Ok(s.map(|s| decode(&s)))
    }

    pub fn encode(b: &[u8]) -> String {
        let mut out = String::new();
        for c in b.chunks(3) {
            let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
            for i in 0..4 {
                if i <= c.len() {
                    out.push(A[(n >> (18 - 6 * i) & 63) as usize] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    }

    pub fn decode(s: &str) -> Vec<u8> {
        let mut out = Vec::new();
        let (mut acc, mut bits) = (0u32, 0);
        for c in s.bytes() {
            let Some(v) = A.iter().position(|&a| a == c) else {
                continue;
            };
            acc = acc << 6 | v as u32;
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                out.push((acc >> bits) as u8);
            }
        }
        out
    }
}

/// SHA-1, for the Go batcher's name-based (v5) request ids.
fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in msg.chunks(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([chunk[4 * i], chunk[4 * i + 1], chunk[4 * i + 2], chunk[4 * i + 3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | (!b & d), 0x5A827999),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
            };
            let t = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = t;
        }
        for (x, y) in h.iter_mut().zip([a, b, c, d, e]) {
            *x = x.wrapping_add(y);
        }
    }
    let mut out = [0u8; 20];
    for (i, x) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&x.to_be_bytes());
    }
    out
}

/// Go's `deterministicRequestID`: a v5 UUID (nil namespace) of `jobID:part:part...`.
fn request_id(job_id: &str, parts: &[&str]) -> String {
    let mut key = job_id.to_string();
    for p in parts {
        key.push(':');
        key.push_str(p);
    }
    let mut input = vec![0u8; 16];
    input.extend_from_slice(key.as_bytes());
    let digest = sha1(&input);
    let mut b = [0u8; 16];
    b.copy_from_slice(&digest[..16]);
    uuid::Builder::from_sha1_bytes(b).into_uuid().to_string()
}

/// A `json/plain` payload; structs keep their field order, as Go's encoding/json does.
fn json_payload<T: Serialize + ?Sized>(v: &T) -> common::Payload {
    common::Payload {
        metadata: [("encoding".to_string(), b"json/plain".to_vec())].into(),
        data: serde_json::to_vec(v).unwrap_or_default(),
        ..Default::default()
    }
}

fn proto_payload(input: &BatchOperationInput) -> common::Payload {
    common::Payload {
        metadata: [
            ("encoding".to_string(), b"binary/protobuf".to_vec()),
            ("messageType".to_string(), INPUT_TYPE.as_bytes().to_vec()),
        ]
        .into(),
        data: input.encode_to_vec(),
        ..Default::default()
    }
}

fn decode_json<T: serde::de::DeserializeOwned>(p: Option<&common::Payload>) -> Option<T> {
    serde_json::from_slice(&p?.data).ok()
}

fn first_payload(p: &Option<common::Payloads>) -> Option<&common::Payload> {
    p.as_ref().and_then(|p| p.payloads.first())
}

/// Go's `%T` of the operation.
fn op_type_name(op: &Op) -> &'static str {
    match op {
        Op::TerminationOperation(_) => "*workflowservice.StartBatchOperationRequest_TerminationOperation",
        Op::SignalOperation(_) => "*workflowservice.StartBatchOperationRequest_SignalOperation",
        Op::CancellationOperation(_) => "*workflowservice.StartBatchOperationRequest_CancellationOperation",
        Op::DeletionOperation(_) => "*workflowservice.StartBatchOperationRequest_DeletionOperation",
        Op::ResetOperation(_) => "*workflowservice.StartBatchOperationRequest_ResetOperation",
        Op::UpdateWorkflowOptionsOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_UpdateWorkflowOptionsOperation"
        }
        Op::UnpauseActivitiesOperation(_) => "*workflowservice.StartBatchOperationRequest_UnpauseActivitiesOperation",
        Op::ResetActivitiesOperation(_) => "*workflowservice.StartBatchOperationRequest_ResetActivitiesOperation",
        Op::UpdateActivityOptionsOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_UpdateActivityOptionsOperation"
        }
        Op::CancelActivitiesOperation(_) => "*workflowservice.StartBatchOperationRequest_CancelActivitiesOperation",
        Op::TerminateActivitiesOperation(_) => {
            "*workflowservice.StartBatchOperationRequest_TerminateActivitiesOperation"
        }
        Op::DeleteActivitiesOperation(_) => "*workflowservice.StartBatchOperationRequest_DeleteActivitiesOperation",
    }
}

fn is_activity_op(op: &Op) -> bool {
    matches!(
        op,
        Op::TerminateActivitiesOperation(_) | Op::DeleteActivitiesOperation(_) | Op::CancelActivitiesOperation(_)
    )
}

/// Go's `%v` of an execution type.
fn execution_type_name(t: i32) -> String {
    match enums::ExecutionType::try_from(t) {
        Ok(enums::ExecutionType::Unspecified) => "Unspecified".into(),
        Ok(enums::ExecutionType::Workflow) => "Workflow".into(),
        Ok(enums::ExecutionType::Activity) => "Activity".into(),
        Ok(enums::ExecutionType::NexusOperation) => "NexusOperation".into(),
        Err(_) => t.to_string(),
    }
}

/// Go's `batcher.ValidateBatchOperation`.
fn validate(r: &wsv1::StartBatchOperationRequest) -> R<()> {
    #[allow(deprecated)]
    let selectors = [
        !r.visibility_query.is_empty(),
        !r.executions.is_empty(),
        !r.target_executions.is_empty(),
    ]
    .iter()
    .filter(|x| **x)
    .count();
    let Some(op) = &r.operation else {
        return Err(required_params());
    };
    if r.reason.is_empty() || r.namespace.is_empty() || selectors == 0 {
        return Err(required_params());
    }
    if r.job_id.is_empty() {
        return Err(invalid("JobId is not set on request."));
    }
    if selectors > 1 {
        return Err(invalid(
            "visibility query, executions, and target executions are mutually exclusive",
        ));
    }
    let expected = if is_activity_op(op) {
        enums::ExecutionType::Activity
    } else {
        enums::ExecutionType::Workflow
    } as i32;
    for (i, e) in r.target_executions.iter().enumerate() {
        if e.r#type != expected {
            return Err(invalid(format!(
                "target_executions[{i}] has type {}, but operation {} requires {}",
                execution_type_name(e.r#type),
                op_type_name(op),
                execution_type_name(expected)
            )));
        }
    }
    let either = || invalid("Either activity type must be set, or match all should be set to true");
    match op {
        Op::SignalOperation(s) if s.signal.is_empty() => Err(invalid("must provide signal name")),
        Op::UpdateWorkflowOptionsOperation(u) => {
            if u.workflow_execution_options.is_none() {
                return Err(invalid("must provide UpdateOptions"));
            }
            if u.update_mask.is_none() {
                return Err(invalid("must provide UpdateMask"));
            }
            Ok(())
        }
        Op::ResetOperation(reset) => {
            match &reset.options {
                Some(o) if o.target.is_none() => return Err(invalid("batch reset missing target")),
                Some(_) => {}
                None => {
                    let t = reset.reset_type;
                    if !(1..=2).contains(&t) {
                        let name = match t {
                            0 => "Unspecified".to_string(),
                            n => n.to_string(),
                        };
                        return Err(invalid(format!("unknown batch reset type {name}")));
                    }
                }
            }
            Ok(())
        }
        Op::UnpauseActivitiesOperation(u) => {
            use batch_pb::batch_operation_unpause_activities::Activity as A;
            match &u.activity {
                None => Err(invalid("activity filter must be set")),
                Some(A::Type(t)) if t.is_empty() => Err(either()),
                Some(A::MatchAll(false)) => Err(either()),
                _ => Ok(()),
            }
        }
        Op::ResetActivitiesOperation(u) => {
            use batch_pb::batch_operation_reset_activities::Activity as A;
            match &u.activity {
                None => Err(invalid("must provide ActivityType or MatchAll")),
                Some(A::Type(t)) if t.is_empty() => Err(either()),
                Some(A::MatchAll(false)) => Err(either()),
                _ => Ok(()),
            }
        }
        Op::UpdateActivityOptionsOperation(u) => {
            use batch_pb::batch_operation_update_activity_options::Activity as A;
            if u.activity_options.is_some() && u.restore_original {
                return Err(invalid("cannot set both activity options and restore original"));
            }
            if u.activity_options.is_none() && !u.restore_original {
                return Err(invalid(
                    "Either activity type must be set, or restore original should be set to true",
                ));
            }
            match &u.activity {
                Some(A::Type(t)) if t.is_empty() => Err(either()),
                Some(A::MatchAll(false)) => Err(either()),
                _ => Ok(()),
            }
        }
        _ => Ok(()),
    }
}

fn required_params() -> Status {
    invalid(
        "must provide required parameters: BatchType,Reason,Namespace, AND one of (Query OR Executions OR TargetExecutions)",
    )
}

/// The Go frontend only parses the query (`select * from dummy where <query>`) before starting
/// the job; the batch activity finds the other mistakes.
fn check_query_syntax(q: &str) -> R<()> {
    let sql = format!("select * from dummy where {q}");
    let res = std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(64 << 20)
            .spawn_scoped(scope, || super::vquery::parse::parse(&sql).map(|_| ()))
            .map_err(|e| Status::unavailable(format!("unable to parse the query: {e}")))?
            .join()
            .map_err(|_| Status::internal("parsing the query failed"))
    })?;
    res.map_err(|e| invalid(format!("invalid visibility query: {}", e.0)))
}

/// The memo spelling of an operation type (Go's `snakeCaseBatchType`).
fn memo_type(t: enums::BatchOperationType) -> &'static str {
    use enums::BatchOperationType as B;
    match t {
        B::Terminate | B::TerminateWorkflow => "terminate",
        B::Cancel | B::CancelWorkflow => "cancel",
        B::Signal | B::SignalWorkflow => "signal",
        B::Delete | B::DeleteWorkflow => "delete",
        B::Reset | B::ResetWorkflow => "reset",
        B::UpdateExecutionOptions | B::UpdateWorkflowExecutionOptions => "update_options",
        B::UnpauseActivity => "unpause_activities",
        B::UpdateActivityOptions => "update_activity_options",
        B::ResetActivity => "reset_activities",
        B::TerminateActivity => "terminate_activities",
        B::CancelActivity => "cancel_activities",
        B::DeleteActivity => "delete_activities",
        _ => "",
    }
}

/// Go's `batchOperationTypeFromString`.
fn type_from_memo(s: &str) -> enums::BatchOperationType {
    use enums::BatchOperationType as B;
    match s {
        "terminate" | "terminate_workflows" => B::TerminateWorkflow,
        "cancel" | "cancel_workflows" => B::CancelWorkflow,
        "signal" | "signal_workflows" => B::SignalWorkflow,
        "delete" | "delete_workflows" => B::DeleteWorkflow,
        "reset" | "reset_workflows" => B::ResetWorkflow,
        "update_options" | "update_workflow_options" => B::UpdateWorkflowExecutionOptions,
        "update_activity_options" => B::UpdateActivityOptions,
        "reset_activities" => B::ResetActivity,
        "unpause_activities" => B::UnpauseActivity,
        "terminate_activities" => B::TerminateActivity,
        "cancel_activities" => B::CancelActivity,
        "delete_activities" => B::DeleteActivity,
        _ => B::Unspecified,
    }
}

fn batch_state(status: i32) -> enums::BatchOperationState {
    use enums::WorkflowExecutionStatus as S;
    match S::try_from(status) {
        Ok(S::Running) => enums::BatchOperationState::Running,
        Ok(S::Completed) => enums::BatchOperationState::Completed,
        _ => enums::BatchOperationState::Failed,
    }
}

/// `StartBatchOperation`, as the Go frontend does it.
pub async fn start(svc: &Svc, r: wsv1::StartBatchOperationRequest) -> R<()> {
    use enums::BatchOperationType as B;
    if let Some(op) = &r.operation
        && is_activity_op(op)
    {
        // frontend.enableBatchOperationsForStandaloneActivities is off by default.
        return Err(invalid(format!(
            "The operation type {} is not supported for this namespace",
            op_type_name(op)
        )));
    }
    validate(&r)?;
    if !r.visibility_query.is_empty() {
        check_query_syntax(&r.visibility_query)?;
    }
    let open = svc
        .count_workflow_executions(Request::new(wsv1::CountWorkflowExecutionsRequest {
            namespace: r.namespace.clone(),
            query: open_batch_query(),
        }))
        .await?
        .into_inner()
        .count;
    if open >= MAX_CONCURRENT {
        return Err(status_with_detail(
            tonic::Code::ResourceExhausted,
            "Max concurrent batch operations is reached",
            "temporal.api.errordetails.v1.ResourceExhaustedFailure",
            &errordetails::ResourceExhaustedFailure {
                cause: enums::ResourceExhaustedCause::ConcurrentLimit as i32,
                scope: enums::ResourceExhaustedScope::Namespace as i32,
            },
        ));
    }
    let ns_id = svc.engine.lock().ns_id(&r.namespace)?;
    let op = r.operation.as_ref().expect("validated");
    let time_skipping = |o: Option<&workflow_pb::WorkflowExecutionOptions>| -> R<()> {
        if o.is_some_and(|o| o.time_skipping_config.is_some()) {
            return Err(Status::permission_denied(
                "workflow time skipping is not enabled for the namespace",
            ));
        }
        Ok(())
    };
    let mut selection_query = r.visibility_query.clone();
    let (batch_type, identity) = match op {
        Op::TerminationOperation(o) => (B::Terminate, o.identity.clone()),
        Op::SignalOperation(o) => (B::Signal, o.identity.clone()),
        Op::CancellationOperation(o) => (B::Cancel, o.identity.clone()),
        Op::DeletionOperation(o) => (B::Delete, o.identity.clone()),
        Op::ResetOperation(o) => {
            for post in &o.post_reset_operations {
                use workflow_pb::post_reset_operation::Variant;
                if let Some(Variant::UpdateWorkflowOptions(u)) = &post.variant {
                    time_skipping(u.workflow_execution_options.as_ref())?;
                }
            }
            (B::Reset, o.identity.clone())
        }
        Op::UpdateWorkflowOptionsOperation(o) => {
            time_skipping(o.workflow_execution_options.as_ref())?;
            (B::UpdateExecutionOptions, o.identity.clone())
        }
        Op::UnpauseActivitiesOperation(o) => {
            use batch_pb::batch_operation_unpause_activities::Activity as A;
            if let Some(A::Type(t)) = &o.activity
                && !r.visibility_query.is_empty()
            {
                // Narrowed to runs with a paused activity of that type (Go's
                // buildUnpauseActivityVisibilityQuery).
                selection_query = format!(
                    "{} = {} and ({})",
                    "TemporalPauseInfo",
                    super::vquery::convert::go_quote(&format!("property:activityType={t}")),
                    r.visibility_query
                );
            }
            (B::UnpauseActivity, o.identity.clone())
        }
        Op::ResetActivitiesOperation(o) => (B::ResetActivity, o.identity.clone()),
        Op::UpdateActivityOptionsOperation(o) => (B::UpdateActivityOptions, o.identity.clone()),
        other => {
            return Err(invalid(format!(
                "The operation type {} is not supported",
                op_type_name(other)
            )));
        }
    };
    match op {
        Op::UpdateWorkflowOptionsOperation(o) => check_mask(&o.update_mask)?,
        Op::UpdateActivityOptionsOperation(o) => check_mask(&o.update_mask)?,
        Op::ResetOperation(o) => {
            for post in &o.post_reset_operations {
                use workflow_pb::post_reset_operation::Variant;
                if let Some(Variant::UpdateWorkflowOptions(u)) = &post.variant {
                    check_mask(&u.update_mask)?;
                }
            }
        }
        _ => {}
    }
    let mut request = r.clone();
    request.visibility_query = selection_query;
    let input = BatchOperationInput {
        namespace_id: ns_id,
        batch_type: batch_type as i32,
        request: Some(request),
        ..Default::default()
    };

    let mut memo = common::Memo::default();
    memo.fields
        .insert(MEMO_TYPE.into(), json_payload(&Value::from(memo_type(batch_type))));
    memo.fields
        .insert(MEMO_REASON.into(), json_payload(&Value::from(r.reason.clone())));
    if !r.visibility_query.is_empty() {
        memo.fields.insert(
            MEMO_QUERY.into(),
            json_payload(&Value::from(r.visibility_query.clone())),
        );
    }
    let executions = executions_of(&r);
    if !executions.is_empty() {
        // Go's encoding/json of []*commonpb.Execution: the protobuf struct tags.
        let list: Vec<ExecJson> = executions
            .iter()
            .map(|e| ExecJson {
                r#type: e.r#type,
                business_id: e.business_id.clone(),
                run_id: e.run_id.clone(),
            })
            .collect();
        memo.fields.insert(MEMO_EXECUTIONS.into(), json_payload(&list));
    }
    let mut sa = common::SearchAttributes::default();
    let keyword = |s: &str| sadefs::encode_value(&Value::from(s), enums::IndexedValueType::Keyword);
    sa.indexed_fields.insert("BatcherUser".into(), keyword(&identity));
    sa.indexed_fields
        .insert(sadefs::NAMESPACE_DIVISION.into(), keyword(DIVISION));

    let start = wsv1::StartWorkflowExecutionRequest {
        namespace: r.namespace.clone(),
        workflow_id: r.job_id.clone(),
        workflow_type: Some(common::WorkflowType { name: WF_TYPE.into() }),
        task_queue: Some(taskqueue::TaskQueue {
            name: TASK_QUEUE.into(),
            kind: enums::TaskQueueKind::Normal as i32,
            ..Default::default()
        }),
        input: Some(common::Payloads {
            payloads: vec![proto_payload(&input)],
        }),
        identity,
        request_id: uuid::Uuid::new_v4().to_string(),
        workflow_id_conflict_policy: enums::WorkflowIdConflictPolicy::Fail as i32,
        workflow_id_reuse_policy: enums::WorkflowIdReusePolicy::RejectDuplicate as i32,
        memo: Some(memo),
        priority: Some(common::Priority::default()),
        ..Default::default()
    };
    // Started like the Go frontend does, straight on the history service: the namespace state
    // and the system search attributes are not checked again.
    svc.engine.op(|i| {
        let (rid, _) = i.start_workflow(start).map_err(|e| finished_job_error(e, &r.job_id))?;
        let key = (r.namespace.clone(), rid);
        let mut ex = i.take(&key)?;
        if let Some(history::history_event::Attributes::WorkflowExecutionStartedEventAttributes(a)) =
            ex.events.first_mut().and_then(|e| e.attributes.as_mut())
        {
            a.search_attributes = Some(sa.clone());
        }
        ex.s.search_attributes = Some(sa);
        i.put(ex);
        Ok(())
    })?;
    ensure_worker(&svc.engine, &r.namespace);
    Ok(())
}

/// The history service's wording when the job id belongs to a finished run (reuse policy
/// REJECT_DUPLICATE).
fn finished_job_error(e: Status, job_id: &str) -> Status {
    if e.code() != tonic::Code::AlreadyExists || !e.message().starts_with("Workflow execution already finished") {
        return e;
    }
    let detail = RpcStatus::decode(e.details())
        .ok()
        .and_then(|st| st.details.into_iter().next())
        .and_then(|a| errordetails::WorkflowExecutionAlreadyStartedFailure::decode(a.value.as_slice()).ok())
        .unwrap_or_default();
    already_started(
        &format!(
            "Workflow execution already finished. WorkflowId: {job_id}, RunId: {}. Workflow Id reuse policy: reject duplicate workflow Id.",
            detail.run_id
        ),
        &detail.start_request_id,
        &detail.run_id,
    )
}

/// Go protojson refuses to write a FieldMask path that wouldn't read back the same
/// (`strs.JSONSnakeCase(strs.JSONCamelCase(p)) != p`), so the Go frontend fails with an internal
/// error when it encodes such a request as the batch workflow's input.
fn check_mask(mask: &Option<prost_types::FieldMask>) -> R<()> {
    let camel = |s: &str| {
        let mut out = String::new();
        let mut was_underscore = false;
        for c in s.chars() {
            if c != '_' {
                out.push(if was_underscore && c.is_ascii_lowercase() {
                    c.to_ascii_uppercase()
                } else {
                    c
                });
            }
            was_underscore = c == '_';
        }
        out
    };
    let snake = |s: &str| {
        let mut out = String::new();
        for c in s.chars() {
            if c.is_ascii_uppercase() {
                out.push('_');
                out.push(c.to_ascii_lowercase());
            } else {
                out.push(c);
            }
        }
        out
    };
    for p in mask.iter().flat_map(|m| m.paths.iter()) {
        if snake(&camel(p)) != *p {
            return Err(Status::unknown(format!(
                "google.protobuf.FieldMask.paths contains irreversible value {p:?}"
            )));
        }
    }
    Ok(())
}

/// The explicit target executions of a request (Go's `batchOperationExecutionsFromRequest`).
fn executions_of(r: &wsv1::StartBatchOperationRequest) -> Vec<common::Execution> {
    if !r.target_executions.is_empty() {
        return r.target_executions.clone();
    }
    let t = if r.operation.as_ref().is_some_and(is_activity_op) {
        enums::ExecutionType::Activity
    } else {
        enums::ExecutionType::Workflow
    } as i32;
    #[allow(deprecated)]
    r.executions
        .iter()
        .map(|e| common::Execution {
            r#type: t,
            business_id: e.workflow_id.clone(),
            run_id: e.run_id.clone(),
        })
        .collect()
}

/// Go's `describeBatchJob`: the job id must name a batch workflow run.
async fn describe_job(svc: &Svc, ns: &str, job_id: &str) -> R<wsv1::DescribeWorkflowExecutionResponse> {
    let resp = svc
        .describe_workflow_execution(Request::new(wsv1::DescribeWorkflowExecutionRequest {
            namespace: ns.into(),
            execution: Some(common::WorkflowExecution {
                workflow_id: job_id.into(),
                run_id: String::new(),
            }),
        }))
        .await?
        .into_inner();
    let not_batch = || invalid("JobId does not refer to a batch operation.");
    let info = resp.workflow_execution_info.as_ref().ok_or_else(not_batch)?;
    let wtype = info.r#type.as_ref().map(|t| t.name.as_str()).unwrap_or_default();
    if wtype != WF_TYPE && wtype != WF_TYPE_LEGACY {
        return Err(not_batch());
    }
    let tq = resp
        .execution_config
        .as_ref()
        .and_then(|c| c.task_queue.as_ref())
        .map(|t| t.name.as_str())
        .unwrap_or_default();
    if tq != TASK_QUEUE {
        return Err(not_batch());
    }
    let division: String = info
        .search_attributes
        .as_ref()
        .and_then(|s| decode_json(s.indexed_fields.get(sadefs::NAMESPACE_DIVISION)))
        .unwrap_or_default();
    if division != DIVISION && division != ADMIN_DIVISION {
        return Err(not_batch());
    }
    Ok(resp)
}

/// `StopBatchOperation`: terminates the job's run.
pub async fn stop(svc: &Svc, r: wsv1::StopBatchOperationRequest) -> R<()> {
    if r.job_id.is_empty() {
        return Err(invalid("JobId is not set on request."));
    }
    if r.namespace.is_empty() {
        return Err(invalid("Namespace is not set on request."));
    }
    if r.reason.is_empty() {
        return Err(invalid("Reason is not set on request."));
    }
    let job = describe_job(svc, &r.namespace, &r.job_id).await?;
    svc.terminate_workflow_execution(Request::new(wsv1::TerminateWorkflowExecutionRequest {
        namespace: r.namespace.clone(),
        workflow_execution: job.workflow_execution_info.and_then(|i| i.execution),
        reason: r.reason,
        identity: r.identity,
        ..Default::default()
    }))
    .await?;
    Ok(())
}

/// `DescribeBatchOperation`.
pub async fn describe(svc: &Svc, r: wsv1::DescribeBatchOperationRequest) -> R<wsv1::DescribeBatchOperationResponse> {
    if r.job_id.is_empty() {
        return Err(invalid("JobId is not set on request."));
    }
    if r.namespace.is_empty() {
        return Err(invalid("Namespace is not set on request."));
    }
    let resp = describe_job(svc, &r.namespace, &r.job_id).await?;
    let info = resp.workflow_execution_info.clone().unwrap_or_default();
    let memo = info.memo.clone().unwrap_or_default().fields;
    let sa = info.search_attributes.clone().unwrap_or_default().indexed_fields;
    let mut out = wsv1::DescribeBatchOperationResponse {
        operation_type: memo
            .get(MEMO_TYPE)
            .and_then(|p| decode_json::<String>(Some(p)))
            .map(|s| type_from_memo(&s) as i32)
            .unwrap_or(0),
        job_id: info
            .execution
            .as_ref()
            .map(|e| e.workflow_id.clone())
            .unwrap_or_default(),
        state: batch_state(info.status) as i32,
        start_time: info.start_time,
        close_time: info.close_time,
        identity: decode_json(sa.get("BatcherUser")).unwrap_or_default(),
        reason: decode_json(memo.get(MEMO_REASON)).unwrap_or_default(),
        query: decode_json(memo.get(MEMO_QUERY)).unwrap_or_default(),
        executions: decode_json::<Vec<Value>>(memo.get(MEMO_EXECUTIONS))
            .unwrap_or_default()
            .into_iter()
            .map(|v| common::Execution {
                r#type: v["type"].as_i64().unwrap_or(0) as i32,
                business_id: v["business_id"].as_str().unwrap_or_default().into(),
                run_id: v["run_id"].as_str().unwrap_or_default().into(),
            })
            .collect(),
        ..Default::default()
    };
    if info.status == enums::WorkflowExecutionStatus::Completed as i32 {
        let Some(stats) = decode_json::<Stats>(memo.get(MEMO_STATS)) else {
            return Err(Status::internal("batch operation stats are not present in the memo"));
        };
        out.total_operation_count = stats.num_success + stats.num_failure;
        out.failure_operation_count = stats.num_failure;
        out.complete_operation_count = stats.num_success;
    } else {
        let hbd: Hbd = match resp.pending_activities.first() {
            Some(act) => decode_json(first_payload(&act.heartbeat_details)).unwrap_or_default(),
            // A stopped or canceled job: the last progress its activity heartbeated.
            None if info.status != enums::WorkflowExecutionStatus::Running as i32 => {
                let rid = info.execution.as_ref().map(|e| e.run_id.as_str()).unwrap_or_default();
                let saved = svc.engine.lock().store.batch_progress(&r.namespace, rid).ok().flatten();
                saved.and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default()
            }
            None => Hbd::default(),
        };
        out.total_operation_count = hbd.total_estimate;
        out.complete_operation_count = hbd.success_count;
        out.failure_operation_count = hbd.error_count;
    }
    Ok(out)
}

/// `ListBatchOperations`: the namespace's batch runs, newest first.
pub async fn list(svc: &Svc, r: wsv1::ListBatchOperationsRequest) -> R<wsv1::ListBatchOperationsResponse> {
    if r.namespace.is_empty() {
        return Err(invalid("Namespace is not set on request."));
    }
    let page_size = if r.page_size <= 0 || r.page_size > MAX_PAGE_SIZE {
        MAX_PAGE_SIZE
    } else {
        r.page_size
    };
    let resp = svc
        .list_workflow_executions(Request::new(wsv1::ListWorkflowExecutionsRequest {
            namespace: r.namespace,
            page_size,
            next_page_token: r.next_page_token,
            query: format!("{} = '{DIVISION}'", sadefs::NAMESPACE_DIVISION),
        }))
        .await?
        .into_inner();
    Ok(wsv1::ListBatchOperationsResponse {
        operation_info: resp
            .executions
            .into_iter()
            .map(|e| batch_pb::BatchOperationInfo {
                job_id: e.execution.as_ref().map(|x| x.workflow_id.clone()).unwrap_or_default(),
                state: batch_state(e.status) as i32,
                start_time: e.start_time,
                close_time: e.close_time,
                operation_type: e
                    .memo
                    .as_ref()
                    .and_then(|m| decode_json::<String>(m.fields.get(MEMO_TYPE)))
                    .map(|s| type_from_memo(&s) as i32)
                    .unwrap_or(0),
            })
            .collect(),
        next_page_token: resp.next_page_token,
    })
}

// ---------------- the in-process batch worker ----------------

/// Namespaces with a running batch worker, per engine.
static WORKERS: LazyLock<Mutex<HashSet<(usize, String)>>> = LazyLock::new(Default::default);

fn engine_id(engine: &Arc<Engine>) -> usize {
    Arc::as_ptr(engine) as usize
}

fn is_batch_run(s: &crate::state::ExecState) -> bool {
    (s.workflow_type == WF_TYPE || s.workflow_type == WF_TYPE_LEGACY) && s.task_queue == TASK_QUEUE
}

fn has_open_batch(engine: &Engine, ns: &str) -> bool {
    engine
        .lock()
        .execs
        .values()
        .any(|ex| ex.s.namespace == ns && ex.s.is_open() && is_batch_run(&ex.s))
}

/// Start the namespace's batch worker if it isn't running.
pub fn ensure_worker(engine: &Arc<Engine>, ns: &str) {
    let mut w = WORKERS.lock().unwrap_or_else(|e| e.into_inner());
    if w.insert((engine_id(engine), ns.to_string())) {
        tokio::spawn(worker(Arc::clone(engine), ns.to_string()));
    }
}

/// At start-up: workers for namespaces whose batch jobs were running.
pub fn resume(engine: &Arc<Engine>) {
    let namespaces: HashSet<String> = engine
        .lock()
        .execs
        .values()
        .filter(|ex| ex.s.is_open() && is_batch_run(&ex.s))
        .map(|ex| ex.s.namespace.clone())
        .collect();
    for ns in namespaces {
        ensure_worker(engine, &ns);
    }
}

fn with_timeout<T>(m: T) -> Request<T> {
    let mut r = Request::new(m);
    r.metadata_mut()
        .insert("grpc-timeout", WORKER_POLL.parse().expect("valid"));
    r
}

fn worker_queue() -> Option<taskqueue::TaskQueue> {
    Some(taskqueue::TaskQueue {
        name: TASK_QUEUE.into(),
        kind: enums::TaskQueueKind::Normal as i32,
        ..Default::default()
    })
}

/// The worker: polls the namespace's batch task queue for workflow and activity tasks until the
/// namespace has no open batch job left.
async fn worker(engine: Arc<Engine>, ns: String) {
    let svc = Arc::new(Svc {
        engine: Arc::clone(&engine),
    });
    let identity = format!("{IDENTITY}@{ns}");
    loop {
        let wft = svc.poll_workflow_task_queue(with_timeout(wsv1::PollWorkflowTaskQueueRequest {
            namespace: ns.clone(),
            task_queue: worker_queue(),
            identity: identity.clone(),
            ..Default::default()
        }));
        let act = svc.poll_activity_task_queue(with_timeout(wsv1::PollActivityTaskQueueRequest {
            namespace: ns.clone(),
            task_queue: worker_queue(),
            identity: identity.clone(),
            ..Default::default()
        }));
        let mut idle = false;
        let mut failed = false;
        tokio::select! {
            t = wft => match t {
                Ok(t) if !t.get_ref().task_token.is_empty() => {
                    run_workflow_task(&svc, &ns, &identity, t.into_inner()).await
                }
                Ok(_) => idle = true,
                Err(_) => failed = true,
            },
            t = act => match t {
                Ok(t) if !t.get_ref().task_token.is_empty() => {
                    tokio::spawn(run_activity(Arc::clone(&svc), ns.clone(), identity.clone(), t.into_inner()));
                }
                Ok(_) => idle = true,
                Err(_) => failed = true,
            },
        }
        if failed {
            tokio::time::sleep(StdDuration::from_secs(1)).await;
        }
        if idle || failed {
            let mut w = WORKERS.lock().unwrap_or_else(|e| e.into_inner());
            if !has_open_batch(&engine, &ns) {
                w.remove(&(engine_id(&engine), ns));
                return;
            }
        }
    }
}

fn secs(s: i64) -> Option<prost_types::Duration> {
    Some(prost_types::Duration { seconds: s, nanos: 0 })
}

fn command(attrs: command::command::Attributes) -> command::Command {
    use command::command::Attributes as C;
    use enums::CommandType as T;
    let t = match &attrs {
        C::ScheduleActivityTaskCommandAttributes(_) => T::ScheduleActivityTask,
        C::ModifyWorkflowPropertiesCommandAttributes(_) => T::ModifyWorkflowProperties,
        C::CompleteWorkflowExecutionCommandAttributes(_) => T::CompleteWorkflowExecution,
        C::RequestCancelActivityTaskCommandAttributes(_) => T::RequestCancelActivityTask,
        C::CancelWorkflowExecutionCommandAttributes(_) => T::CancelWorkflowExecution,
        _ => T::FailWorkflowExecution,
    };
    command::Command {
        command_type: t as i32,
        attributes: Some(attrs),
        ..Default::default()
    }
}

/// The batch workflow (Go's `BatchWorkflowProtobuf`), decided from its history: run the batch
/// activity once, then record its stats in the memo and complete with its result.
fn decide(t: &wsv1::PollWorkflowTaskQueueResponse) -> Vec<command::Command> {
    use command::command::Attributes as C;
    use history::history_event::Attributes as A;
    let events = t.history.as_ref().map(|h| h.events.as_slice()).unwrap_or_default();
    let mut input = None;
    let mut scheduled = false;
    let mut scheduled_id = 0;
    for e in events {
        match &e.attributes {
            Some(A::WorkflowExecutionStartedEventAttributes(a)) => {
                input = first_payload(&a.input).and_then(|p| BatchOperationInput::decode(p.data.as_slice()).ok());
            }
            Some(A::ActivityTaskScheduledEventAttributes(_)) => {
                scheduled = true;
                scheduled_id = e.event_id;
            }
            Some(A::WorkflowExecutionCancelRequestedEventAttributes(_)) => {
                // The workflow's context is canceled: the SDK cancels the activity without
                // waiting for it and the workflow ends canceled.
                let mut cmds = vec![];
                if scheduled {
                    cmds.push(command(C::RequestCancelActivityTaskCommandAttributes(
                        command::RequestCancelActivityTaskCommandAttributes {
                            scheduled_event_id: scheduled_id,
                        },
                    )));
                }
                cmds.push(command(C::CancelWorkflowExecutionCommandAttributes(
                    command::CancelWorkflowExecutionCommandAttributes::default(),
                )));
                return cmds;
            }
            Some(A::ActivityTaskCompletedEventAttributes(a)) => {
                let hbd: Hbd = decode_json(first_payload(&a.result)).unwrap_or_default();
                let stats = Stats {
                    num_success: hbd.success_count,
                    num_failure: hbd.error_count,
                };
                return vec![
                    command(C::ModifyWorkflowPropertiesCommandAttributes(
                        command::ModifyWorkflowPropertiesCommandAttributes {
                            upserted_memo: Some(common::Memo {
                                fields: [(MEMO_STATS.to_string(), json_payload(&stats))].into(),
                            }),
                        },
                    )),
                    command(C::CompleteWorkflowExecutionCommandAttributes(
                        command::CompleteWorkflowExecutionCommandAttributes {
                            result: a.result.clone(),
                        },
                    )),
                ];
            }
            Some(A::ActivityTaskFailedEventAttributes(a)) => return vec![fail_workflow(a.failure.clone(), e)],
            Some(A::ActivityTaskTimedOutEventAttributes(a)) => return vec![fail_workflow(a.failure.clone(), e)],
            _ => {}
        }
    }
    if scheduled {
        return vec![];
    }
    let Some(mut input) = input else {
        return vec![command(C::FailWorkflowExecutionCommandAttributes(
            command::FailWorkflowExecutionCommandAttributes {
                failure: Some(app_failure("batchParams is nil", "", false)),
            },
        ))];
    };
    // Go's setDefaultParams.
    if input.attempts_on_retryable_error < 1 {
        input.attempts_on_retryable_error = DEFAULT_ATTEMPTS;
    }
    if dur_ms(&input.activity_heartbeat_timeout) <= 0 {
        input.activity_heartbeat_timeout = secs(DEFAULT_HEARTBEAT_TIMEOUT_S);
    }
    vec![command(C::ScheduleActivityTaskCommandAttributes(
        command::ScheduleActivityTaskCommandAttributes {
            activity_id: (t.started_event_id + 2).to_string(),
            activity_type: Some(common::ActivityType {
                name: ACTIVITY_TYPE.into(),
            }),
            task_queue: worker_queue(),
            header: Some(common::Header::default()),
            heartbeat_timeout: input.activity_heartbeat_timeout,
            input: Some(common::Payloads {
                payloads: vec![proto_payload(&input)],
            }),
            schedule_to_start_timeout: secs(300),
            start_to_close_timeout: secs(20 * 365 * 24 * 3600),
            retry_policy: Some(common::RetryPolicy {
                initial_interval: secs(10),
                backoff_coefficient: 1.7,
                maximum_interval: secs(300),
                ..Default::default()
            }),
            use_workflow_build_id: true,
            ..Default::default()
        },
    ))]
}

/// The workflow fails with the activity's error, as an SDK workflow returning it does.
fn fail_workflow(cause: Option<failure::Failure>, e: &history::HistoryEvent) -> command::Command {
    use history::history_event::Attributes as A;
    let (scheduled, started, retry) = match &e.attributes {
        Some(A::ActivityTaskFailedEventAttributes(a)) => (a.scheduled_event_id, a.started_event_id, a.retry_state),
        Some(A::ActivityTaskTimedOutEventAttributes(a)) => (a.scheduled_event_id, a.started_event_id, a.retry_state),
        _ => (0, 0, 0),
    };
    command(command::command::Attributes::FailWorkflowExecutionCommandAttributes(
        command::FailWorkflowExecutionCommandAttributes {
            failure: Some(failure::Failure {
                message: "activity error".into(),
                source: "GoSDK".into(),
                cause: cause.map(Box::new),
                failure_info: Some(failure::failure::FailureInfo::ActivityFailureInfo(
                    failure::ActivityFailureInfo {
                        scheduled_event_id: scheduled,
                        started_event_id: started,
                        identity: IDENTITY.into(),
                        activity_type: Some(common::ActivityType {
                            name: ACTIVITY_TYPE.into(),
                        }),
                        activity_id: (scheduled).to_string(),
                        retry_state: retry,
                    },
                )),
                ..Default::default()
            }),
        },
    ))
}

fn app_failure(msg: &str, kind: &str, non_retryable: bool) -> failure::Failure {
    failure::Failure {
        message: msg.into(),
        source: "GoSDK".into(),
        failure_info: Some(failure::failure::FailureInfo::ApplicationFailureInfo(
            failure::ApplicationFailureInfo {
                r#type: kind.into(),
                non_retryable,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

async fn run_workflow_task(svc: &Svc, ns: &str, identity: &str, t: wsv1::PollWorkflowTaskQueueResponse) {
    if let Some(_q) = &t.query {
        // A query-only task: the batch workflow has no queries.
        let _ = svc
            .respond_query_task_completed(Request::new(wsv1::RespondQueryTaskCompletedRequest {
                task_token: t.task_token.clone(),
                completed_type: enums::QueryResultType::Failed as i32,
                error_message: "unknown queryType".into(),
                namespace: ns.into(),
                ..Default::default()
            }))
            .await;
        return;
    }
    let query_results = t
        .queries
        .keys()
        .map(|id| {
            (
                id.clone(),
                query_pb::WorkflowQueryResult {
                    result_type: enums::QueryResultType::Failed as i32,
                    error_message: "unknown queryType".into(),
                    ..Default::default()
                },
            )
        })
        .collect();
    let commands = decide(&t);
    let _ = svc
        .respond_workflow_task_completed(Request::new(wsv1::RespondWorkflowTaskCompletedRequest {
            namespace: ns.into(),
            task_token: t.task_token,
            commands,
            identity: identity.into(),
            query_results,
            ..Default::default()
        }))
        .await;
}

/// How long one target may take (Go's `defaultTaskTimeout`): a rate-limit wait longer than
/// this fails at once, as Go's limiter does under the task's deadline.
const TASK_TIMEOUT_S: f64 = 30.0;

/// A token bucket like Go's default outgoing rate limiter (golang.org/x/time/rate, burst =
/// rate): each wait reserves a token, possibly in the future; a reservation further away than
/// the task timeout is refused without taking a token.
struct Limiter {
    rate: f64,
    burst: f64,
    state: Mutex<(f64, Instant)>,
}

impl Limiter {
    fn new(rate: f64) -> Self {
        let burst = rate.floor().max(1.0);
        Limiter {
            rate,
            burst,
            state: Mutex::new((burst, Instant::now())),
        }
    }

    /// The delay before the reserved token, or None when it would be past the task timeout.
    fn reserve(&self) -> Option<f64> {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let tokens = (s.0 + now.duration_since(s.1).as_secs_f64() * self.rate).min(self.burst);
        s.0 = tokens;
        s.1 = now;
        let delay = if tokens >= 1.0 { 0.0 } else { (1.0 - tokens) / self.rate };
        if !delay.is_finite() || delay > TASK_TIMEOUT_S {
            return None;
        }
        s.0 -= 1.0;
        Some(delay)
    }

    async fn wait(&self) -> Result<(), OpErr> {
        let delay = self
            .reserve()
            .ok_or_else(|| own("rate: Wait(n=1) would exceed context deadline"))?;
        if delay > 0.0 {
            tokio::time::sleep(StdDuration::from_secs_f64(delay)).await;
        }
        Ok(())
    }
}

/// Why one target failed.
enum OpErr {
    /// An error from the operation's API call.
    Api(Status),
    /// An error the batcher makes itself (retryable unless `non_retryable`).
    Own { msg: String, non_retryable: bool },
}

impl OpErr {
    fn text(&self) -> &str {
        match self {
            OpErr::Api(s) => s.message(),
            OpErr::Own { msg, .. } => msg,
        }
    }
    fn retryable(&self, input: &BatchOperationInput) -> bool {
        let non_retryable = match self {
            OpErr::Api(s) => s.code() == tonic::Code::InvalidArgument,
            OpErr::Own { non_retryable, .. } => *non_retryable,
        };
        !non_retryable && !input.non_retryable_errors.iter().any(|e| e == self.text())
    }
}

fn own(msg: impl Into<String>) -> OpErr {
    OpErr::Own {
        msg: msg.into(),
        non_retryable: false,
    }
}

struct Job {
    svc: Arc<Svc>,
    ns: String,
    input: BatchOperationInput,
    req: wsv1::StartBatchOperationRequest,
    limiter: Limiter,
    /// The job's run (namespace, run id), to stop as soon as it closes.
    run: (String, String),
    stopped: AtomicBool,
}

impl Job {
    fn running(&self) -> bool {
        if self.stopped.load(Ordering::Relaxed) {
            return false;
        }
        let open = self
            .svc
            .engine
            .lock()
            .execs
            .get(&self.run)
            .is_some_and(|ex| ex.s.is_open());
        if !open {
            self.stopped.store(true, Ordering::Relaxed);
        }
        open
    }

    /// One target, retried in place like Go's processTaskWithRetries. True on success.
    async fn process(&self, exec: common::WorkflowExecution) -> Option<bool> {
        let mut attempts = 1;
        loop {
            if !self.running() {
                return None;
            }
            let err = match self.limiter.wait().await {
                Err(e) => e,
                Ok(()) => {
                    if !self.running() {
                        return None;
                    }
                    match self.apply(exec.clone()).await {
                        Ok(()) => return Some(true),
                        Err(OpErr::Api(s)) if s.code() == tonic::Code::NotFound => return Some(true),
                        Err(e) => e,
                    }
                }
            };
            if err.retryable(&self.input) && attempts <= self.input.attempts_on_retryable_error {
                attempts += 1;
                continue;
            }
            return Some(false);
        }
    }

    /// The operation on one run, through the public API handlers like the Go batcher.
    async fn apply(&self, exec: common::WorkflowExecution) -> Result<(), OpErr> {
        let svc = &self.svc;
        let ns = self.ns.clone();
        let req = &self.req;
        let job = req.job_id.as_str();
        let (wid, rid) = (exec.workflow_id.clone(), exec.run_id.clone());
        let api = |r: Result<(), Status>| r.map_err(OpErr::Api);
        match req.operation.as_ref().expect("validated") {
            Op::TerminationOperation(o) => api(svc
                .terminate_workflow_execution(Request::new(wsv1::TerminateWorkflowExecutionRequest {
                    namespace: ns,
                    workflow_execution: Some(exec),
                    reason: req.reason.clone(),
                    details: o.details.clone(),
                    identity: o.identity.clone(),
                    ..Default::default()
                }))
                .await
                .map(|_| ())),
            Op::CancellationOperation(o) => api(svc
                .request_cancel_workflow_execution(Request::new(wsv1::RequestCancelWorkflowExecutionRequest {
                    namespace: ns,
                    workflow_execution: Some(exec),
                    identity: o.identity.clone(),
                    reason: req.reason.clone(),
                    request_id: request_id(job, &["cancel", &wid, &rid]),
                    ..Default::default()
                }))
                .await
                .map(|_| ())),
            Op::SignalOperation(o) => api(svc
                .signal_workflow_execution(Request::new(wsv1::SignalWorkflowExecutionRequest {
                    namespace: ns,
                    workflow_execution: Some(exec),
                    signal_name: o.signal.clone(),
                    input: o.input.clone(),
                    header: o.header.clone(),
                    identity: o.identity.clone(),
                    request_id: request_id(job, &["signal", &wid, &rid, &o.signal]),
                    ..Default::default()
                }))
                .await
                .map(|_| ())),
            Op::DeletionOperation(_) => api(svc
                .delete_workflow_execution(Request::new(wsv1::DeleteWorkflowExecutionRequest {
                    namespace: ns,
                    workflow_execution: Some(exec),
                }))
                .await
                .map(|_| ())),
            Op::ResetOperation(o) => self.reset(o, exec).await,
            Op::UpdateWorkflowOptionsOperation(o) => api(svc
                .update_workflow_execution_options(Request::new(wsv1::UpdateWorkflowExecutionOptionsRequest {
                    namespace: ns,
                    workflow_execution: Some(exec),
                    workflow_execution_options: o.workflow_execution_options.clone(),
                    update_mask: o.update_mask.clone(),
                    identity: o.identity.clone(),
                }))
                .await
                .map(|_| ())),
            Op::UnpauseActivitiesOperation(o) => {
                use batch_pb::batch_operation_unpause_activities::Activity as A;
                let ty = match &o.activity {
                    Some(A::Type(t)) => Some(t.clone()),
                    _ => None,
                };
                // No activity is ever paused on this server: unpausing finds nothing to do.
                self.pending_activities(&exec, ty.as_deref()).map(|_| ())
            }
            Op::ResetActivitiesOperation(o) => {
                use batch_pb::batch_operation_reset_activities::Activity as A;
                let ty = match &o.activity {
                    Some(A::Type(t)) => Some(t.clone()),
                    _ => None,
                };
                self.pending_activities(&exec, ty.as_deref()).map(|_| ())
            }
            Op::UpdateActivityOptionsOperation(o) => {
                use batch_pb::batch_operation_update_activity_options::Activity as A;
                if o.update_mask.is_some() && o.restore_original {
                    return Err(OpErr::Api(invalid("Both UpdateMask and RestoreOriginal are provided")));
                }
                let ty = match &o.activity {
                    Some(A::Type(t)) => Some(t.clone()),
                    _ => None,
                };
                self.pending_activities(&exec, ty.as_deref()).map(|_| ())
            }
            other => Err(own(format!("unknown batch type: {}", op_type_name(other)))),
        }
    }

    /// The pending activities an activity operation acts on, with the history service's errors
    /// when the run is closed or has none.
    fn pending_activities(&self, exec: &common::WorkflowExecution, ty: Option<&str>) -> Result<usize, OpErr> {
        if exec.workflow_id.is_empty() {
            return Err(OpErr::Api(invalid("WorkflowId is not set on request.")));
        }
        let mut g = self.svc.engine.lock();
        let key = g
            .resolve(&self.ns, &exec.workflow_id, &exec.run_id)
            .map_err(OpErr::Api)?;
        // The current run may be closed, and closed runs aren't kept in memory.
        if !g.ensure_loaded(&key).map_err(OpErr::Api)? {
            return Err(OpErr::Api(wf_not_found(&exec.workflow_id, &exec.run_id)));
        }
        let ex = &g.execs[&key];
        if !ex.s.is_open() {
            return Err(OpErr::Api(wf_completed_error()));
        }
        let n =
            ex.s.activities
                .values()
                .filter(|a| {
                    ty.is_none_or(|t| {
                        a.attrs
                            .as_ref()
                            .and_then(|x| x.activity_type.as_ref())
                            .is_some_and(|x| x.name == t)
                    })
                })
                .count();
        if n == 0 {
            return Err(OpErr::Api(not_found(
                "Can't find pending activity with such ID. Invalid activityID or activity already completed",
            )));
        }
        Ok(n)
    }

    async fn reset(&self, o: &batch_pb::BatchOperationReset, mut exec: common::WorkflowExecution) -> Result<(), OpErr> {
        let (event_id, reapply, exclude) = match &o.options {
            Some(opts) => {
                use common::reset_options::Target;
                let id = match &opts.target {
                    Some(Target::FirstWorkflowTask(_)) => self.first_wft(&exec).await?,
                    Some(Target::LastWorkflowTask(_)) => self.last_wft(&exec).await?,
                    Some(Target::WorkflowTaskId(id)) => *id,
                    Some(Target::BuildId(b)) => self.reset_point(&mut exec, b, opts.current_run_only).await?,
                    None => {
                        return Err(OpErr::Api(invalid("provided reset target (<nil>) is not supported.")));
                    }
                };
                #[allow(deprecated)]
                (id, opts.reset_reapply_type, opts.reset_reapply_exclude_types.clone())
            }
            None => {
                #[allow(deprecated)]
                let id = match enums::ResetType::try_from(o.reset_type) {
                    Ok(enums::ResetType::FirstWorkflowTask) => self.first_wft(&exec).await?,
                    Ok(enums::ResetType::LastWorkflowTask) => self.last_wft(&exec).await?,
                    _ => {
                        return Err(OpErr::Api(invalid(format!(
                            "provided reset type ({}) is not supported.",
                            o.reset_type
                        ))));
                    }
                };
                #[allow(deprecated)]
                (id, o.reset_reapply_type, vec![])
            }
        };
        let rid = request_id(&self.req.job_id, &["reset", &exec.workflow_id, &exec.run_id]);
        self.svc
            .reset_workflow_execution(Request::new(wsv1::ResetWorkflowExecutionRequest {
                namespace: self.ns.clone(),
                workflow_execution: Some(exec),
                reason: self.req.reason.clone(),
                request_id: rid,
                workflow_task_finish_event_id: event_id,
                reset_reapply_type: reapply,
                reset_reapply_exclude_types: exclude,
                post_reset_operations: o.post_reset_operations.clone(),
                identity: o.identity.clone(),
            }))
            .await
            .map(|_| ())
            .map_err(OpErr::Api)
    }

    async fn first_wft(&self, exec: &common::WorkflowExecution) -> Result<i64, OpErr> {
        use enums::EventType as E;
        let mut token = vec![];
        let mut id = 0;
        loop {
            let resp = self
                .svc
                .get_workflow_execution_history(Request::new(wsv1::GetWorkflowExecutionHistoryRequest {
                    namespace: self.ns.clone(),
                    execution: Some(exec.clone()),
                    maximum_page_size: 1000,
                    next_page_token: token,
                    ..Default::default()
                }))
                .await
                .map_err(|_| own("GetWorkflowExecutionHistory failed"))?
                .into_inner();
            for e in resp.history.map(|h| h.events).unwrap_or_default() {
                if e.event_type == E::WorkflowTaskCompleted as i32 {
                    return Ok(e.event_id);
                }
                if e.event_type == E::WorkflowTaskScheduled as i32 && id == 0 {
                    id = e.event_id + 1;
                }
            }
            if resp.next_page_token.is_empty() {
                break;
            }
            token = resp.next_page_token;
        }
        no_task(id)
    }

    async fn last_wft(&self, exec: &common::WorkflowExecution) -> Result<i64, OpErr> {
        use enums::EventType as E;
        let mut token = vec![];
        let mut id = 0;
        loop {
            let resp = self
                .svc
                .get_workflow_execution_history_reverse(Request::new(wsv1::GetWorkflowExecutionHistoryReverseRequest {
                    namespace: self.ns.clone(),
                    execution: Some(exec.clone()),
                    maximum_page_size: 1000,
                    next_page_token: token,
                }))
                .await
                .map_err(|_| own("failed to get workflow execution history"))?
                .into_inner();
            for e in resp.history.map(|h| h.events).unwrap_or_default() {
                if e.event_type == E::WorkflowTaskCompleted as i32 {
                    return Ok(e.event_id);
                }
                if e.event_type == E::WorkflowTaskScheduled as i32 {
                    id = e.event_id + 1;
                }
            }
            if resp.next_page_token.is_empty() {
                break;
            }
            token = resp.next_page_token;
        }
        no_task(id)
    }

    async fn reset_point(
        &self,
        exec: &mut common::WorkflowExecution,
        build_id: &str,
        current_run_only: bool,
    ) -> Result<i64, OpErr> {
        let resp = self
            .svc
            .describe_workflow_execution(Request::new(wsv1::DescribeWorkflowExecutionRequest {
                namespace: self.ns.clone(),
                execution: Some(exec.clone()),
            }))
            .await
            .map_err(OpErr::Api)?
            .into_inner();
        let points = resp
            .workflow_execution_info
            .and_then(|i| i.auto_reset_points)
            .map(|p| p.points)
            .unwrap_or_default();
        for p in points {
            if p.build_id == build_id {
                if !p.resettable {
                    return Err(own(format!("Reset point for {build_id} is not resettable")));
                }
                if p.expire_time.is_some_and(|t| ts_ms(&t) < now_ms()) {
                    return Err(own(format!("Reset point for {build_id} is expired")));
                }
                if exec.run_id != p.run_id && current_run_only {
                    return Err(own(format!(
                        "Reset point for {build_id} points to previous run and CurrentRunOnly is set"
                    )));
                }
                exec.run_id = p.run_id;
                return Ok(p.first_workflow_task_completed_id);
            }
        }
        Err(own(format!("Can't find reset point for {build_id}")))
    }
}

fn ts_ms(t: &prost_types::Timestamp) -> i64 {
    t.seconds * 1000 + (t.nanos / 1_000_000) as i64
}

fn no_task(id: i64) -> Result<i64, OpErr> {
    if id == 0 {
        return Err(OpErr::Own {
            msg: "unable to find any scheduled or completed task".into(),
            non_retryable: true,
        });
    }
    Ok(id)
}

/// Go's `adjustQueryBatchTypeEnum`: operations on running runs only look at running runs.
fn adjusted_query(q: &str, t: i32) -> String {
    use enums::BatchOperationType as B;
    if q.is_empty() {
        return String::new();
    }
    match B::try_from(t).unwrap_or(B::Unspecified) {
        B::Delete | B::DeleteWorkflow | B::Reset | B::ResetWorkflow | B::Unspecified | B::DeleteActivity => {
            q.to_string()
        }
        _ => format!("({q}) AND ({STATUS_FILTER})"),
    }
}

/// How the batch activity ended.
enum ActEnd {
    Done(Hbd),
    Failed(Box<failure::Failure>),
    Stopped,
}

/// The batch activity (Go's `BatchActivityWithProtobuf`).
async fn run_activity(svc: Arc<Svc>, ns: String, identity: String, t: wsv1::PollActivityTaskQueueResponse) {
    let token = t.task_token.clone();
    let end = activity_body(Arc::clone(&svc), ns.clone(), &t).await;
    match end {
        ActEnd::Done(hbd) => {
            let _ = svc
                .respond_activity_task_completed(Request::new(wsv1::RespondActivityTaskCompletedRequest {
                    namespace: ns,
                    task_token: token,
                    result: Some(common::Payloads {
                        payloads: vec![json_payload(&hbd)],
                    }),
                    identity,
                    ..Default::default()
                }))
                .await;
        }
        ActEnd::Failed(f) => {
            let f = *f;
            let _ = svc
                .respond_activity_task_failed(Request::new(wsv1::RespondActivityTaskFailedRequest {
                    namespace: ns,
                    task_token: token,
                    failure: Some(f),
                    identity,
                    ..Default::default()
                }))
                .await;
        }
        ActEnd::Stopped => {}
    }
}

async fn activity_body(svc: Arc<Svc>, ns: String, t: &wsv1::PollActivityTaskQueueResponse) -> ActEnd {
    let Some(input) = first_payload(&t.input).and_then(|p| BatchOperationInput::decode(p.data.as_slice()).ok()) else {
        return ActEnd::Failed(Box::new(app_failure(
            "unable to decode the batch operation input",
            "",
            true,
        )));
    };
    let Some(req) = input.request.clone() else {
        return ActEnd::Failed(Box::new(app_failure("namespace mismatch", "NamespaceMismatch", true)));
    };
    let ns_id = svc.engine.lock().ns_id(&ns).unwrap_or_default();
    if input.namespace_id != ns_id || req.namespace != ns {
        return ActEnd::Failed(Box::new(app_failure("namespace mismatch", "NamespaceMismatch", true)));
    }
    let run = (
        ns.clone(),
        t.workflow_execution
            .as_ref()
            .map(|e| e.run_id.clone())
            .unwrap_or_default(),
    );
    let mut hbd: Hbd = decode_json(first_payload(&t.heartbeat_details)).unwrap_or_default();
    let start_over = first_payload(&t.heartbeat_details).is_none();
    tracing::info!(start_over, attempt = t.attempt, "DEBUG batch activity");
    let query = adjusted_query(&req.visibility_query, input.batch_type);
    #[allow(deprecated)]
    let explicit: Vec<common::WorkflowExecution> = if !req.target_executions.is_empty() {
        req.target_executions
            .iter()
            .map(|e| common::WorkflowExecution {
                workflow_id: e.business_id.clone(),
                run_id: e.run_id.clone(),
            })
            .collect()
    } else {
        req.executions.clone()
    };
    if start_over {
        hbd = Hbd {
            total_estimate: explicit.len() as i64,
            ..Default::default()
        };
        if !query.is_empty() {
            match svc
                .count_workflow_executions(Request::new(wsv1::CountWorkflowExecutionsRequest {
                    namespace: ns.clone(),
                    query: query.clone(),
                }))
                .await
            {
                Ok(c) => hbd.total_estimate = c.into_inner().count,
                Err(e) => return ActEnd::Failed(Box::new(api_failure(&e))),
            }
        }
    }
    let rps = if req.max_operations_per_second > 0.0 {
        (req.max_operations_per_second as f64).min(BATCHER_RPS)
    } else {
        BATCHER_RPS
    };
    let concurrency = if input.concurrency > 0 {
        input.concurrency
    } else {
        BATCHER_CONCURRENCY
    } as usize;
    let job = Arc::new(Job {
        svc: Arc::clone(&svc),
        ns: ns.clone(),
        input: input.clone(),
        req: req.clone(),
        limiter: Limiter::new(rps),
        run,
        stopped: AtomicBool::new(false),
    });

    // Heartbeats: progress for DescribeBatchOperation, and the way to learn the job was stopped.
    let shared = Arc::new(Mutex::new(hbd.clone()));
    let hb_timeout_ms = dur_ms(&input.activity_heartbeat_timeout).max(0);
    let hb_timeout_ms = if hb_timeout_ms == 0 {
        DEFAULT_HEARTBEAT_TIMEOUT_S * 1000
    } else {
        hb_timeout_ms
    };
    let heartbeat = {
        let (job, shared, token) = (Arc::clone(&job), Arc::clone(&shared), t.task_token.clone());
        tokio::spawn(async move {
            // First after a quarter of the heartbeat timeout, then as often as the Go SDK sends
            // them (80% of the timeout).
            let mut wait = hb_timeout_ms / 4;
            loop {
                tokio::time::sleep(StdDuration::from_millis(wait as u64)).await;
                let details = shared.lock().unwrap_or_else(|e| e.into_inner()).clone();
                let r = job
                    .svc
                    .record_activity_task_heartbeat(Request::new(wsv1::RecordActivityTaskHeartbeatRequest {
                        task_token: token.clone(),
                        details: Some(common::Payloads {
                            payloads: vec![json_payload(&details)],
                        }),
                        namespace: job.ns.clone(),
                        ..Default::default()
                    }))
                    .await;
                if r.is_ok() {
                    let data = serde_json::to_vec(&details).unwrap_or_default();
                    let g = job.svc.engine.lock();
                    if let Err(e) = g.store.save_batch_progress(&job.run.0, &job.run.1, &data) {
                        tracing::error!("saving batch progress failed: {e:#}");
                    }
                }
                if r.as_ref().map_or(true, |r| r.get_ref().cancel_requested) {
                    job.stopped.store(true, Ordering::Relaxed);
                    return;
                }
                wait = (hb_timeout_ms * 4 / 5).max(hb_timeout_ms / 4);
            }
        })
    };

    let result = process_pages(&job, &query, explicit, &mut hbd, &shared, concurrency).await;
    heartbeat.abort();
    match result {
        Ok(true) => ActEnd::Done(hbd),
        Ok(false) => ActEnd::Stopped,
        Err(e) => ActEnd::Failed(Box::new(api_failure(&e))),
    }
}

/// The failure of the batch activity for an API error: invalid arguments end the job, other
/// errors are retried.
fn api_failure(e: &Status) -> failure::Failure {
    if e.code() == tonic::Code::InvalidArgument {
        app_failure(e.message(), "InvalidArgument", true)
    } else {
        app_failure(e.message(), "", false)
    }
}

/// Every page of targets: run the operation on each (`concurrency` at a time) and record the
/// counts as each page completes. Ok(false) when the job was stopped.
async fn process_pages(
    job: &Arc<Job>,
    query: &str,
    explicit: Vec<common::WorkflowExecution>,
    hbd: &mut Hbd,
    shared: &Arc<Mutex<Hbd>>,
    concurrency: usize,
) -> Result<bool, Status> {
    let mut page_no = hbd.current_page;
    let mut page: Vec<common::WorkflowExecution>;
    let mut next: Option<Vec<u8>>;
    if !explicit.is_empty() {
        page = explicit;
        next = hbd.page_token.clone();
    } else if query.is_empty() {
        page = vec![];
        next = Some(vec![]);
    } else {
        (page, next) = fetch(job, query, hbd.page_token.clone().unwrap_or_default()).await?;
    }
    loop {
        let sem = Arc::new(tokio::sync::Semaphore::new(concurrency.max(1)));
        let mut set = tokio::task::JoinSet::new();
        for exec in std::mem::take(&mut page) {
            let permit = Arc::clone(&sem).acquire_owned().await.expect("open");
            if !job.running() {
                return Ok(false);
            }
            let job = Arc::clone(job);
            set.spawn(async move {
                let r = job.process(exec).await;
                drop(permit);
                r
            });
        }
        let (mut ok, mut failed) = (0, 0);
        let mut any = false;
        while let Some(r) = set.join_next().await {
            any = true;
            match r {
                Ok(Some(true)) => ok += 1,
                Ok(Some(false)) => failed += 1,
                Ok(None) => return Ok(false),
                // A target whose task panicked counts as failed rather than stalling the job.
                Err(e) => {
                    tracing::error!("batch target task failed: {e}");
                    failed += 1;
                }
            }
        }
        if any {
            hbd.success_count += ok;
            hbd.error_count += failed;
            hbd.current_page = page_no + 1;
            hbd.page_token = next.clone();
            *shared.lock().unwrap_or_else(|e| e.into_inner()) = hbd.clone();
        }
        match next.as_ref() {
            // Without a query (explicit executions) there are no more pages, as in Go's fetchPage.
            Some(t) if !t.is_empty() && !query.is_empty() => {
                let token = t.clone();
                page_no += 1;
                (page, next) = fetch(job, query, token).await?;
            }
            _ => return Ok(true),
        }
    }
}

async fn fetch(
    job: &Job,
    query: &str,
    token: Vec<u8>,
) -> Result<(Vec<common::WorkflowExecution>, Option<Vec<u8>>), Status> {
    let resp = job
        .svc
        .list_workflow_executions(Request::new(wsv1::ListWorkflowExecutionsRequest {
            namespace: job.ns.clone(),
            page_size: PAGE_SIZE,
            next_page_token: token,
            query: query.into(),
        }))
        .await?
        .into_inner();
    let next = (!resp.next_page_token.is_empty()).then_some(resp.next_page_token);
    Ok((resp.executions.into_iter().filter_map(|e| e.execution).collect(), next))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_ids_are_go_v5_uuids() {
        // uuid.NewSHA1(uuid.Nil, []byte("")) in Go.
        assert_eq!(request_id("", &[]), "e129f27c-5103-5c5c-844b-cdf0a15e160d");
        assert_eq!(sha1(b"abc")[..4], [0xa9, 0x99, 0x3e, 0x36]);
    }

    #[test]
    fn heartbeat_details_use_go_json() {
        let h = Hbd {
            page_token: None,
            current_page: 1,
            total_estimate: 3,
            success_count: 3,
            error_count: 0,
        };
        assert_eq!(
            serde_json::to_string(&h).unwrap(),
            r#"{"PageToken":null,"CurrentPage":1,"TotalEstimate":3,"SuccessCount":3,"ErrorCount":0}"#
        );
        assert_eq!(b64::encode(b"hello"), "aGVsbG8=");
        assert_eq!(b64::decode("aGVsbG8="), b"hello");
    }

    #[test]
    fn waits_past_the_task_timeout_are_refused() {
        for rate in [0.01, 1e-30, f64::MIN_POSITIVE] {
            let l = Limiter::new(rate);
            assert_eq!(l.reserve(), Some(0.0), "the burst token");
            assert_eq!(l.reserve(), None, "the next one is too far away");
            assert_eq!(l.reserve(), None, "a refusal takes no token");
        }
        let l = Limiter::new(0.1);
        assert_eq!(l.reserve(), Some(0.0));
        assert!(l.reserve().is_some_and(|d| (d - 10.0).abs() < 0.01));
        assert!(
            l.reserve().is_some_and(|d| (d - 20.0).abs() < 0.01),
            "reservations queue up"
        );
        assert!(
            l.reserve().is_some_and(|d| d <= TASK_TIMEOUT_S),
            "just within the timeout"
        );
        assert_eq!(l.reserve(), None);
    }

    #[test]
    fn queries_on_running_runs_filter_status() {
        assert_eq!(
            adjusted_query("WorkflowType='T'", enums::BatchOperationType::Terminate as i32),
            "(WorkflowType='T') AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')"
        );
        assert_eq!(adjusted_query("x", enums::BatchOperationType::Delete as i32), "x");
    }
}

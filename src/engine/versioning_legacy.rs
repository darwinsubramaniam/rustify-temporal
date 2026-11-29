//! The deprecated worker-versioning operations, answered as the Go server answers them with those
//! features at their production defaults (off): build-id compatibility (V1,
//! frontend.workerVersioningDataAPIs), versioning rules (V2, frontend.workerVersioningRuleAPIs)
//! and the pre-release Deployment API (system.enableDeployments), which the Go frontend no longer
//! serves at all.
//!
//! The Go namespace interceptor runs first (name length, then empty, missing and deleted
//! namespaces); the handler's feature check comes before any validation of the request.

use tonic::Status;

use super::Engine;
use super::matching::MAX_ID_LENGTH;
use crate::util::{R, invalid};

/// Which deprecated feature an operation belongs to.
#[derive(Clone, Copy)]
pub enum Legacy {
    /// Version-set based (GetWorkerBuildIdCompatibility, UpdateWorkerBuildIdCompatibility).
    BuildIdCompatibility,
    /// Rules based (Get/UpdateWorkerVersioningRules, and GetWorkerTaskReachability, which Go
    /// gates on the V1 flag but answers with the V2 error).
    Rules,
    /// The pre-release Deployment API (Describe/List/GetCurrent/SetCurrent Deployment,
    /// GetDeploymentReachability).
    Deployments,
}

/// The Go server's namespace interceptor: the name's length (limit.maxIDLength) before the lookup.
fn check_ns(engine: &Engine, ns: &str) -> R<()> {
    if ns.len() > MAX_ID_LENGTH {
        return Err(invalid("Namespace length exceeds limit."));
    }
    engine.lock().check_matching_ns(ns)
}

/// The Go answer (always an error) for a deprecated worker-versioning operation on namespace `ns`.
pub fn refuse(engine: &Engine, ns: &str, op: Legacy) -> Status {
    if let Err(e) = check_ns(engine, ns) {
        return e;
    }
    match op {
        Legacy::BuildIdCompatibility => Status::permission_denied(
            "Worker versioning v0.1 (Version Set-based, deprecated) is disabled on this namespace.",
        ),
        Legacy::Rules => {
            Status::permission_denied("Worker versioning v0.2 (Rules-based, deprecated) is disabled on this namespace.")
        }
        Legacy::Deployments => {
            Status::unimplemented("Deployments are deprecated and no longer supported, use Worker Deployments instead")
        }
    }
}

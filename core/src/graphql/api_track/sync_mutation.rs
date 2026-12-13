use std::sync::Arc;

use async_graphql::{Context, InputObject, Object, Result, SimpleObject};

use crate::graphql::context::require_user_id;
use crate::graphql::directives::RequireAuth;
use crate::graphql::types::StartSyncResult;

use super::sync_service::SyncStates;

#[derive(Clone, Debug, Default, InputObject)]
pub struct StartSyncInput {
    pub client_mutation_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct StartSyncPayload {
    pub client_mutation_id: Option<String>,
    pub result: StartSyncResult,
}

#[derive(Default)]
pub struct SyncMutationRoot;

#[Object]
impl SyncMutationRoot {
    #[graphql(
        name = "startSync",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn start_sync(
        &self,
        ctx: &Context<'_>,
        input: StartSyncInput,
    ) -> Result<StartSyncPayload> {
        ::std::future::ready(()).await;
        let user_id = require_user_id(ctx)?;
        let service = ctx.data::<Arc<SyncStates>>()?;
        let result = service.start_sync_async(user_id).await;
        Ok(StartSyncPayload {
            client_mutation_id: input.client_mutation_id,
            result,
        })
    }
}

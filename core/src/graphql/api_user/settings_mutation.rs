use std::collections::BTreeMap;
use std::sync::Arc;

use async_graphql::{Context, Error, InputObject, Object, Result, SimpleObject};
use serde_json::Value;

use crate::config::ServerConfig;
use crate::graphql::auth::UserPermission;
use crate::graphql::context::{db_connection, gql_user, require_user_id};
use crate::graphql::directives::RequireAuth;
use crate::source::SourceRegistry;
use crate::user::settings;

use super::settings_types::{
    PartialSettingsTypeInput, SettingsType, load_settings, partial_settings_to_map,
};

#[derive(Clone, Debug, InputObject)]
pub struct SetSettingsInput {
    pub client_mutation_id: Option<String>,
    pub settings: PartialSettingsTypeInput,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct SetSettingsPayload {
    pub client_mutation_id: Option<String>,
    pub settings: Box<SettingsType>,
}

#[derive(Clone, Debug, Default, InputObject)]
pub struct ResetSettingsInput {
    pub client_mutation_id: Option<String>,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct ResetSettingsPayload {
    pub client_mutation_id: Option<String>,
    pub settings: Box<SettingsType>,
}

#[derive(Default)]
pub struct SettingsMutationRoot;

#[Object]
impl SettingsMutationRoot {
    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn set_settings(
        &self,
        ctx: &Context<'_>,
        input: SetSettingsInput,
    ) -> Result<SetSettingsPayload> {
        let SetSettingsInput {
            client_mutation_id,
            settings,
        } = input;
        let values = partial_settings_to_map(&settings);
        drop(settings);
        Box::pin(set_settings_impl(ctx, client_mutation_id, values)).await
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn reset_settings(
        &self,
        ctx: &Context<'_>,
        input: ResetSettingsInput,
    ) -> Result<ResetSettingsPayload> {
        Box::pin(reset_settings_impl(ctx, input.client_mutation_id)).await
    }
}

async fn set_settings_impl(
    ctx: &Context<'_>,
    client_mutation_id: Option<String>,
    values: BTreeMap<String, Value>,
) -> Result<SetSettingsPayload> {
    let user_id = require_user_id(ctx)?;
    let user = gql_user(ctx)?;
    let conn = db_connection(ctx).await?;
    settings::apply_moved_settings_to_user(&conn, i64::from(user_id), &values)
        .await
        .map_err(|err| Error::new(err.to_string()))?;
    if user
        .require_permissions(&[UserPermission::ManageSettings])
        .is_err()
    {
        let masked = load_settings(&conn, None, user_id).await;
        return Ok(SetSettingsPayload {
            client_mutation_id,
            settings: Box::new(masked),
        });
    }
    let validation_errors = settings::settings_validate_values(&values, Some(true));
    if !validation_errors.is_empty() {
        return Err(Error::new(format!(
            "Validation errors: {}",
            validation_errors.join("; ")
        )));
    }
    let config = ctx.data::<Arc<ServerConfig>>()?;
    let sources = ctx.data_opt::<Arc<SourceRegistry>>().map(Arc::as_ref);
    settings::with_host_refresh(config, sources, || {
        settings::settings_update_all(config, &values);
    });
    let updated = load_settings(&conn, Some(config.as_ref()), user_id).await;
    Ok(SetSettingsPayload {
        client_mutation_id,
        settings: Box::new(updated),
    })
}

async fn reset_settings_impl(
    ctx: &Context<'_>,
    client_mutation_id: Option<String>,
) -> Result<ResetSettingsPayload> {
    let user_id = require_user_id(ctx)?;
    let user = gql_user(ctx)?;
    let conn = db_connection(ctx).await?;
    settings::reset_moved_user_settings(&conn, i64::from(user_id))
        .await
        .map_err(|err| Error::new(err.to_string()))?;
    if user
        .require_permissions(&[UserPermission::ManageSettings])
        .is_err()
    {
        let masked = load_settings(&conn, None, user_id).await;
        return Ok(ResetSettingsPayload {
            client_mutation_id,
            settings: Box::new(masked),
        });
    }
    let config = ctx.data::<Arc<ServerConfig>>()?;
    let sources = ctx.data_opt::<Arc<SourceRegistry>>().map(Arc::as_ref);
    settings::with_host_refresh(config, sources, || config.reset()).map_err(Error::new)?;
    let reset = load_settings(&conn, Some(config.as_ref()), user_id).await;
    Ok(ResetSettingsPayload {
        client_mutation_id,
        settings: Box::new(reset),
    })
}

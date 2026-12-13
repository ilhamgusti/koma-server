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
        let mut validation_errors = settings::settings_validate_values(&values, Some(true));
        validation_errors.extend(settings::validate_values(&values, Some(true)));
        if !validation_errors.is_empty() {
            return Err(Error::new(format!(
                "Validation errors: {}",
                validation_errors.join("; ")
            )));
        }
        Ok(SetSettingsPayload {
            client_mutation_id,
            settings: Box::pin(change_settings(ctx, Some(&values))).await?,
        })
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn reset_settings(
        &self,
        ctx: &Context<'_>,
        input: ResetSettingsInput,
    ) -> Result<ResetSettingsPayload> {
        Ok(ResetSettingsPayload {
            client_mutation_id: input.client_mutation_id,
            settings: Box::pin(change_settings(ctx, None)).await?,
        })
    }
}

async fn change_settings(
    ctx: &Context<'_>,
    values: Option<&BTreeMap<String, Value>>,
) -> Result<Box<SettingsType>> {
    let user_id = require_user_id(ctx)?;
    let user = gql_user(ctx)?;
    let conn = db_connection(ctx).await?;
    let config = if user
        .require_permissions(&[UserPermission::ManageSettings])
        .is_ok()
    {
        Some(ctx.data::<Arc<ServerConfig>>()?.as_ref())
    } else {
        None
    };
    let sources = ctx.data_opt::<Arc<SourceRegistry>>().map(Arc::as_ref);
    crate::db::in_scope(&conn, async |conn| {
        if let Some(values) = values {
            settings::apply_moved_settings_to_user(conn, i64::from(user_id), values).await?;
        } else {
            settings::reset_moved_user_settings(conn, i64::from(user_id)).await?;
        }
        if let Some(config) = config {
            settings::with_host_refresh(config, sources, || match values {
                Some(values) => settings::settings_update_all(config, values),
                None => config.reset(),
            })
            .map_err(|err| crate::user::Error::InvalidValue(err.to_string()))?;
        }
        Ok::<_, crate::user::Error>(())
    })
    .await
    .map_err(|err| Error::new(err.to_string()))?;
    Ok(Box::new(load_settings(&conn, config, user_id).await))
}

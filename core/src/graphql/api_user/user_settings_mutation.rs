use async_graphql::{Context, Error, InputObject, Object, Result, SimpleObject};

use crate::graphql::context::{db_connection, require_user_id};
use crate::graphql::directives::RequireAuth;
use crate::user::settings;

use super::settings_types::{
    PartialUserSettingsTypeInput, UserSettingsType, load_user_settings,
    partial_user_settings_to_map,
};

#[derive(Clone, Debug, InputObject)]
pub struct SetUserSettingsInput {
    pub client_mutation_id: Option<String>,
    pub user_settings: PartialUserSettingsTypeInput,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct SetUserSettingsPayload {
    pub client_mutation_id: Option<String>,
    pub user_settings: UserSettingsType,
}

#[derive(Clone, Debug, Default, InputObject)]
pub struct ResetUserSettingsInput {
    pub client_mutation_id: Option<String>,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct ResetUserSettingsPayload {
    pub client_mutation_id: Option<String>,
    pub user_settings: UserSettingsType,
}

#[derive(Default)]
pub struct UserSettingsMutationRoot;

#[Object]
impl UserSettingsMutationRoot {
    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn set_user_settings(
        &self,
        ctx: &Context<'_>,
        input: SetUserSettingsInput,
    ) -> Result<SetUserSettingsPayload> {
        let user_id = require_user_id(ctx)?;
        let conn = db_connection(ctx).await?;
        let values = partial_user_settings_to_map(&input.user_settings);
        let validation_errors = settings::validate_values(&values, Some(true));
        if !validation_errors.is_empty() {
            return Err(Error::new(format!(
                "Validation errors: {}",
                validation_errors.join("; ")
            )));
        }
        for (name, value) in &values {
            if let Some(setting) = settings::get(name) {
                settings::set(&conn, i64::from(user_id), setting, value)
                    .await
                    .map_err(|err| Error::new(err.to_string()))?;
            }
        }
        if let Some(sync) = ctx.data_opt::<std::sync::Arc<crate::syncyomi::SyncRuntime>>() {
            sync.notify_user_settings_changed(user_id);
        }
        let user_settings = load_user_settings(&conn, user_id).await;
        Ok(SetUserSettingsPayload {
            client_mutation_id: input.client_mutation_id,
            user_settings,
        })
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn reset_user_settings(
        &self,
        ctx: &Context<'_>,
        input: ResetUserSettingsInput,
    ) -> Result<ResetUserSettingsPayload> {
        let user_id = require_user_id(ctx)?;
        let conn = db_connection(ctx).await?;
        settings::reset_all(&conn, i64::from(user_id))
            .await
            .map_err(|err| Error::new(err.to_string()))?;
        if let Some(sync) = ctx.data_opt::<std::sync::Arc<crate::syncyomi::SyncRuntime>>() {
            sync.notify_user_settings_changed(user_id);
        }
        let user_settings = load_user_settings(&conn, user_id).await;
        Ok(ResetUserSettingsPayload {
            client_mutation_id: input.client_mutation_id,
            user_settings,
        })
    }
}

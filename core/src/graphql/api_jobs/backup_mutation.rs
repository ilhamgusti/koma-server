use std::sync::Arc;

use async_graphql::{Context, Error, InputObject, Object, Result, SimpleObject};
use uuid::Uuid;

use crate::backup::{Backup, BackupFlags, BackupImporter, SyncRestoreMode, export::export_bytes};
use crate::config::ServerConfig;
use crate::graphql::auth::UserPermission;
use crate::graphql::context::{db_connection, gql_user, require_user_id};
use crate::graphql::directives::RequireAuth;
use crate::graphql::http::TemporaryFileStorage;
use crate::graphql::types::backup_types::{BackupRestoreStatus, PartialBackupFlags};
use crate::graphql::upload::Upload;
use crate::track::Trackers;

#[derive(Default)]
pub struct BackupMutation;

#[derive(Clone, Debug, InputObject)]
pub struct RestoreBackupInput {
    pub client_mutation_id: Option<String>,
    pub backup: Upload,
    pub flags: Option<PartialBackupFlags>,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct RestoreBackupPayload {
    pub client_mutation_id: Option<String>,
    pub id: String,
    pub status: Option<BackupRestoreStatus>,
}

#[derive(Clone, Debug, Default, InputObject)]
pub struct CreateBackupInput {
    pub client_mutation_id: Option<String>,
    pub flags: Option<PartialBackupFlags>,
    #[graphql(deprecation = "Will get removed, replace with flags")]
    pub include_chapters: Option<bool>,
    #[graphql(deprecation = "Will get removed, replace with flags")]
    pub include_categories: Option<bool>,
    #[graphql(deprecation = "Will get removed, replace with flags")]
    pub include_tracking: Option<bool>,
    #[graphql(deprecation = "Will get removed, replace with flags")]
    pub include_history: Option<bool>,
    #[graphql(deprecation = "Will get removed, replace with flags")]
    pub include_client_data: Option<bool>,
    #[graphql(deprecation = "Will get removed, replace with flags")]
    pub include_server_settings: Option<bool>,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct CreateBackupPayload {
    pub client_mutation_id: Option<String>,
    pub url: String,
}

fn flags_from_partial(partial: Option<&PartialBackupFlags>) -> BackupFlags {
    let default = BackupFlags::default();
    let Some(flags) = partial else {
        return default;
    };
    BackupFlags {
        include_manga: flags.include_manga.unwrap_or(default.include_manga),
        include_categories: flags
            .include_categories
            .unwrap_or(default.include_categories),
        include_chapters: flags.include_chapters.unwrap_or(default.include_chapters),
        include_tracking: flags.include_tracking.unwrap_or(default.include_tracking),
        include_history: flags.include_history.unwrap_or(default.include_history),
        include_client_data: flags
            .include_client_data
            .unwrap_or(default.include_client_data),
        include_server_settings: flags
            .include_server_settings
            .unwrap_or(default.include_server_settings),
        include_user_settings: flags
            .include_user_settings
            .unwrap_or(default.include_user_settings),
    }
}

#[Object]
impl BackupMutation {
    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn restore_backup(
        &self,
        ctx: &Context<'_>,
        input: RestoreBackupInput,
    ) -> Result<RestoreBackupPayload> {
        let user_id = require_user_id(ctx)?;
        let conn = db_connection(ctx).await?;
        let importer = Arc::clone(ctx.data::<Arc<BackupImporter>>()?);
        let upload_value = input
            .backup
            .value(ctx)
            .map_err(|err| Error::new(err.to_string()))?;
        let bytes = upload_value.content;
        let flags = flags_from_partial(input.flags.as_ref());
        let restore_id = Uuid::new_v4().to_string();
        let tracker_manager = ctx.data_opt::<Arc<Trackers>>().cloned();
        let config = ctx.data_opt::<Arc<ServerConfig>>().cloned();
        let status = importer
            .start_restore_bytes(
                conn,
                user_id,
                restore_id.clone(),
                bytes,
                flags,
                SyncRestoreMode::None,
                tracker_manager,
                config,
            )
            .await
            .as_ref()
            .map(BackupRestoreStatus::from);
        Ok(RestoreBackupPayload {
            client_mutation_id: input.client_mutation_id,
            id: restore_id,
            status,
        })
    }

    #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
    async fn create_backup(
        &self,
        ctx: &Context<'_>,
        input: Option<CreateBackupInput>,
    ) -> Result<CreateBackupPayload> {
        let user = gql_user(ctx)?;
        let user_id = user.require_user()?;
        let conn = db_connection(ctx).await?;
        let storage = ctx.data::<Arc<TemporaryFileStorage>>()?;

        let default = BackupFlags::default();
        let backup_flags = match input.as_ref() {
            Some(inp) if inp.flags.is_some() => flags_from_partial(inp.flags.as_ref()),
            Some(inp) => BackupFlags {
                include_manga: default.include_manga,
                include_categories: inp.include_categories.unwrap_or(default.include_categories),
                include_chapters: inp.include_chapters.unwrap_or(default.include_chapters),
                include_tracking: inp.include_tracking.unwrap_or(default.include_tracking),
                include_history: inp.include_history.unwrap_or(default.include_history),
                include_client_data: inp
                    .include_client_data
                    .unwrap_or(default.include_client_data),
                include_server_settings: inp
                    .include_server_settings
                    .unwrap_or(default.include_server_settings),
                include_user_settings: default.include_user_settings,
            },
            None => default,
        };

        let mut effective_flags = backup_flags;
        if user
            .require_permissions(&[UserPermission::ManageSettings])
            .is_err()
        {
            effective_flags.include_server_settings = false;
        }

        let bytes = export_bytes(
            &conn,
            user_id,
            effective_flags,
            ctx.data_opt::<Arc<ServerConfig>>().map(Arc::as_ref),
        )
        .await
        .map_err(|err| Error::new(err.to_string()))?;
        let filename = Backup::filename("");
        let token = storage
            .save_file(&filename, &bytes)
            .map_err(|err| Error::new(err.to_string()))?;

        Ok(CreateBackupPayload {
            client_mutation_id: input.and_then(|inp| inp.client_mutation_id),
            url: format!("/api/graphql/files/backup/{token}"),
        })
    }
}

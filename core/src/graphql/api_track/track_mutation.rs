use std::sync::Arc;

use async_graphql::{Context, Error, InputObject, Object, Result, SimpleObject};

use crate::graphql::context::{db_connection, require_user_id};
use crate::graphql::directives::RequireAuth;
use crate::graphql::long_as_string::LongString;
use crate::graphql::types::{TrackRecordType, TrackerType};
use crate::track::manager::Trackers;

use super::track_ops::{
    UpdateTrackParams, bind, bind_track_record, fetch_track_record_by_id,
    fetch_track_record_by_manga_tracker, fetch_track_records_by_manga, refresh, track_chapter,
    tracker_to_type, unbind, update,
};

#[derive(Clone, Debug, InputObject)]
pub struct LoginTrackerOAuthInput {
    pub client_mutation_id: Option<String>,
    pub tracker_id: i32,
    pub callback_url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct LoginTrackerOAuthPayload {
    pub client_mutation_id: Option<String>,
    pub is_logged_in: bool,
    pub tracker: TrackerType,
}

#[derive(Clone, Debug, InputObject)]
pub struct LoginTrackerCredentialsInput {
    pub client_mutation_id: Option<String>,
    pub tracker_id: i32,
    pub username: String,
    pub password: String,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct LoginTrackerCredentialsPayload {
    pub client_mutation_id: Option<String>,
    pub is_logged_in: bool,
    pub tracker: TrackerType,
}

#[derive(Clone, Debug, InputObject)]
pub struct LogoutTrackerInput {
    pub client_mutation_id: Option<String>,
    pub tracker_id: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, SimpleObject)]
pub struct LogoutTrackerPayload {
    pub client_mutation_id: Option<String>,
    pub is_logged_in: bool,
    pub tracker: TrackerType,
}

#[derive(Clone, Debug, InputObject)]
pub struct BindTrackInput {
    pub client_mutation_id: Option<String>,
    pub manga_id: i32,
    pub tracker_id: i32,
    pub remote_id: LongString,
    #[doc = "This will only work if the tracker of the track record supports private tracking"]
    pub private: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct BindTrackPayload {
    pub client_mutation_id: Option<String>,
    pub track_record: TrackRecordType,
}

#[derive(Clone, Debug, InputObject)]
pub struct BindTrackRecordInput {
    pub client_mutation_id: Option<String>,
    pub manga_id: i32,
    pub track_record_id: i32,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct BindTrackRecordPayload {
    pub client_mutation_id: Option<String>,
    pub track_record: TrackRecordType,
}

#[derive(Clone, Debug, InputObject)]
pub struct FetchTrackInput {
    pub client_mutation_id: Option<String>,
    pub record_id: i32,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct FetchTrackPayload {
    pub client_mutation_id: Option<String>,
    pub track_record: TrackRecordType,
}

#[derive(Clone, Debug, InputObject)]
pub struct UnbindTrackInput {
    pub client_mutation_id: Option<String>,
    pub record_id: i32,
    #[doc = "This will only work if the tracker of the track record supports deleting tracks"]
    pub delete_remote_track: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct UnbindTrackPayload {
    pub client_mutation_id: Option<String>,
    pub track_record: Option<TrackRecordType>,
}

#[derive(Clone, Debug, InputObject)]
pub struct TrackProgressInput {
    pub client_mutation_id: Option<String>,
    pub manga_id: i32,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct TrackProgressPayload {
    pub client_mutation_id: Option<String>,
    pub track_records: Vec<TrackRecordType>,
}

#[derive(Clone, Debug, InputObject)]
pub struct UpdateTrackInput {
    pub client_mutation_id: Option<String>,
    pub record_id: i32,
    pub status: Option<i32>,
    pub last_chapter_read: Option<f64>,
    pub score_string: Option<String>,
    #[doc = "This will only work if the tracker of the track record supports reading dates"]
    pub start_date: Option<LongString>,
    #[doc = "This will only work if the tracker of the track record supports reading dates"]
    pub finish_date: Option<LongString>,
    #[doc = "This will only work if the tracker of the track record supports private tracking"]
    pub private: Option<bool>,
    #[graphql(deprecation = "Replaced with \"unbindTrack\" mutation, replace with unbindTrack")]
    pub unbind: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct UpdateTrackPayload {
    pub client_mutation_id: Option<String>,
    pub track_record: Option<TrackRecordType>,
}

#[derive(Default)]
pub struct TrackMutationRoot;

#[Object]
impl TrackMutationRoot {
    #[graphql(
        name = "loginTrackerOAuth",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn login_tracker_oauth(
        &self,
        ctx: &Context<'_>,
        input: LoginTrackerOAuthInput,
    ) -> Result<LoginTrackerOAuthPayload> {
        let user_id = require_user_id(ctx)?;
        let manager = ctx.data::<Arc<Trackers>>()?;
        let tracker = manager
            .get_tracker(input.tracker_id)
            .ok_or_else(|| Error::new("Could not find tracker"))?;
        tracker
            .auth_callback(user_id, &input.callback_url)
            .await
            .map_err(|err| Error::new(err.to_string()))?;
        let tracker_type = tracker_to_type(tracker.as_ref(), manager, user_id);
        Ok(LoginTrackerOAuthPayload {
            client_mutation_id: input.client_mutation_id,
            is_logged_in: tracker_type.is_logged_in,
            tracker: tracker_type,
        })
    }

    #[graphql(
        name = "loginTrackerCredentials",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn login_tracker_credentials(
        &self,
        ctx: &Context<'_>,
        input: LoginTrackerCredentialsInput,
    ) -> Result<LoginTrackerCredentialsPayload> {
        let user_id = require_user_id(ctx)?;
        let manager = ctx.data::<Arc<Trackers>>()?;
        let tracker = manager
            .get_tracker(input.tracker_id)
            .ok_or_else(|| Error::new("Could not find tracker"))?;
        tracker
            .login_impl(user_id, &input.username, &input.password)
            .await
            .map_err(|err| Error::new(err.to_string()))?;
        let tracker_type = tracker_to_type(tracker.as_ref(), manager, user_id);
        Ok(LoginTrackerCredentialsPayload {
            client_mutation_id: input.client_mutation_id,
            is_logged_in: tracker_type.is_logged_in,
            tracker: tracker_type,
        })
    }

    #[graphql(
        name = "logoutTracker",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn logout_tracker(
        &self,
        ctx: &Context<'_>,
        input: LogoutTrackerInput,
    ) -> Result<LogoutTrackerPayload> {
        let user_id = require_user_id(ctx)?;
        let manager = ctx.data::<Arc<Trackers>>()?;
        let tracker = manager
            .get_tracker(input.tracker_id)
            .ok_or_else(|| Error::new("Could not find tracker"))?;
        if !tracker.is_logged_in(user_id) {
            return Err(Error::new(
                "Cannot logout of a tracker that is not logged-in",
            ));
        }
        tracker
            .logout(user_id)
            .await
            .map_err(|err| Error::new(err.to_string()))?;
        let tracker_type = tracker_to_type(tracker.as_ref(), manager, user_id);
        Ok(LogoutTrackerPayload {
            client_mutation_id: input.client_mutation_id,
            is_logged_in: tracker_type.is_logged_in,
            tracker: tracker_type,
        })
    }

    #[graphql(
        name = "bindTrack",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn bind_track(
        &self,
        ctx: &Context<'_>,
        input: BindTrackInput,
    ) -> Result<BindTrackPayload> {
        let user_id = require_user_id(ctx)?;
        let manager = ctx.data::<Arc<Trackers>>()?;
        let conn = db_connection(ctx).await?;
        bind(
            &conn,
            manager,
            user_id,
            input.manga_id,
            input.tracker_id,
            input.remote_id.value(),
            input.private.unwrap_or(false),
        )
        .await?;
        let track_record =
            fetch_track_record_by_manga_tracker(&conn, user_id, input.manga_id, input.tracker_id)
                .await?
                .ok_or_else(|| Error::new("Track record not found after bind"))?;
        Ok(BindTrackPayload {
            client_mutation_id: input.client_mutation_id,
            track_record,
        })
    }

    #[graphql(
        name = "bindTrackRecord",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn bind_track_record(
        &self,
        ctx: &Context<'_>,
        input: BindTrackRecordInput,
    ) -> Result<Option<BindTrackRecordPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let conn = db_connection(ctx).await?;
                let bound_id =
                    bind_track_record(&conn, user_id, input.manga_id, input.track_record_id)
                        .await?;
                let track_record = fetch_track_record_by_id(&conn, user_id, bound_id)
                    .await?
                    .ok_or_else(|| Error::new("Track record not found"))?;
                if let Some(sync) = ctx.data_opt::<Arc<crate::syncyomi::SyncRuntime>>()
                    && let Some((source_id, manga_url)) =
                        load_manga_source_url(&conn, input.manga_id).await
                {
                    sync.cancel_tracker_unlink(
                        user_id,
                        source_id,
                        &manga_url,
                        track_record.tracker_id,
                    );
                }
                Ok(Some(BindTrackRecordPayload {
                    client_mutation_id: input.client_mutation_id,
                    track_record,
                }))
            }
            .await,
        )
    }

    #[graphql(
        name = "fetchTrack",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn fetch_track(
        &self,
        ctx: &Context<'_>,
        input: FetchTrackInput,
    ) -> Result<FetchTrackPayload> {
        let user_id = require_user_id(ctx)?;
        let manager = ctx.data::<Arc<Trackers>>()?;
        let conn = db_connection(ctx).await?;
        refresh(&conn, manager, user_id, input.record_id).await?;
        let track_record = fetch_track_record_by_id(&conn, user_id, input.record_id)
            .await?
            .ok_or_else(|| Error::new("Track record not found"))?;
        Ok(FetchTrackPayload {
            client_mutation_id: input.client_mutation_id,
            track_record,
        })
    }

    #[graphql(
        name = "unbindTrack",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn unbind_track(
        &self,
        ctx: &Context<'_>,
        input: UnbindTrackInput,
    ) -> Result<UnbindTrackPayload> {
        let user_id = require_user_id(ctx)?;
        let manager = ctx.data::<Arc<Trackers>>()?;
        let conn = db_connection(ctx).await?;
        let unlink_target = load_track_unlink_target(&conn, user_id, input.record_id).await;
        unbind(
            &conn,
            manager,
            user_id,
            input.record_id,
            input.delete_remote_track,
        )
        .await?;
        if let Some((source_id, manga_url, tracker_id)) = unlink_target
            && let Some(sync) = ctx.data_opt::<Arc<crate::syncyomi::SyncRuntime>>()
        {
            sync.record_tracker_unlinked(user_id, source_id, &manga_url, tracker_id)
                .await;
        }
        let track_record = fetch_track_record_by_id(&conn, user_id, input.record_id).await?;
        Ok(UnbindTrackPayload {
            client_mutation_id: input.client_mutation_id,
            track_record,
        })
    }

    #[graphql(
        name = "trackProgress",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn track_progress(
        &self,
        ctx: &Context<'_>,
        input: TrackProgressInput,
    ) -> Result<Option<TrackProgressPayload>> {
        crate::graphql::errors::nullable_field(
            ctx,
            async {
                let user_id = require_user_id(ctx)?;
                let manager = ctx.data::<Arc<Trackers>>()?;
                let conn = db_connection(ctx).await?;
                track_chapter(&conn, manager, user_id, input.manga_id).await?;
                let track_records =
                    fetch_track_records_by_manga(&conn, user_id, input.manga_id).await?;
                Ok(Some(TrackProgressPayload {
                    client_mutation_id: input.client_mutation_id,
                    track_records,
                }))
            }
            .await,
        )
    }

    #[graphql(
        name = "updateTrack",
        guard = "RequireAuth",
        directive = RequireAuth::apply()
    )]
    async fn update_track(
        &self,
        ctx: &Context<'_>,
        input: UpdateTrackInput,
    ) -> Result<UpdateTrackPayload> {
        let user_id = require_user_id(ctx)?;
        let manager = ctx.data::<Arc<Trackers>>()?;
        let conn = db_connection(ctx).await?;
        let unlink_target = if input.unbind == Some(true) {
            load_track_unlink_target(&conn, user_id, input.record_id).await
        } else {
            None
        };
        update(
            &conn,
            manager,
            user_id,
            UpdateTrackParams {
                record_id: input.record_id,
                status: input.status,
                last_chapter_read: input.last_chapter_read,
                score_string: input.score_string,
                start_date: input.start_date.as_ref().map(LongString::value),
                finish_date: input.finish_date.as_ref().map(LongString::value),
                unbind: input.unbind,
                private: input.private,
            },
        )
        .await?;
        if let Some((source_id, manga_url, tracker_id)) = unlink_target
            && let Some(sync) = ctx.data_opt::<Arc<crate::syncyomi::SyncRuntime>>()
        {
            sync.record_tracker_unlinked(user_id, source_id, &manga_url, tracker_id)
                .await;
        }
        let track_record = fetch_track_record_by_id(&conn, user_id, input.record_id).await?;
        Ok(UpdateTrackPayload {
            client_mutation_id: input.client_mutation_id,
            track_record,
        })
    }
}

async fn load_manga_source_url(
    conn: &crate::db::Connection,
    manga_id: i32,
) -> Option<(i64, String)> {
    let mut rows = conn
        .query(
            "SELECT source, url FROM manga WHERE id = ?1 LIMIT 1",
            (manga_id,),
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    Some((row.get::<i64>(0).ok()?, row.get::<String>(1).ok()?))
}

async fn load_track_unlink_target(
    conn: &crate::db::Connection,
    user_id: i32,
    record_id: i32,
) -> Option<(i64, String, i32)> {
    let mut rows = conn
        .query(
            "SELECT m.source, m.url, tr.sync_id FROM trackrecord tr \
             INNER JOIN manga m ON m.id = tr.manga_id \
             WHERE tr.id = ?1 AND tr.user_id = ?2 LIMIT 1",
            (record_id, user_id),
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let source_id = row.get::<i64>(0).ok()?;
    let manga_url = row.get::<String>(1).ok()?;
    let tracker_id = i32::try_from(row.get::<i64>(2).ok()?).ok()?;
    Some((source_id, manga_url, tracker_id))
}

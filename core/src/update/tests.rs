use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::db::Connection;
use async_trait::async_trait;
use indexmap::IndexMap;
use serde_json::Map;

use super::*;
use crate::db;
use crate::library::{
    Category, IncludeOrExclude, Manga, MangaStatus, UpdateStrategy, add_manga_to_category,
    add_manga_to_library, create_category,
};
use crate::source::{
    Fetched, Filter, FilterChange, HostSource, MangaUpdate, MangasPage, Page, PrefValue,
    Preference, ProgressTx, SChapter, SManga, Source, SourceError, SourceInfo, SourceRegistry,
};
use crate::user::settings as user_settings;

struct FakeUpdateSource {
    info: SourceInfo,
    chapters: Vec<SChapter>,
    fail: bool,
    delay: Duration,
    active_calls: Arc<AtomicUsize>,
    max_concurrent: Arc<AtomicUsize>,
}

impl FakeUpdateSource {
    fn new(id: i64, chapters: Vec<SChapter>) -> Self {
        Self {
            info: SourceInfo {
                id,
                name: format!("Source {id}"),
                lang: "en".to_owned(),
                supports_latest: false,
                is_configurable: false,
                display_name: format!("Source {id} (EN)"),
                base_url: Some("https://example.test".to_owned()),
                home_url: None,
            },
            chapters,
            fail: false,
            delay: Duration::ZERO,
            active_calls: Arc::new(AtomicUsize::new(0)),
            max_concurrent: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn failing(id: i64) -> Self {
        let mut source = Self::new(id, Vec::new());
        source.fail = true;
        source
    }

    fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    fn with_concurrency_trackers(
        mut self,
        active: Arc<AtomicUsize>,
        max: Arc<AtomicUsize>,
    ) -> Self {
        self.active_calls = active;
        self.max_concurrent = max;
        self
    }
}

#[async_trait]
impl Source for FakeUpdateSource {
    fn info(&self) -> &SourceInfo {
        &self.info
    }

    async fn popular(&self, _page: i32) -> std::result::Result<MangasPage, SourceError> {
        Err(SourceError::Unsupported)
    }

    async fn latest(&self, _page: i32) -> std::result::Result<MangasPage, SourceError> {
        Err(SourceError::Unsupported)
    }

    async fn search(
        &self,
        _page: i32,
        _query: &str,
        _filters: &[FilterChange],
    ) -> std::result::Result<MangasPage, SourceError> {
        Err(SourceError::Unsupported)
    }

    async fn filters(&self) -> std::result::Result<Vec<Filter>, SourceError> {
        Ok(Vec::new())
    }

    async fn manga_update(
        &self,
        manga: SManga,
        _chapters: Vec<SChapter>,
        _fetch_details: bool,
        _fetch_chapters: bool,
    ) -> std::result::Result<MangaUpdate, SourceError> {
        let current = self.active_calls.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_concurrent.fetch_max(current, Ordering::SeqCst);

        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }

        self.active_calls.fetch_sub(1, Ordering::SeqCst);

        if self.fail {
            return Err(SourceError::Unsupported);
        }

        let mut updated_manga = manga;
        updated_manga.initialized = true;
        updated_manga.author = Some("Updated Author".to_owned());
        Ok(MangaUpdate {
            manga: updated_manga,
            chapters: self.chapters.clone(),
        })
    }

    async fn page_list(&self, _chapter: &SChapter) -> std::result::Result<Vec<Page>, SourceError> {
        Ok(Vec::new())
    }

    async fn image_url(&self, _page: &Page) -> std::result::Result<String, SourceError> {
        Err(SourceError::Unsupported)
    }

    async fn fetch_image(
        &self,
        _page: &Page,
        _progress: Option<ProgressTx>,
    ) -> std::result::Result<Fetched, SourceError> {
        Err(SourceError::Unsupported)
    }

    async fn fetch_thumbnail(&self, _url: &str) -> std::result::Result<Fetched, SourceError> {
        Err(SourceError::Unsupported)
    }

    async fn urls(
        &self,
        _manga: Option<&SManga>,
        chapters: &[SChapter],
    ) -> std::result::Result<(Option<String>, Vec<Option<String>>), SourceError> {
        Ok((None, vec![None; chapters.len()]))
    }

    async fn preferences(&self) -> std::result::Result<Vec<Preference>, SourceError> {
        Ok(Vec::new())
    }

    async fn set_preference(
        &self,
        _position: usize,
        _value: PrefValue,
    ) -> std::result::Result<Vec<Preference>, SourceError> {
        Ok(Vec::new())
    }
}

fn make_category(id: i32, name: &str, include: IncludeOrExclude) -> Category {
    Category {
        id,
        order: id,
        name: name.to_owned(),
        default: false,
        include_in_update: include,
        include_in_download: IncludeOrExclude::Unset,
        is_default_category: id == 0,
        version: 1,
        uid: i64::from(id),
        last_modified_at: 0,
    }
}

fn make_manga(id: i32, source_id: &str, title: &str) -> Manga {
    Manga {
        id,
        source_id: source_id.into(),
        url: format!("/manga/{id}").into_boxed_str(),
        title: title.into(),
        thumbnail_url: format!("/api/v1/manga/{id}/thumbnail").into_boxed_str(),
        thumbnail_url_last_fetched: 0,
        initialized: true,
        artist: None,
        author: None,
        description: None,
        genre: Box::default(),
        status: MangaStatus::Ongoing,
        real_url: None,
        last_fetched_at: 0,
        chapters_last_fetched_at: 0,
        update_strategy: UpdateStrategy::AlwaysUpdate,
        unread_count: 0,
        download_count: 0,
        chapter_count: 5,
        last_read_at: Some(100),
        memo: None,
    }
}

async fn setup_db() -> (crate::db::Database, Connection) {
    let database = db::open(":memory:").await.unwrap();
    let conn = db::connect(&database).await.unwrap();
    (database, conn)
}

async fn insert_manga(conn: &Connection, source_id: i64, url: &str, title: &str) -> i32 {
    conn.execute(
        "INSERT INTO manga (url, title, initialized, source, status, update_strategy, memo) \
         VALUES (?, ?, 1, ?, 1, 'ALWAYS_UPDATE', '{}')",
        (url, title, source_id),
    )
    .await
    .unwrap();
    let mut rows = conn
        .query("SELECT id FROM manga WHERE url = ?", (url,))
        .await
        .unwrap();
    i32::try_from(rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()).unwrap()
}

fn sample_chapters() -> Vec<SChapter> {
    vec![
        SChapter {
            url: "/ch/2".to_owned(),
            name: "Chapter 2".to_owned(),
            chapter_number: 2.0,
            scanlator: None,
            date_upload: 2000,
            memo: Map::new(),
        },
        SChapter {
            url: "/ch/1".to_owned(),
            name: "Chapter 1".to_owned(),
            chapter_number: 1.0,
            scanlator: None,
            date_upload: 1000,
            memo: Map::new(),
        },
    ]
}

#[test]
fn partition_categories_respects_include_exclude_unset_and_force_all() {
    let inc = make_category(1, "Inc", IncludeOrExclude::Include);
    let exc = make_category(2, "Exc", IncludeOrExclude::Exclude);
    let unset = make_category(3, "Unset", IncludeOrExclude::Unset);

    let (to_update, skipped, excluded) =
        partition_categories(&[inc.clone(), exc.clone(), unset.clone()], false);
    assert_eq!(to_update.len(), 1);
    assert_eq!(to_update[0].id, 1);
    assert_eq!(skipped.len(), 2);
    assert_eq!(excluded.len(), 1);
    assert_eq!(excluded[0].id, 2);

    let (to_update_no_inc, skipped_no_inc, _) =
        partition_categories(&[exc.clone(), unset.clone()], false);
    assert_eq!(to_update_no_inc.len(), 1);
    assert_eq!(to_update_no_inc[0].id, 3);
    assert_eq!(skipped_no_inc.len(), 1);
    assert_eq!(skipped_no_inc[0].id, 2);

    let (to_update_forced, skipped_forced, _) = partition_categories(&[inc, exc, unset], true);
    assert_eq!(to_update_forced.len(), 3);
    assert_eq!(skipped_forced.len(), 0);
}

#[test]
fn filter_mangas_applies_all_skip_rules_and_sorts_case_insensitively() {
    let mut m_ok_b = make_manga(1, "100", "beta");
    m_ok_b.unread_count = 0;

    let mut m_ok_a = make_manga(2, "100", "Alpha");
    m_ok_a.unread_count = 0;

    let mut m_once = make_manga(3, "100", "Once");
    m_once.update_strategy = UpdateStrategy::OnlyFetchOnce;

    let mut m_unread = make_manga(4, "100", "Unread");
    m_unread.unread_count = 2;

    let mut m_not_started = make_manga(5, "100", "NotStarted");
    m_not_started.initialized = true;
    m_not_started.last_read_at = None;
    m_not_started.chapter_count = 0;
    m_not_started.unread_count = 0;

    let mut m_uninit = make_manga(6, "100", "Uninitialized");
    m_uninit.initialized = false;
    m_uninit.last_read_at = None;
    m_uninit.chapter_count = 0;
    m_uninit.unread_count = 0;

    let mut m_completed = make_manga(7, "100", "Completed");
    m_completed.status = MangaStatus::Completed;

    let m_excluded_cat = make_manga(8, "100", "ExcludedCat");

    let exc_cat = make_category(99, "Excluded", IncludeOrExclude::Exclude);
    let mut manga_cats = IndexMap::new();
    manga_cats.insert(8, vec![exc_cat.clone()]);

    let all = vec![
        m_ok_b,
        m_ok_a,
        m_once,
        m_unread,
        m_not_started,
        m_uninit,
        m_completed,
        m_excluded_cat,
    ];

    let (to_update, skipped) =
        filter_mangas(&all, &manga_cats, &[exc_cat], SkipRules::default(), false);

    let titles: Vec<&str> = to_update.iter().map(|m| m.title.as_ref()).collect();
    assert_eq!(titles, vec!["Alpha", "beta", "Uninitialized"]);
    assert_eq!(skipped.len(), 5);
}

#[test]
fn compute_schedule_timing_matches_kotlin_math() {
    assert_eq!(compute_schedule_timing(0.0, 0, 1_000_000), None);
    assert_eq!(compute_schedule_timing(-1.0, 0, 1_000_000), None);

    let initial = compute_schedule_timing(12.0, 0, 1_000_000).unwrap();
    assert_eq!(initial.interval_ms, 43_200_000);
    assert_eq!(initial.time_to_next_execution_ms, 43_200_000);
    assert!(!initial.trigger_immediately);
    assert!(initial.save_initial_timestamp);

    let mid = compute_schedule_timing(1.0, 1_000_000, 2_000_000).unwrap();
    assert_eq!(mid.interval_ms, 3_600_000);
    assert_eq!(mid.time_to_next_execution_ms, 2_600_000);
    assert!(!mid.trigger_immediately);
    assert!(!mid.save_initial_timestamp);

    let overdue = compute_schedule_timing(1.0, 1_000_000, 5_000_000).unwrap();
    assert_eq!(overdue.interval_ms, 3_600_000);
    assert_eq!(overdue.time_to_next_execution_ms, 3_200_000);
    assert!(overdue.trigger_immediately);
    assert!(!overdue.save_initial_timestamp);
}

#[test]
fn merge_category_status_maps_deduplicates_by_id() {
    let cat1 = make_category(1, "A", IncludeOrExclude::Include);
    let cat2 = make_category(2, "B", IncludeOrExclude::Include);

    let mut existing = HashMap::new();
    existing.insert(CategoryUpdateStatus::Updating, vec![cat1.clone()]);

    let mut incoming = HashMap::new();
    incoming.insert(CategoryUpdateStatus::Updating, vec![cat1, cat2]);

    let merged = merge_category_status_maps(&existing, &incoming);
    let ids: Vec<i32> = merged[&CategoryUpdateStatus::Updating]
        .iter()
        .map(|c| c.id)
        .collect();
    assert_eq!(ids, vec![1, 2]);
}

#[test]
fn update_status_from_jobs_groups_by_status_and_includes_skipped() {
    let m1 = make_manga(1, "10", "One");
    let m2 = make_manga(2, "10", "Two");
    let skipped = make_manga(3, "10", "Skipped");

    let jobs = vec![
        UpdateJob::pending(m1, Some(1)),
        UpdateJob::pending(m2, Some(1)).with_status(JobStatus::Complete),
    ];
    let status = UpdateStatus::from_jobs(HashMap::new(), &jobs, vec![Arc::new(skipped)], true);
    assert!(status.running);
    assert_eq!(status.number_of_jobs, 2);
    assert_eq!(status.manga_status_map[&JobStatus::Pending].len(), 1);
    assert_eq!(status.manga_status_map[&JobStatus::Complete].len(), 1);
    assert_eq!(status.manga_status_map[&JobStatus::Skipped].len(), 1);
}

#[tokio::test]
async fn any_user_wants_manga_update_and_load_skip_rules_read_db() {
    let (_db, conn) = setup_db().await;
    let manga_id = insert_manga(&conn, 100, "/manga/settings", "Settings Test").await;
    add_manga_to_library(&conn, 1, manga_id).await.unwrap();

    assert!(!any_user_wants_manga_update(&conn, manga_id).await.unwrap());
    let default_rules = load_skip_rules(&conn, 1).await.unwrap();
    assert!(default_rules.exclude_unread_chapters);
    assert!(default_rules.exclude_not_started);
    assert!(default_rules.exclude_completed);
    assert!(!default_rules.update_mangas);

    let update_mangas = user_settings::get("updateMangas").unwrap();
    user_settings::set(&conn, 1, update_mangas, &serde_json::Value::Bool(true))
        .await
        .unwrap();
    let exclude_completed = user_settings::get("excludeCompleted").unwrap();
    user_settings::set(&conn, 1, exclude_completed, &serde_json::Value::Bool(false))
        .await
        .unwrap();

    assert!(any_user_wants_manga_update(&conn, manga_id).await.unwrap());
    let rules = load_skip_rules(&conn, 1).await.unwrap();
    assert!(rules.update_mangas);
    assert!(!rules.exclude_completed);
}

#[tokio::test]
async fn updater_runs_category_update_and_invokes_download_callback() {
    let (db, conn) = setup_db().await;
    let source_id = 42_i64;
    let manga_id = insert_manga(&conn, source_id, "/manga/42", "Forty Two").await;
    add_manga_to_library(&conn, 1, manga_id).await.unwrap();

    let cat_id = create_category(&conn, 1, "Reading").await.unwrap();
    add_manga_to_category(&conn, 1, manga_id, cat_id)
        .await
        .unwrap();

    let exclude_not_started = user_settings::get("excludeNotStarted").unwrap();
    user_settings::set(
        &conn,
        1,
        exclude_not_started,
        &serde_json::Value::Bool(false),
    )
    .await
    .unwrap();

    let registry = Arc::new(SourceRegistry::new());
    registry.register(
        source_id,
        HostSource::test(Arc::new(FakeUpdateSource::new(
            source_id,
            sample_chapters(),
        ))),
    );

    let downloaded = Arc::new(Mutex::new(Vec::<(i32, Vec<i32>)>::new()));
    let downloaded_clone = Arc::clone(&downloaded);
    let callback: DownloadAfterUpdateCallback = Arc::new(move |mid, chapter_ids, _previous| {
        downloaded_clone.lock().unwrap().push((mid, chapter_ids));
    });

    let updater = Updater::with_options(
        db,
        registry,
        UpdateConfig::default(),
        Arc::new(MemoryTimestampStore::default()),
        Some(callback),
    );
    let (initial, mut rx) = updater.subscribe_updates();
    assert!(!initial.is_running);
    assert!(initial.initial.is_some());

    let categories = crate::library::get_category_list(&conn, 1, true)
        .await
        .unwrap();
    updater
        .add_categories_to_update_queue(1, categories, Some(true), false, false)
        .await
        .unwrap();

    assert!(updater.last_update_timestamp() > 0);

    let reset_event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reset_event.total_jobs, 0);

    let update_event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(update_event.total_jobs, 1);
    assert_eq!(update_event.finished_jobs, 1);

    let status = updater.status();
    assert_eq!(status.total_jobs, 1);
    assert_eq!(status.finished_jobs, 1);
    assert!(!status.is_running);

    let recorded = downloaded.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, manga_id);
    assert_eq!(recorded[0].1.len(), 2);
}

#[tokio::test]
async fn updater_marks_failed_jobs_and_respects_per_source_concurrency() {
    let (db, conn) = setup_db().await;
    let m1 = insert_manga(&conn, 10, "/m/1", "M1").await;
    let m2 = insert_manga(&conn, 10, "/m/2", "M2").await;
    let m_fail = insert_manga(&conn, 20, "/m/fail", "MFail").await;

    let active = Arc::new(AtomicUsize::new(0));
    let max_concurrent = Arc::new(AtomicUsize::new(0));

    let registry = Arc::new(SourceRegistry::new());
    registry.register(
        10,
        HostSource::test(Arc::new(
            FakeUpdateSource::new(10, sample_chapters())
                .with_delay(Duration::from_millis(30))
                .with_concurrency_trackers(Arc::clone(&active), Arc::clone(&max_concurrent)),
        )),
    );
    registry.register(
        20,
        HostSource::test(Arc::new(FakeUpdateSource::failing(20))),
    );

    let updater = Updater::new(db, registry, UpdateConfig::default());
    updater
        .add_mangas_to_queue(
            vec![
                make_manga(m1, "10", "M1"),
                make_manga(m2, "10", "M2"),
                make_manga(m_fail, "20", "MFail"),
            ],
            Some(1),
        )
        .await;

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let st = updater.status();
            if st.finished_jobs == 3 && !st.is_running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    assert_eq!(max_concurrent.load(Ordering::SeqCst), 2);

    let deprecated = updater.status_deprecated();
    assert_eq!(deprecated.manga_status_map[&JobStatus::Complete].len(), 2);
    assert_eq!(deprecated.manga_status_map[&JobStatus::Failed].len(), 1);
}

#[tokio::test]
async fn updater_reset_and_timestamps_work() {
    let (db, _conn) = setup_db().await;
    let registry = Arc::new(SourceRegistry::new());
    let updater = Updater::new(db, registry, UpdateConfig::default());

    assert_eq!(updater.last_automated_update_timestamp(), 0);
    updater.save_last_automated_update_timestamp();
    assert!(updater.last_automated_update_timestamp() > 0);
    updater.delete_last_automated_update_timestamp();
    assert_eq!(updater.last_automated_update_timestamp(), 0);

    let (_initial, mut status_rx) = updater.subscribe_status();
    updater.reset();
    tokio::time::timeout(Duration::from_secs(2), status_rx.changed())
        .await
        .unwrap()
        .unwrap();
    let reset_status = Arc::clone(&status_rx.borrow_and_update());
    assert!(!reset_status.running);
    assert_eq!(reset_status.number_of_jobs, 0);

    updater.schedule_update_task(0.0);
    updater.deschedule_update_task();
}

#[tokio::test]
async fn update_manga_and_chapters_returns_error_for_missing_manga_or_source() {
    let (_db, conn) = setup_db().await;
    let registry = Arc::new(SourceRegistry::new());

    let missing_manga = update_manga_and_chapters(&conn, &registry, 9999, true, true, None).await;
    assert!(missing_manga.is_err());

    let manga_id = insert_manga(&conn, 777, "/m/no-src", "No Source").await;
    let missing_source =
        update_manga_and_chapters(&conn, &registry, manga_id, true, true, None).await;
    assert!(missing_source.is_err());
}

struct ExactOffsetTimestampStore {
    offset_ms: i64,
    saves: Arc<AtomicUsize>,
}

impl TimestampStore for ExactOffsetTimestampStore {
    fn last_update(&self) -> i64 {
        0
    }

    fn set_last_update(&self, _timestamp_ms: i64) {}

    fn last_automated_update(&self) -> i64 {
        now_epoch_millis() - self.offset_ms
    }

    fn set_last_automated_update(&self, _timestamp_ms: i64) {
        self.saves.fetch_add(1, Ordering::SeqCst);
    }

    fn delete_last_automated_update(&self) {}
}

#[tokio::test]
async fn conc3_drop_updater_frees_inner_without_arc_cycle() {
    let (db, _conn) = setup_db().await;
    let registry = Arc::new(SourceRegistry::new());
    let store = Arc::new(MemoryTimestampStore::default());
    let weak = Arc::downgrade(&store);

    let updater = Updater::with_options(db, registry, UpdateConfig::default(), store, None);
    drop(updater);

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(weak.strong_count(), 0);
}

#[tokio::test]
async fn conc3_schedule_trigger_immediately_does_not_double_fire() {
    let (db, _conn) = setup_db().await;
    let registry = Arc::new(SourceRegistry::new());
    let saves = Arc::new(AtomicUsize::new(0));
    let store = Arc::new(ExactOffsetTimestampStore {
        offset_ms: 60_000,
        saves: Arc::clone(&saves),
    });

    let updater = Updater::with_options(db, registry, UpdateConfig::default(), store, None);

    updater.schedule_update_task(60.0 / 3600.0);
    tokio::time::sleep(Duration::from_millis(150)).await;
    updater.deschedule_update_task();

    assert_eq!(saves.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn conc3_auto_update_does_not_abort_manual_update_started_mid_query() {
    let (db, conn) = setup_db().await;
    let source_id = 301_i64;
    let manga_id = insert_manga(&conn, source_id, "/m/manual-301", "Manual 301").await;
    add_manga_to_library(&conn, 1, manga_id).await.unwrap();

    let registry = Arc::new(SourceRegistry::new());
    registry.register(
        source_id,
        HostSource::test(Arc::new(
            FakeUpdateSource::new(source_id, sample_chapters())
                .with_delay(Duration::from_millis(150)),
        )),
    );

    let saves = Arc::new(AtomicUsize::new(0));
    let store = Arc::new(ExactOffsetTimestampStore {
        offset_ms: 3_600_000 + 5_000,
        saves,
    });
    let updater = Updater::with_options(db, registry, UpdateConfig::default(), store, None);

    updater.schedule_update_task(1.0);
    tokio::task::yield_now().await;
    updater
        .add_mangas_to_queue(vec![make_manga(manga_id, "301", "Manual 301")], Some(1))
        .await;

    tokio::time::sleep(Duration::from_millis(300)).await;
    updater.deschedule_update_task();

    let status = updater.status();
    assert_eq!(status.total_jobs, 1);
    assert_eq!(status.finished_jobs, 1);
}

#[tokio::test]
async fn conc3_reset_cancels_in_flight_add_categories_enqueue() {
    let (db, conn) = setup_db().await;
    let source_id = 302_i64;
    let manga_id = insert_manga(&conn, source_id, "/m/race-302", "Race 302").await;
    add_manga_to_library(&conn, 1, manga_id).await.unwrap();
    let cat_id = create_category(&conn, 1, "RaceCat").await.unwrap();
    add_manga_to_category(&conn, 1, manga_id, cat_id)
        .await
        .unwrap();
    let exclude_not_started = user_settings::get("excludeNotStarted").unwrap();
    user_settings::set(
        &conn,
        1,
        exclude_not_started,
        &serde_json::Value::Bool(false),
    )
    .await
    .unwrap();
    let categories = crate::library::get_category_list(&conn, 1, true)
        .await
        .unwrap();

    let registry = Arc::new(SourceRegistry::new());
    registry.register(
        source_id,
        HostSource::test(Arc::new(FakeUpdateSource::new(
            source_id,
            sample_chapters(),
        ))),
    );
    let updater = Updater::new(db, registry, UpdateConfig::default());

    let enqueue_updater = updater.clone();
    let enqueue_handle = tokio::spawn(async move {
        enqueue_updater
            .add_categories_to_update_queue(1, categories, Some(true), true, false)
            .await
            .unwrap();
    });

    tokio::task::yield_now().await;
    updater.reset();
    enqueue_handle.await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let status = updater.status();
    assert_eq!(status.total_jobs, 0);
    assert!(!status.is_running);
}

#[tokio::test]
async fn conc3_set_max_sources_in_parallel_does_not_leak_permits() {
    let (db, conn) = setup_db().await;
    let active = Arc::new(AtomicUsize::new(0));
    let max_concurrent = Arc::new(AtomicUsize::new(0));
    let registry = Arc::new(SourceRegistry::new());

    let mut first_batch = Vec::new();
    let mut second_batch = Vec::new();
    for i in 1..=4_i64 {
        let src_id = 400 + i;
        registry.register(
            src_id,
            HostSource::test(Arc::new(
                FakeUpdateSource::new(src_id, sample_chapters())
                    .with_delay(Duration::from_millis(80))
                    .with_concurrency_trackers(Arc::clone(&active), Arc::clone(&max_concurrent)),
            )),
        );
        let m1 = insert_manga(&conn, src_id, &format!("/m/p1-{i}"), &format!("P1-{i}")).await;
        let m2 = insert_manga(&conn, src_id, &format!("/m/p2-{i}"), &format!("P2-{i}")).await;
        first_batch.push(make_manga(m1, &src_id.to_string(), &format!("P1-{i}")));
        second_batch.push(make_manga(m2, &src_id.to_string(), &format!("P2-{i}")));
    }

    let updater = Updater::new(
        db,
        registry,
        UpdateConfig {
            global_update_interval_hours: 12.0,
            max_sources_in_parallel: 4,
        },
    );

    updater.add_mangas_to_queue(first_batch, Some(1)).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    updater.set_max_sources_in_parallel(1);
    updater.set_max_sources_in_parallel(4);

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let st = updater.status();
            if st.finished_jobs == 4 && !st.is_running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    max_concurrent.store(0, Ordering::SeqCst);
    updater.add_mangas_to_queue(second_batch, Some(1)).await;

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let st = updater.status();
            if st.finished_jobs == 8 && !st.is_running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    assert_eq!(max_concurrent.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn conc12_single_source_caps_concurrency_at_three_and_rate_limits() {
    let (db, conn) = setup_db().await;
    let source_id = 500_i64;
    let active = Arc::new(AtomicUsize::new(0));
    let max_concurrent = Arc::new(AtomicUsize::new(0));

    let registry = Arc::new(SourceRegistry::new());
    registry.register(
        source_id,
        HostSource::test(Arc::new(
            FakeUpdateSource::new(source_id, sample_chapters())
                .with_delay(Duration::from_millis(120))
                .with_concurrency_trackers(Arc::clone(&active), Arc::clone(&max_concurrent)),
        )),
    );

    let mut mangas = Vec::new();
    for i in 1..=6 {
        let mid = insert_manga(
            &conn,
            source_id,
            &format!("/m/c12-{i}"),
            &format!("C12-{i}"),
        )
        .await;
        mangas.push(make_manga(mid, "500", &format!("C12-{i}")));
    }

    let updater = Updater::new(
        db,
        registry,
        UpdateConfig {
            global_update_interval_hours: 12.0,
            max_sources_in_parallel: 6,
        },
    );

    let started = tokio::time::Instant::now();
    updater.add_mangas_to_queue(mangas, Some(1)).await;

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let st = updater.status();
            if st.finished_jobs == 6 && !st.is_running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    assert_eq!(max_concurrent.load(Ordering::SeqCst), 3);
    assert!(started.elapsed() >= Duration::from_millis(900));
}

#[tokio::test]
async fn deep7_idle_cleanup_frees_resources_and_preserves_status() {
    let (db, conn) = setup_db().await;
    let source_id = 501_i64;
    let manga_id = insert_manga(&conn, source_id, "/m/idle-501", "Idle 501").await;

    let registry = Arc::new(SourceRegistry::new());
    registry.register(
        source_id,
        HostSource::test(Arc::new(FakeUpdateSource::new(
            source_id,
            sample_chapters(),
        ))),
    );
    let updater = Updater::new(db, registry, UpdateConfig::default());
    updater
        .add_mangas_to_queue(vec![make_manga(manga_id, "501", "Idle 501")], Some(1))
        .await;

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let st = updater.status();
            if st.finished_jobs == 1 && !st.is_running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_millis(150)).await;

    assert_eq!(updater.idle_resource_counts().await, (0, 0, 0, 0));

    let status = updater.status();
    assert!(!status.is_running);
    assert_eq!(status.total_jobs, 1);
    assert_eq!(status.finished_jobs, 1);
    let deprecated = updater.status_deprecated();
    assert_eq!(deprecated.number_of_jobs, 1);
    assert_eq!(deprecated.manga_status_map[&JobStatus::Complete].len(), 1);
}

#[tokio::test]
async fn deep7_updates_broadcast_lag_resyncs_full_status() {
    let (db, _conn) = setup_db().await;
    let registry = Arc::new(SourceRegistry::new());
    let updater = Updater::new(db, registry, UpdateConfig::default());
    let (_initial, mut rx) = updater.subscribe_updates();

    for _ in 0..80 {
        updater.reset();
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
    let recv = rx.recv().await;
    assert!(matches!(
        recv,
        Err(tokio::sync::broadcast::error::RecvError::Lagged(_))
    ));
    let resync = updater.status();
    assert!(!resync.is_running);
    assert_eq!(resync.total_jobs, 0);
}

#[tokio::test]
async fn opt5_arc_manga_sharing_and_bulk_update_query_plan() {
    let (_db, conn) = setup_db().await;
    let manga = make_manga(77, "10", "Arc Shared");
    let pending = UpdateJob::pending(manga, Some(1));
    let running = pending.with_status(JobStatus::Running);
    assert!(Arc::ptr_eq(&pending.manga, &running.manga));

    let mut rows = conn
        .query(
            "EXPLAIN QUERY PLAN \
             SELECT DISTINCT mu.manga FROM mangauser mu \
             INNER JOIN usersettings us \
                 ON us.user_id = mu.user_id AND us.key = 'updateMangas' \
             WHERE mu.in_library = 1 AND us.value = 'true'",
            (),
        )
        .await
        .unwrap();
    let mut plan_lines = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        plan_lines.push(row.get::<String>(3).unwrap());
    }
    assert_ne!(plan_lines, Vec::<String>::new());
}

#[test]
fn update_times_survive_restart() {
    use super::model::UpdateTimes;
    let dir = tempfile::tempdir().unwrap();
    let first = UpdateTimes::open(dir.path()).unwrap();
    first.set_last_update(111);
    first.set_last_automated_update(222);
    let second = UpdateTimes::open(dir.path()).unwrap();
    assert_eq!(second.last_update(), 111);
    assert_eq!(second.last_automated_update(), 222);
    assert!(
        compute_schedule_timing(12.0, second.last_automated_update(), 43_200_222)
            .unwrap()
            .trigger_immediately
    );
}

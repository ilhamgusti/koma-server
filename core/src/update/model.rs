use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use serde::{Deserialize, Serialize};

use crate::library::{Category, Manga};

pub type DownloadAfterUpdateCallback = Arc<dyn Fn(i32, Vec<i32>, f32) + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobStatus {
    Pending,
    Running,
    Complete,
    Failed,
    Skipped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateJob {
    pub manga: Arc<Manga>,
    pub status: JobStatus,
    pub user_id: Option<i32>,
}

impl UpdateJob {
    #[must_use]
    pub fn pending(manga: impl Into<Arc<Manga>>, user_id: Option<i32>) -> Self {
        Self {
            manga: manga.into(),
            status: JobStatus::Pending,
            user_id,
        }
    }

    #[must_use]
    pub fn with_status(&self, status: JobStatus) -> Self {
        Self {
            manga: Arc::clone(&self.manga),
            status,
            user_id: self.user_id,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CategoryUpdateStatus {
    Updating,
    Skipped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CategoryUpdateJob {
    pub category: Category,
    pub status: CategoryUpdateStatus,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UpdateStatus {
    pub category_status_map: HashMap<CategoryUpdateStatus, Vec<Category>>,
    pub manga_status_map: HashMap<JobStatus, Vec<Arc<Manga>>>,
    pub running: bool,
    pub number_of_jobs: usize,
}

impl UpdateStatus {
    #[must_use]
    pub fn from_jobs(
        categories: HashMap<CategoryUpdateStatus, Vec<Category>>,
        jobs: &[UpdateJob],
        skipped_mangas: Vec<Arc<Manga>>,
        running: bool,
    ) -> Self {
        Self::from_job_iter(categories, jobs.iter(), skipped_mangas, running)
    }

    #[must_use]
    pub fn from_job_iter<'a>(
        categories: HashMap<CategoryUpdateStatus, Vec<Category>>,
        jobs: impl ExactSizeIterator<Item = &'a UpdateJob>,
        skipped_mangas: Vec<Arc<Manga>>,
        running: bool,
    ) -> Self {
        let number_of_jobs = jobs.len();
        let mut manga_status_map: HashMap<JobStatus, Vec<Arc<Manga>>> = HashMap::new();
        for job in jobs {
            manga_status_map
                .entry(job.status)
                .or_default()
                .push(Arc::clone(&job.manga));
        }
        manga_status_map.insert(JobStatus::Skipped, skipped_mangas);
        Self {
            category_status_map: categories,
            manga_status_map,
            running,
            number_of_jobs,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateUpdates {
    pub is_running: bool,
    pub category_updates: Vec<CategoryUpdateJob>,
    pub manga_updates: Vec<UpdateJob>,
    pub total_jobs: usize,
    pub finished_jobs: usize,
    pub skipped_categories_count: usize,
    pub skipped_mangas_count: usize,
    pub initial: Option<Box<Self>>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct UpdateConfig {
    pub global_update_interval_hours: f64,
    pub max_sources_in_parallel: usize,
}

impl Default for UpdateConfig {
    fn default() -> Self {
        Self {
            global_update_interval_hours: 12.0,
            max_sources_in_parallel: 6,
        }
    }
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "mirrors four boolean user settings for library update filtering"
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SkipRules {
    pub exclude_unread_chapters: bool,
    pub exclude_not_started: bool,
    pub exclude_completed: bool,
    pub update_mangas: bool,
}

impl Default for SkipRules {
    fn default() -> Self {
        Self {
            exclude_unread_chapters: true,
            exclude_not_started: true,
            exclude_completed: true,
            update_mangas: false,
        }
    }
}

pub trait TimestampStore: Send + Sync {
    fn last_update(&self) -> i64;
    fn set_last_update(&self, timestamp_ms: i64);
    fn last_automated_update(&self) -> i64;
    fn set_last_automated_update(&self, timestamp_ms: i64);
    fn delete_last_automated_update(&self);
}

#[derive(Debug, Default)]
pub struct MemoryTimestampStore {
    last_update: AtomicI64,
    last_automated_update: AtomicI64,
}

impl TimestampStore for MemoryTimestampStore {
    fn last_update(&self) -> i64 {
        self.last_update.load(Ordering::Relaxed)
    }

    fn set_last_update(&self, timestamp_ms: i64) {
        self.last_update.store(timestamp_ms, Ordering::Relaxed);
    }

    fn last_automated_update(&self) -> i64 {
        self.last_automated_update.load(Ordering::Relaxed)
    }

    fn set_last_automated_update(&self, timestamp_ms: i64) {
        self.last_automated_update
            .store(timestamp_ms, Ordering::Relaxed);
    }

    fn delete_last_automated_update(&self) {
        self.last_automated_update.store(0, Ordering::Relaxed);
    }
}

pub(crate) struct UpdateTimes(std::sync::Mutex<crate::shared_prefs::SharedPrefs>);

impl UpdateTimes {
    pub(crate) fn open(dir: &std::path::Path) -> std::io::Result<Self> {
        Ok(Self(std::sync::Mutex::new(
            crate::shared_prefs::SharedPrefs::open(dir.join("updates.xml"))?,
        )))
    }

    fn read(&self, key: &str) -> i64 {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(key)
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    }

    fn write(&self, key: &str, ms: i64) {
        let mut prefs = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        prefs.set(key, ms.to_string());
        if let Err(error) = prefs.save() {
            eprintln!("Saving library update times: {error}");
        }
    }
}

impl TimestampStore for UpdateTimes {
    fn last_update(&self) -> i64 {
        self.read("last")
    }
    fn set_last_update(&self, ms: i64) {
        self.write("last", ms);
    }
    fn last_automated_update(&self) -> i64 {
        self.read("automated")
    }
    fn set_last_automated_update(&self, ms: i64) {
        self.write("automated", ms);
    }
    fn delete_last_automated_update(&self) {
        self.write("automated", 0);
    }
}

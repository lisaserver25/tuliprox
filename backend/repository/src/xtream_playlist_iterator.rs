use crate::{
    get_file_path_for_db_index, open_playlist_reader, user_get_bouquet_filter, xtream_get_file_path,
    xtream_get_item_for_stream_id, xtream_get_storage_path, LockedReceiverStream, PlaylistStorageState,
};
use futures::{Stream, StreamExt};
use log::error;
use shared::{
    error::TuliproxError,
    model::{PlaylistItemType, StreamProperties, TargetType, XtreamCluster, XtreamPlaylistItem},
    utils::{deunicode_string, quality_rank, quality_tokens, token_quality},
};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::{sync::mpsc, task};
use tuliprox_core::{
    model::{xtream_mapping_option_from_target_options, AppConfig, Config, ConfigTarget, ProxyUserCredentials},
    utils::prepare_xtream_resource_hosts,
};

pub struct XtreamPlaylistIterator {
    inner: LockedReceiverStream<Result<(XtreamPlaylistItem, bool), TuliproxError>>,
}

fn is_cluster_allowed_for_user(user: &ProxyUserCredentials, cluster: XtreamCluster) -> bool {
    user.allows_cluster(cluster)
}

/// Bouquet and content filter of one user for one Xtream cluster.
///
/// The playlist iterator and the single-item lookup below have to answer with the same item for
/// the same user, so the per-item checks live here and both use them.
struct XtreamItemFilter {
    cluster: XtreamCluster,
    filter_ids: Option<HashSet<u32>>,
    user_filter: Option<Arc<shared::foundation::Filter>>,
}

impl XtreamItemFilter {
    async fn new(
        config: &Config,
        cluster: XtreamCluster,
        category_id: Option<u32>,
        user: &ProxyUserCredentials,
    ) -> Self {
        let filter = user_get_bouquet_filter(config, &user.username, category_id, TargetType::Xtream, cluster).await;
        // Parse bouquet filter (strings) once into u32 set to minimize per-item allocations
        let filter_ids: Option<HashSet<u32>> = filter.as_ref().map(|set| {
            set.iter()
                .filter_map(|s| {
                    s.parse::<u32>()
                        .map_err(|e| {
                            error!("Failed to parse bouquet filter id '{s}': {e}");
                            e
                        })
                        .ok()
                })
                .collect()
        });
        Self { cluster, filter_ids, user_filter: user.t_filter.clone() }
    }

    #[inline]
    fn matches(&self, item: &XtreamPlaylistItem) -> bool {
        // We can't serve episodes within series
        if self.cluster == XtreamCluster::Series
            && !matches!(item.item_type, PlaylistItemType::SeriesInfo | PlaylistItemType::LocalSeriesInfo)
        {
            return false;
        }

        // category_id-Filter
        if let Some(set) = &self.filter_ids {
            if !set.contains(&item.category_id) {
                return false;
            }
        }

        // per-user content filter (plan AND user), applied post-cache
        if let Some(filter) = &self.user_filter {
            let pli = shared::model::PlaylistItem::from(item);
            let provider = shared::foundation::ValueProvider { pli: &pli, match_as_ascii: false };
            if !filter.filter(&provider) {
                return false;
            }
        }

        true
    }
}

/// Dedup key of one VOD title: ascii-folded, lowercased, quality tokens removed,
/// so «Miedo (2026) [4K]» and «miedo 2026 FHD» share one key and the player never
/// lists the same movie twice.
fn vod_title_dedup_key(name: &str) -> String {
    let mut key = String::with_capacity(name.len());
    for token in quality_tokens(&deunicode_string(name)) {
        if token_quality(token).is_some() {
            continue;
        }
        if !key.is_empty() {
            key.push(' ');
        }
        for ch in token.chars() {
            key.extend(ch.to_lowercase());
        }
    }
    key
}

/// Virtual ids of the winning entry per VOD title: the most recently added one
/// (ties: better quality, then the lowest id for stability). Titles without a
/// usable key are never deduplicated.
fn vod_title_winners(
    xtream_path: &Path,
    index_path: &Path,
    item_filter: &XtreamItemFilter,
) -> Result<HashSet<u32>, TuliproxError> {
    let mut reader = open_playlist_reader::<u32, XtreamPlaylistItem, u32>(
        xtream_path,
        index_path,
        Some("Sorted index error, falling back to unsorted"),
    )?;
    // normalized title -> (last_modified, quality rank, virtual id)
    let mut best: HashMap<String, (u64, u8, u32)> = HashMap::new();
    for entry in &mut reader {
        let item = match entry {
            Ok((_, item)) => item,
            Err(err) => {
                error!("Skipping unreadable Xtream playlist entry: {err}");
                continue;
            }
        };
        if !item_filter.matches(&item) {
            continue;
        }
        let raw = if item.name.is_empty() { item.title.as_ref() } else { item.name.as_ref() };
        let key = vod_title_dedup_key(raw);
        if key.is_empty() {
            continue;
        }
        let added = item
            .additional_properties
            .as_ref()
            .and_then(StreamProperties::get_last_modified)
            .unwrap_or(0);
        let rank = quality_rank(raw);
        let id = item.virtual_id.get();
        match best.entry(key) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert((added, rank, id));
            }
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                let (best_added, best_rank, best_id) = *entry.get();
                if added > best_added
                    || (added == best_added && (rank > best_rank || (rank == best_rank && id < best_id)))
                {
                    entry.insert((added, rank, id));
                }
            }
        }
    }
    Ok(best.into_values().map(|(_, _, id)| id).collect())
}

impl XtreamPlaylistIterator {
    fn empty() -> Self {
        // Ghost Channel pattern
        // When you immediately drop the sender with `_`, the channel is closed and receiver gets None.
        let (_tx, rx) = mpsc::channel::<Result<(XtreamPlaylistItem, bool), TuliproxError>>(1);
        Self { inner: LockedReceiverStream::new_empty(rx) }
    }

    pub async fn new(
        cluster: XtreamCluster,
        app_config: &AppConfig,
        target: &ConfigTarget,
        category_id: Option<u32>,
        user: &ProxyUserCredentials,
    ) -> Result<Self, TuliproxError> {
        // TODO use playlist memory cache and keep sorted
        if !is_cluster_allowed_for_user(user, cluster) {
            return Ok(Self::empty());
        }

        debug_assert!(target.get_xtream_output().is_some());
        let config = app_config.config.load();
        if let Some(storage_path) = xtream_get_storage_path(&config, target.name.as_str()) {
            let xtream_path = xtream_get_file_path(&storage_path, cluster);
            if !xtream_path.exists() {
                return Err(TuliproxError::Config(format!("No {cluster} entries found for target {}", target.name)));
            }
            // One read lock, shared by the stream (LockedReceiverStream) and the background reader.
            // A second read lock on the same path would deadlock behind a queued writer.
            let file_lock = Arc::new(app_config.file_locks.read_lock(&xtream_path).await);
            let bg_lock = Arc::clone(&file_lock);

            let item_filter = XtreamItemFilter::new(&config, cluster, category_id, user).await;

            let xtream_path = xtream_path.clone();
            let index_path = get_file_path_for_db_index(&xtream_path);
            let (tx, rx) = mpsc::channel::<Result<(XtreamPlaylistItem, bool), TuliproxError>>(256);

            let xtream_path_for_log = xtream_path.clone();
            let join_error_tx = tx.clone();
            let handle = task::spawn_blocking(move || {
                let _guard = bg_lock;
                // RM-RAIL-TITULOS (02/12/2026): el player construye «Añadido Recientemente»
                // con la lista completa de get_vod_streams; la misma película (copias
                // 4K/FHD/HD o fichas repetidas por bibliotecas solapadas, p. ej. Estrenos
                // dentro de Películas) aparecía varias veces y parecía otra película.
                // En VOD cada título normalizado se emite una sola vez; Live y Series sin cambios.
                let dedupe_titles = cluster == XtreamCluster::Video;

                if dedupe_titles {
                    let winners =
                        match vod_title_winners(&xtream_path, &index_path, &item_filter) {
                            Ok(winners) => winners,
                            Err(err) => {
                                error!(
                                    "Failed to collect VOD title winners for {}: {err}",
                                    xtream_path.display()
                                );
                                let _ = tx.blocking_send(Err(err));
                                return;
                            }
                        };
                    let reader = match open_playlist_reader::<u32, XtreamPlaylistItem, u32>(
                        &xtream_path,
                        &index_path,
                        Some("Sorted index error, falling back to unsorted"),
                    ) {
                        Ok(reader) => reader,
                        Err(err) => {
                            error!(
                                "Failed to open Xtream playlist DB {} (cluster {cluster}): {err}",
                                xtream_path.display()
                            );
                            let _ = tx.blocking_send(Err(err));
                            return;
                        }
                    };

                    let mut pending: Option<XtreamPlaylistItem> = None;
                    for entry in reader {
                        let item = match entry {
                            Ok((_, item)) => item,
                            Err(err) => {
                                error!("Skipping unreadable Xtream playlist entry: {err}");
                                continue;
                            }
                        };

                        if !item_filter.matches(&item) || !winners.contains(&item.virtual_id.get()) {
                            continue;
                        }

                        if let Some(prev) = pending.replace(item) {
                            if tx.blocking_send(Ok((prev, true))).is_err() {
                                return;
                            }
                        }
                    }

                    if let Some(last) = pending {
                        let _ = tx.blocking_send(Ok((last, false)));
                    }
                    return;
                }

                let reader = match open_playlist_reader::<u32, XtreamPlaylistItem, u32>(
                    &xtream_path,
                    &index_path,
                    Some("Sorted index error, falling back to unsorted"),
                ) {
                    Ok(reader) => reader,
                    Err(err) => {
                        error!(
                            "Failed to open Xtream playlist DB {} (cluster {cluster}): {err}",
                            xtream_path.display()
                        );
                        let _ = tx.blocking_send(Err(err));
                        return;
                    }
                };

                let mut pending: Option<XtreamPlaylistItem> = None;
                for entry in reader {
                    let item = match entry {
                        Ok((_, item)) => item,
                        Err(err) => {
                            error!("Skipping unreadable Xtream playlist entry: {err}");
                            continue;
                        }
                    };

                    if !item_filter.matches(&item) {
                        continue;
                    }

                    if let Some(prev) = pending.replace(item) {
                        if tx.blocking_send(Ok((prev, true))).is_err() {
                            return;
                        }
                    }
                }

                if let Some(last) = pending {
                    let _ = tx.blocking_send(Ok((last, false)));
                }
            });
            tokio::spawn(async move {
                if let Err(err) = handle.await {
                    error!(
                        "Xtream playlist iterator task failed for {} (cluster {cluster}): {err}",
                        xtream_path_for_log.display()
                    );
                    let _ = join_error_tx
                        .send(Err(TuliproxError::RepositoryXtream(format!(
                            "Xtream playlist iterator task failed for {}: {err}",
                            xtream_path_for_log.display()
                        ))))
                        .await;
                }
            });

            Ok(Self { inner: LockedReceiverStream::new_shared(rx, file_lock) })
        } else {
            Err(TuliproxError::Config(format!("Failed to find xtream storage for target {}", target.name)))
        }
    }
}

/// Single item lookup of one user's Xtream output.
///
/// The `HDHomeRun` tuner endpoints resolve the guide numbers they find in the target guide index
/// with this instead of walking the playlists. It answers with the same item the iterators publish,
/// and the bouquet and content filter of every cluster are prepared once for all the candidates of
/// one request.
pub struct XtreamUserItemLookup<'a> {
    app_config: &'a Arc<AppConfig>,
    playlists: &'a PlaylistStorageState,
    target: &'a ConfigTarget,
    /// Filters of the requested clusters this user may watch.
    filters: Vec<XtreamItemFilter>,
}

impl<'a> XtreamUserItemLookup<'a> {
    pub async fn new(
        app_config: &'a Arc<AppConfig>,
        playlists: &'a PlaylistStorageState,
        target: &'a ConfigTarget,
        user: &ProxyUserCredentials,
        clusters: &[XtreamCluster],
    ) -> Self {
        let config = app_config.config.load();
        let mut filters = Vec::with_capacity(clusters.len());
        for &cluster in clusters {
            if is_cluster_allowed_for_user(user, cluster) {
                filters.push(XtreamItemFilter::new(&config, cluster, None, user).await);
            }
        }
        Self { app_config, playlists, target, filters }
    }

    /// The item the output publishes for `stream_id` in `cluster`, or `None` when the cluster is
    /// not served to this user, the playlist does not hold the id, or this user's filters exclude it.
    pub async fn get(&self, stream_id: u32, cluster: XtreamCluster) -> Option<XtreamPlaylistItem> {
        let filter = self.filters.iter().find(|filter| filter.cluster == cluster)?;
        match xtream_get_item_for_stream_id(stream_id, self.app_config, self.playlists, self.target, Some(cluster))
            .await
        {
            Ok(item) => filter.matches(&item).then_some(item),
            Err(err) => {
                log::debug!("No xtream playlist item {stream_id} in {cluster} for target {}: {err}", self.target.name);
                None
            }
        }
    }
}

impl Stream for XtreamPlaylistIterator {
    type Item = Result<(XtreamPlaylistItem, bool), TuliproxError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

type XtreamJsonStream = Pin<Box<dyn Stream<Item = Result<(String, bool), TuliproxError>> + Send>>;

pub struct XtreamPlaylistJsonIterator {
    inner: XtreamJsonStream,
}

impl XtreamPlaylistJsonIterator {
    pub async fn new(
        cluster: XtreamCluster,
        app_config: &Arc<AppConfig>,
        target: &ConfigTarget,
        category_id: Option<u32>,
        user: &ProxyUserCredentials,
    ) -> Result<Self, TuliproxError> {
        let xtream_output = target.get_xtream_output().ok_or_else(|| {
            TuliproxError::Config(format!("Unexpected: xtream output required for target {}", target.name))
        })?;
        if !is_cluster_allowed_for_user(user, cluster) {
            return Ok(Self { inner: Box::pin(futures::stream::empty()) });
        }
        let encrypt_secret = app_config.get_encrypt_secret();
        let options = Arc::new(xtream_mapping_option_from_target_options(
            target,
            xtream_output,
            app_config,
            user,
            encrypt_secret,
        )?);
        let raw = XtreamPlaylistIterator::new(cluster, app_config, target, category_id, user).await?;
        let inner = raw.then(move |entry| {
            let options = Arc::clone(&options);
            async move {
                let (item, has_next) = entry?;
                prepare_xtream_resource_hosts(&item, &options).await;
                let json = serde_json::to_string(&item.to_document(&options))
                    .map_err(|error| TuliproxError::RepositoryXtream(error.to_string()))?;
                Ok((json, has_next))
            }
        });
        Ok(Self { inner: Box::pin(inner) })
    }
}

impl Stream for XtreamPlaylistJsonIterator {
    type Item = Result<(String, bool), TuliproxError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::{is_cluster_allowed_for_user, vod_title_dedup_key, XtreamItemFilter, XtreamPlaylistIterator};
    use crate::{
        bplustree::BPlusTree,
        test_config::{app_config_in, target_with_output, xtream_playlist_item},
        xtream_get_file_path, xtream_get_storage_path, LockedReceiverStream,
    };
    use futures::{poll, StreamExt};
    use shared::{
        model::{
            ClusterFlags, PlaylistItemType, StreamProperties, VideoStreamProperties, VirtualId, XtreamCluster,
            XtreamPlaylistItem,
        },
        utils::Internable,
    };
    use std::time::Duration;
    use tokio::{sync::mpsc, time::timeout};
    use tuliprox_core::model::{ProxyUserCredentials, TargetOutput, XtreamTargetFlagsSet, XtreamTargetOutput};

    #[test]
    fn cluster_guard_respects_user_cluster_flags() {
        let mut user = ProxyUserCredentials::default();
        user.output_clusters = ClusterFlags::Live | ClusterFlags::Series;

        assert!(is_cluster_allowed_for_user(&user, XtreamCluster::Live));
        assert!(!is_cluster_allowed_for_user(&user, XtreamCluster::Video));
        assert!(is_cluster_allowed_for_user(&user, XtreamCluster::Series));
    }

    #[test]
    fn matches_filters_applies_user_content_filter() {
        let make_item = |group: &str| XtreamPlaylistItem {
            virtual_id: VirtualId::new(1),
            provider_id: 1,
            name: "name".intern(),
            logo: "".intern(),
            logo_small: "".intern(),
            group: group.intern(),
            title: "title".intern(),
            parent_code: "".intern(),
            rec: "".intern(),
            url: "http://example.test/live.ts".intern(),
            epg_channel_id: None,
            xtream_cluster: XtreamCluster::Live,
            additional_properties: None,
            item_type: PlaylistItemType::Live,
            category_id: 1,
            input_name: "input".intern(),
            channel_no: 0,
            source_ordinal: 0,
            input_stream_id: "1".intern(),
            upstream_user_agent: None,
        };
        let filter = std::sync::Arc::new(
            shared::foundation::get_filter(r#"NOT Group ~ "^VIP.*""#, None).expect("filter parses"),
        );

        let without_filter = XtreamItemFilter { cluster: XtreamCluster::Live, filter_ids: None, user_filter: None };
        let with_filter =
            XtreamItemFilter { cluster: XtreamCluster::Live, filter_ids: None, user_filter: Some(filter) };

        // no filter: everything passes
        assert!(without_filter.matches(&make_item("VIP Sports")));
        // filter hides matching groups, keeps the rest
        assert!(!with_filter.matches(&make_item("VIP Sports")));
        assert!(with_filter.matches(&make_item("News")));
    }

    #[tokio::test]
    async fn empty_iterator_yields_no_items() {
        let mut iter = XtreamPlaylistIterator::empty();
        assert!(iter.next().await.is_none());
    }

    #[tokio::test]
    async fn iterator_forwards_one_storage_error_then_ends() {
        let (tx, rx) = mpsc::channel(2);
        let item = XtreamPlaylistItem {
            virtual_id: VirtualId::new(1),
            provider_id: 1,
            name: "name".intern(),
            logo: "".intern(),
            logo_small: "".intern(),
            group: "group".intern(),
            title: "title".intern(),
            parent_code: "".intern(),
            rec: "".intern(),
            url: "http://example.test/live.ts".intern(),
            epg_channel_id: None,
            xtream_cluster: XtreamCluster::Live,
            additional_properties: None,
            item_type: PlaylistItemType::Live,
            category_id: 1,
            input_name: "input".intern(),
            channel_no: 0,
            source_ordinal: 0,
            input_stream_id: "1".intern(),
            upstream_user_agent: None,
        };
        assert!(tx.send(Ok((item, true))).await.is_ok());
        assert!(tx.send(Err(shared::error::TuliproxError::RepositoryXtream("corrupt page"))).await.is_ok());
        drop(tx);

        let mut iterator = XtreamPlaylistIterator { inner: LockedReceiverStream::new_empty(rx) };
        assert!(iterator.next().await.is_some_and(|entry| entry.is_ok()));
        assert!(iterator.next().await.is_some_and(|entry| entry.is_err()));
        assert!(iterator.next().await.is_none());
    }

    /// The iterator holds one read lock shared by its stream and its producer. The
    /// old shape took two on the same path, which deadlocked behind a queued writer.
    #[tokio::test]
    async fn iterator_holds_one_shared_read_lock_until_it_is_dropped() {
        let temp = tempfile::tempdir().expect("temp dir should be created");
        let app_config = app_config_in(temp.path());
        let target = target_with_output(
            "lock-target",
            TargetOutput::Xtream(XtreamTargetOutput { flags: XtreamTargetFlagsSet::new(), trakt: None, filter: None }),
        );
        let storage_path = xtream_get_storage_path(&app_config.config.load(), &target.name).expect("storage path");
        let xtream_path = xtream_get_file_path(&storage_path, XtreamCluster::Live);
        std::fs::create_dir_all(xtream_path.parent().expect("parent dir")).expect("storage dir should be created");
        // More entries than the channel depth: the producer is still active while nothing is consumed.
        let mut tree = BPlusTree::new();
        for id in 1..=400u32 {
            tree.insert(id, xtream_playlist_item(id));
        }
        tree.store(&xtream_path).expect("xtream playlist should persist");

        let mut iterator = XtreamPlaylistIterator::new(
            XtreamCluster::Live,
            &app_config,
            &target,
            None,
            &ProxyUserCredentials::default(),
        )
        .await
        .expect("iterator should open");
        assert!(iterator.next().await.is_some_and(|entry| entry.is_ok()));

        let mut write = Box::pin(app_config.file_locks.write_lock(&xtream_path));
        assert!(poll!(&mut write).is_pending(), "writer must wait while the iterator is alive");

        drop(iterator);
        let guard = timeout(Duration::from_secs(5), write)
            .await
            .expect("queued writer must complete once iterator and producer are gone");
        drop(guard);
        assert!(app_config.file_locks.try_write_lock(&xtream_path).await.is_ok(), "no read guard may be left behind");
    }

    #[test]
    fn vod_title_key_collapses_quality_variants_and_folds_ascii() {
        assert_eq!(vod_title_dedup_key("Miedo (2026) [4K]"), vod_title_dedup_key("miedo 2026 FHD"));
        assert_eq!(vod_title_dedup_key("Miedo 2026 1080p"), vod_title_dedup_key("Miedo (2026)"));
        assert_ne!(vod_title_dedup_key("Coco 2024"), vod_title_dedup_key("Coco 2017"));
        assert_eq!(vod_title_dedup_key("4K"), "");
    }

    fn vod_playlist_item(id: u32, name: &str, group: &str, added: u64) -> XtreamPlaylistItem {
        let mut item = xtream_playlist_item(id);
        item.name = name.intern();
        item.title = name.intern();
        item.group = group.intern();
        item.xtream_cluster = XtreamCluster::Video;
        item.item_type = PlaylistItemType::Video;
        item.url = format!("http://example.test/movie/{id}.mkv").intern();
        item.additional_properties = Some(StreamProperties::Video(Box::new(VideoStreamProperties {
            added: added.to_string().intern(),
            ..VideoStreamProperties::default()
        })));
        item
    }

    /// RM-RAIL-TITULOS: the same movie through two libraries (Estrenos/Películas) or
    /// quality copies must reach the player once. The winner is the most recently added.
    #[tokio::test]
    async fn vod_iterator_emits_each_title_once_keeping_the_most_recent() {
        let temp = tempfile::tempdir().expect("temp dir should be created");
        let app_config = app_config_in(temp.path());
        let target = target_with_output(
            "rail-target",
            TargetOutput::Xtream(XtreamTargetOutput { flags: XtreamTargetFlagsSet::new(), trakt: None, filter: None }),
        );
        let storage_path = xtream_get_storage_path(&app_config.config.load(), &target.name).expect("storage path");
        let xtream_path = xtream_get_file_path(&storage_path, XtreamCluster::Video);
        std::fs::create_dir_all(xtream_path.parent().expect("parent dir")).expect("storage dir should be created");
        let mut tree = BPlusTree::new();
        // 1: 4K copy via Estrenos, added earlier; 2: FHD copy via Películas, newest;
        // 3: unrelated movie; 4: same title as 3 with older added date.
        tree.insert(1, vod_playlist_item(1, "Miedo (2026) [4K]", "Estrenos", 100));
        tree.insert(2, vod_playlist_item(2, "Miedo FHD", "Películas", 200));
        tree.insert(3, vod_playlist_item(3, "Otra", "Películas", 50));
        tree.insert(4, vod_playlist_item(4, "Otra HD", "Estrenos", 40));
        tree.store(&xtream_path).expect("xtream playlist should persist");

        let mut iterator = XtreamPlaylistIterator::new(
            XtreamCluster::Video,
            &app_config,
            &target,
            None,
            &ProxyUserCredentials::default(),
        )
        .await
        .expect("iterator should open");

        let mut names = Vec::new();
        while let Some(entry) = iterator.next().await {
            let (item, _) = entry.expect("stream item");
            names.push(item.name.to_string());
        }
        assert_eq!(names, vec!["Miedo FHD", "Otra"]);
    }
}

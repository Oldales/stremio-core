use stremio_core::{
    constants::{
        CONTENT_SETTINGS_STORAGE_KEY, DISMISSED_EVENTS_STORAGE_KEY, LIBRARY_RECENT_STORAGE_KEY,
        LIBRARY_STORAGE_KEY, NOTIFICATIONS_STORAGE_KEY, PROFILE_STORAGE_KEY,
        REMOTE_CONFIG_STORAGE_KEY, SEARCH_HISTORY_STORAGE_KEY, STREAMING_SERVER_URLS_STORAGE_KEY,
        STREAMS_STORAGE_KEY, STREAM_PRESETS_STORAGE_KEY,
    },
    runtime::EnvError,
    types::{
        content_settings::ContentSettingsBucket,
        events::DismissedEventsBucket,
        library::LibraryBucket,
        notifications::NotificationsBucket,
        profile::{Profile, UID},
        remote_config::RemoteConfigBucket,
        search_history::SearchHistoryBucket,
        server_urls::ServerUrlsBucket,
        stream_presets::StreamPresetsBucket,
        streams::StreamsBucket,
    },
};

/// Result of assembling all localStorage buckets on web startup with universal UID isolation.
/// Mirrors `TrackBSpec.lean` §8 (`initStorageBuckets`).
pub struct RecoveredStorage {
    pub profile: Profile,
    pub library: LibraryBucket,
    pub streams_bucket: StreamsBucket,
    pub content_settings_bucket: ContentSettingsBucket,
    pub stream_presets_bucket: StreamPresetsBucket,
    pub server_urls_bucket: ServerUrlsBucket,
    pub notifications_bucket: NotificationsBucket,
    pub search_history_bucket: SearchHistoryBucket,
    pub dismissed_events_bucket: DismissedEventsBucket,
    pub remote_config_bucket: Option<RemoteConfigBucket>,
    pub profile_recovered: bool,
    pub mismatched_library_keys: Vec<&'static str>,
    pub recovered_keys: Vec<String>,
}

/// Recovers an `installation_id` read from `localStorage`.
/// Missing or corrupt (`EnvError::Serde` / read failure) falls back to `make_fresh()` so startup
/// never aborts on bad JSON (`"{"`, `"null"`, wrong type).
pub fn recover_installation_id(
    read: Result<Option<String>, EnvError>,
    make_fresh: impl FnOnce() -> String,
) -> (String, bool) {
    match read {
        Ok(Some(id)) if !id.is_empty() => (id, false),
        Ok(_) => (make_fresh(), false),
        Err(_) => (make_fresh(), true),
    }
}

/// Assembles all web startup buckets while enforcing the invariant that EVERY uid-scoped bucket
/// has `bucket.uid == profile.uid()`. Any bucket belonging to a different user (e.g. after a
/// corrupt `profile` was reset to default) is dropped instead of being paired with the wrong profile.
#[allow(clippy::too_many_arguments)]
pub fn assemble_recovered_buckets(
    init_recovered_keys: Vec<&'static str>,
    profile: (Option<Profile>, bool),
    recent_bucket: (Option<LibraryBucket>, bool),
    other_bucket: (Option<LibraryBucket>, bool),
    streams_bucket: (Option<StreamsBucket>, bool),
    content_settings_bucket: (Option<ContentSettingsBucket>, bool),
    stream_presets_bucket: (Option<StreamPresetsBucket>, bool),
    server_urls_bucket: (Option<ServerUrlsBucket>, bool),
    notifications_bucket: (Option<NotificationsBucket>, bool),
    search_history_bucket: (Option<SearchHistoryBucket>, bool),
    dismissed_events_bucket: (Option<DismissedEventsBucket>, bool),
    remote_config_bucket: (Option<RemoteConfigBucket>, bool),
    default_server_urls: impl FnOnce(UID) -> ServerUrlsBucket,
    default_notifications: impl FnOnce(UID) -> NotificationsBucket,
) -> RecoveredStorage {
    let mut recovered_keys: Vec<String> = init_recovered_keys
        .into_iter()
        .map(str::to_owned)
        .collect();
    let mut record = |key: &'static str, recovered: bool| {
        if recovered && !recovered_keys.iter().any(|existing| existing == key) {
            recovered_keys.push(key.to_owned());
        }
    };

    record(PROFILE_STORAGE_KEY, profile.1);
    record(LIBRARY_RECENT_STORAGE_KEY, recent_bucket.1);
    record(LIBRARY_STORAGE_KEY, other_bucket.1);
    record(STREAMS_STORAGE_KEY, streams_bucket.1);
    record(CONTENT_SETTINGS_STORAGE_KEY, content_settings_bucket.1);
    record(STREAM_PRESETS_STORAGE_KEY, stream_presets_bucket.1);
    record(STREAMING_SERVER_URLS_STORAGE_KEY, server_urls_bucket.1);
    record(NOTIFICATIONS_STORAGE_KEY, notifications_bucket.1);
    record(SEARCH_HISTORY_STORAGE_KEY, search_history_bucket.1);
    record(DISMISSED_EVENTS_STORAGE_KEY, dismissed_events_bucket.1);
    record(REMOTE_CONFIG_STORAGE_KEY, remote_config_bucket.1);

    let profile_recovered = profile.1;
    let profile = profile.0.unwrap_or_default();
    let uid = profile.uid();

    let mut mismatched_library_keys = Vec::new();
    let mut library = LibraryBucket::new(uid.clone(), vec![]);
    if let Some(bucket) = recent_bucket.0 {
        if bucket.uid == uid {
            library.merge_bucket(bucket);
        } else {
            mismatched_library_keys.push(LIBRARY_RECENT_STORAGE_KEY);
        }
    }
    if let Some(bucket) = other_bucket.0 {
        if bucket.uid == uid {
            library.merge_bucket(bucket);
        } else {
            mismatched_library_keys.push(LIBRARY_STORAGE_KEY);
        }
    }

    let streams_bucket = streams_bucket
        .0
        .filter(|bucket| bucket.uid == uid)
        .unwrap_or_else(|| StreamsBucket::new(uid.clone()));
    let content_settings_bucket = content_settings_bucket
        .0
        .filter(|bucket| bucket.uid == uid)
        .unwrap_or_else(|| ContentSettingsBucket::new(uid.clone()));
    let stream_presets_bucket = stream_presets_bucket
        .0
        .filter(|bucket| bucket.uid == uid)
        .unwrap_or_else(|| StreamPresetsBucket::new(uid.clone()));
    let server_urls_bucket = server_urls_bucket
        .0
        .filter(|bucket| bucket.uid == uid)
        .unwrap_or_else(|| default_server_urls(uid.clone()));
    let notifications_bucket = notifications_bucket
        .0
        .filter(|bucket| bucket.uid == uid)
        .unwrap_or_else(|| default_notifications(uid.clone()));
    let search_history_bucket = search_history_bucket
        .0
        .filter(|bucket| bucket.uid == uid)
        .unwrap_or_else(|| SearchHistoryBucket::new(uid.clone()));
    let dismissed_events_bucket = dismissed_events_bucket
        .0
        .filter(|bucket| bucket.uid == uid)
        .unwrap_or_else(|| DismissedEventsBucket::new(uid.clone()));

    RecoveredStorage {
        profile,
        library,
        streams_bucket,
        content_settings_bucket,
        stream_presets_bucket,
        server_urls_bucket,
        notifications_bucket,
        search_history_bucket,
        dismissed_events_bucket,
        remote_config_bucket: remote_config_bucket.0,
        profile_recovered,
        mismatched_library_keys,
        recovered_keys,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use std::collections::HashMap;
    use stremio_core::types::library::LibraryItem;

    fn sample_item(id: &str) -> LibraryItem {
        LibraryItem {
            id: id.to_owned(),
            name: id.to_owned(),
            r#type: "movie".to_owned(),
            poster: None,
            poster_shape: Default::default(),
            removed: false,
            temp: false,
            ctime: None,
            mtime: Default::default(),
            state: Default::default(),
            behavior_hints: Default::default(),
        }
    }

    fn make_server_urls(uid: UID) -> ServerUrlsBucket {
        ServerUrlsBucket {
            uid,
            items: HashMap::new(),
        }
    }

    fn make_notifications(uid: UID) -> NotificationsBucket {
        NotificationsBucket {
            uid,
            items: HashMap::new(),
            last_updated: None,
            created: Utc::now(),
        }
    }

    #[test]
    fn corrupt_installation_id_json_recovers_fresh_id() {
        for raw in ["{", "null", "123", "[]"] {
            let parsed: Result<Option<String>, EnvError> =
                serde_json::from_str::<String>(raw)
                    .map(Some)
                    .map_err(EnvError::from);
            assert!(parsed.is_err(), "expected {raw:?} to fail deserialization");
            let (id, recovered) = recover_installation_id(parsed, || "fresh_hex_id".to_owned());
            assert_eq!(id, "fresh_hex_id");
            assert!(recovered, "corrupt {raw:?} must flag recovered");
        }

        let (missing, recovered) = recover_installation_id(Ok(None), || "fresh_hex_id".to_owned());
        assert_eq!(missing, "fresh_hex_id");
        assert!(!recovered);

        let (existing, recovered) =
            recover_installation_id(Ok(Some("abc123".to_owned())), || "fresh_hex_id".to_owned());
        assert_eq!(existing, "abc123");
        assert!(!recovered);
    }

    #[test]
    fn corrupt_profile_drops_all_other_users_buckets_and_preserves_uid_invariant() {
        let user_uid: UID = Some(stremio_core::types::profile::UserId("user_a".to_owned()));
        let recent = LibraryBucket::new(user_uid.clone(), vec![sample_item("tt1")]);
        let other = LibraryBucket::new(user_uid.clone(), vec![sample_item("tt2")]);
        let streams = StreamsBucket::new(user_uid.clone());
        let content_settings = ContentSettingsBucket::new(user_uid.clone());
        let presets = StreamPresetsBucket::new(user_uid.clone());
        let server_urls = make_server_urls(user_uid.clone());
        let notifications = make_notifications(user_uid.clone());
        let search_history = SearchHistoryBucket::new(user_uid.clone());
        let dismissed = DismissedEventsBucket::new(user_uid.clone());

        let out = assemble_recovered_buckets(
            vec!["installation_id"],
            (None, true), // corrupt profile recovered to None
            (Some(recent), false),
            (Some(other), false),
            (Some(streams), false),
            (Some(content_settings), false),
            (Some(presets), false),
            (Some(server_urls), false),
            (Some(notifications), false),
            (Some(search_history), false),
            (Some(dismissed), false),
            (None, false),
            make_server_urls,
            make_notifications,
        );

        assert!(out.profile_recovered);
        assert_eq!(out.profile.uid(), None);
        assert!(out.library.items.is_empty());
        assert_eq!(out.library.uid, None);
        assert_eq!(out.streams_bucket.uid, None);
        assert_eq!(out.content_settings_bucket.uid, None);
        assert_eq!(out.stream_presets_bucket.uid, None);
        assert_eq!(out.server_urls_bucket.uid, None);
        assert_eq!(out.notifications_bucket.uid, None);
        assert_eq!(out.search_history_bucket.uid, None);
        assert_eq!(out.dismissed_events_bucket.uid, None);
        assert_eq!(
            out.mismatched_library_keys,
            vec![LIBRARY_RECENT_STORAGE_KEY, LIBRARY_STORAGE_KEY]
        );
        assert_eq!(
            out.recovered_keys,
            vec!["installation_id".to_owned(), PROFILE_STORAGE_KEY.to_owned()]
        );
    }

    #[test]
    fn matching_uid_library_and_buckets_are_preserved() {
        let recent = LibraryBucket::new(None, vec![sample_item("tt_guest")]);
        let out = assemble_recovered_buckets(
            vec![],
            (Some(Profile::default()), false),
            (Some(recent), false),
            (None, false),
            (None, true), // only streams was corrupt
            (None, false),
            (None, false),
            (None, false),
            (None, false),
            (None, false),
            (None, false),
            (None, false),
            make_server_urls,
            make_notifications,
        );

        assert!(!out.profile_recovered);
        assert_eq!(out.library.uid, None);
        assert!(out.library.items.contains_key("tt_guest"));
        assert!(out.mismatched_library_keys.is_empty());
        assert_eq!(out.recovered_keys, vec![STREAMS_STORAGE_KEY.to_owned()]);
    }
}

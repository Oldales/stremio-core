use std::any::Any;
use std::collections::HashMap;

use chrono::{TimeZone, Utc};
use futures::future;
use stremio_derive::Model;
use url::Url;

use crate::{
    constants::{META_RESOURCE_NAME, STREAM_RESOURCE_NAME},
    models::{
        catalogs_with_extra::{CatalogsWithExtra, Selected as CatalogsSelected},
        common::Loadable,
        ctx::Ctx,
        player::{Player, Selected as PlayerSelected},
        streaming_server::{PlaybackDevice, StreamingServer},
    },
    runtime::{
        msg::{
            Action, ActionCatalogsWithExtra, ActionLoad, ActionPlayer, ActionStreamingServer,
            Internal, Msg,
        },
        EnvError, EnvFutureExt, Runtime, RuntimeAction, TryEnvFuture, Update,
    },
    types::{
        addon::{
            Descriptor, Manifest, ManifestCatalog, ManifestExtra, ManifestResource,
            ResourcePath, ResourceRequest, ResourceResponse,
        },
        library::{LibraryBucket, LibraryItem},
        profile::{Auth, AuthKey, GDPRConsent, Profile, User},
        resource::{
            MetaItem, MetaItemPreview, SeriesInfo, Stream, StreamBehaviorHints, StreamProxyHeaders,
            StreamSource, Video,
        },
        streaming_server::{
            DeviceInfo, NetworkInfo, Settings as StreamingServerSettings, SettingsResponse,
        },
        streams::ConvertedStreamSource,
    },
    unit_tests::{default_fetch_handler, Request, TestEnv, FETCH_HANDLER},
};

fn test_user(id: &str) -> User {
    User {
        id: id.into(),
        email: format!("{id}@test.local"),
        last_modified: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
        date_registered: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
        gdpr_consent: GDPRConsent {
            tos: true,
            privacy: true,
            marketing: false,
            from: Some("tests".to_owned()),
        },
        ..Default::default()
    }
}

fn test_addon(url: &str, id: &str) -> Descriptor {
    Descriptor {
        transport_url: Url::parse(url).unwrap(),
        manifest: Manifest {
            id: id.to_owned(),
            version: semver::Version::new(1, 0, 0),
            name: id.to_owned(),
            contact_email: None,
            description: None,
            logo: None,
            background: None,
            types: vec!["movie".to_owned(), "series".to_owned()],
            resources: vec![
                ManifestResource::Short(META_RESOURCE_NAME.to_owned()),
                ManifestResource::Short(STREAM_RESOURCE_NAME.to_owned()),
                ManifestResource::Short("catalog".to_owned()),
            ],
            id_prefixes: None,
            catalogs: vec![
                ManifestCatalog {
                    id: "cat0".to_owned(),
                    r#type: "movie".to_owned(),
                    name: Some("Cat 0".to_owned()),
                    extra: ManifestExtra::Full { props: vec![] },
                },
                ManifestCatalog {
                    id: "cat1".to_owned(),
                    r#type: "movie".to_owned(),
                    name: Some("Cat 1".to_owned()),
                    extra: ManifestExtra::Full { props: vec![] },
                },
            ],
            addon_catalogs: vec![],
            behavior_hints: Default::default(),
        },
        flags: Default::default(),
    }
}

#[test]
fn f2_unmark_resets_flagged_watched_for_rewatch() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");
    let mut item = LibraryItem {
        id: "tt_movie".to_owned(),
        name: "Movie".to_owned(),
        r#type: "movie".to_owned(),
        poster: None,
        poster_shape: Default::default(),
        removed: false,
        temp: false,
        ctime: None,
        mtime: Default::default(),
        state: Default::default(),
        behavior_hints: Default::default(),
    };
    item.state.times_watched = 1;
    item.state.flagged_watched = 1;

    item.mark_as_watched::<TestEnv>(false);
    assert_eq!(item.state.times_watched, 0);
    assert_eq!(item.state.flagged_watched, 0);
}

#[test]
fn f2_ended_and_credits_completion_align_without_double_count() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");

    #[derive(Model, Default, Clone, Debug)]
    #[model(TestEnv)]
    struct TestModel {
        ctx: Ctx,
        player: Player,
    }

    fn fetch_handler(request: Request) -> TryEnvFuture<Box<dyn Any + Send>> {
        match request {
            Request { url, .. } if url.ends_with("/meta/movie/tt_m1.json") => future::ok(Box::new(
                ResourceResponse::Meta {
                    meta: MetaItem {
                        preview: MetaItemPreview {
                            id: "tt_m1".to_owned(),
                            r#type: "movie".to_owned(),
                            name: "Movie 1".to_owned(),
                            ..Default::default()
                        },
                        videos: vec![],
                    },
                },
            )
                as Box<dyn Any + Send>)
            .boxed_env(),
            Request { url, .. } if url.ends_with("/meta/series/tt_s1.json") => {
                future::ok(Box::new(ResourceResponse::Meta {
                    meta: MetaItem {
                        preview: MetaItemPreview {
                            id: "tt_s1".to_owned(),
                            r#type: "series".to_owned(),
                            name: "Series 1".to_owned(),
                            ..Default::default()
                        },
                        videos: vec![
                            Video {
                                id: "tt_s1:1:1".to_owned(),
                                title: "E1".to_owned(),
                                released: None,
                                overview: None,
                                thumbnail: None,
                                streams: vec![],
                                series_info: Some(SeriesInfo {
                                    season: 1,
                                    episode: 1,
                                }),
                                epg_info: None,
                                trailer_streams: vec![],
                            },
                            Video {
                                id: "tt_s1:1:2".to_owned(),
                                title: "E2".to_owned(),
                                released: None,
                                overview: None,
                                thumbnail: None,
                                streams: vec![],
                                series_info: Some(SeriesInfo {
                                    season: 1,
                                    episode: 2,
                                }),
                                epg_info: None,
                                trailer_streams: vec![],
                            },
                        ],
                    },
                }) as Box<dyn Any + Send>)
                .boxed_env()
            }
            Request { url, .. } if url.contains("/stream/") => future::ok(
                Box::new(ResourceResponse::Streams { streams: vec![] }) as Box<dyn Any + Send>,
            )
            .boxed_env(),
            _ => default_fetch_handler(request),
        }
    }

    *FETCH_HANDLER.write().unwrap() = Box::new(fetch_handler);
    let addon = test_addon("https://addon.test/manifest.json", "addon");
    let mut ctx = Ctx::default();
    ctx.profile.addons = vec![addon];
    ctx.library = LibraryBucket::default();

    let (runtime, _rx) = Runtime::<TestEnv, _>::new(
        TestModel {
            ctx,
            player: Player::default(),
        },
        vec![],
        1000,
    );

    // 1. Movie seeked to 95% (low time_watched, never hit 70%) -> Ended marks watched once + resets offset.
    // Subsequent Unload is idempotent and does not double-count.
    let movie_load = Action::Load(ActionLoad::Player(Box::new(PlayerSelected {
        stream: Stream {
            source: StreamSource::Url {
                url: Url::parse("https://cdn.test/movie.mp4").unwrap(),
            },
            name: None,
            description: None,
            thumbnail: None,
            subtitles: vec![],
            behavior_hints: Default::default(),
        },
        stream_request: Some(ResourceRequest {
            base: Url::parse("https://addon.test/manifest.json").unwrap(),
            path: ResourcePath::without_extra(STREAM_RESOURCE_NAME, "movie", "tt_m1"),
        }),
        meta_request: Some(ResourceRequest {
            base: Url::parse("https://addon.test/manifest.json").unwrap(),
            path: ResourcePath::without_extra(META_RESOURCE_NAME, "movie", "tt_m1"),
        }),
        subtitles_path: None,
    })));
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: movie_load,
        });
    });
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Seek {
                time: 950_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Ended),
        });
    });
    {
        let model = runtime.model().unwrap();
        let item = model.ctx.library.items.get("tt_m1").expect("flushed on Ended");
        assert_eq!(item.state.times_watched, 1);
        assert_eq!(item.state.flagged_watched, 1);
        assert_eq!(item.state.time_offset, 0);
    }
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Unload,
        });
    });
    {
        let model = runtime.model().unwrap();
        let item = model.ctx.library.items.get("tt_m1").unwrap();
        assert_eq!(item.state.times_watched, 1, "Unload after Ended must not double-count");
    }

    // 2. Series E1 seeked past 90% and Unloaded without hitting 70% -> marks E1 bit & advances to E2 at 1ms.
    let series_load = Action::Load(ActionLoad::Player(Box::new(PlayerSelected {
        stream: Stream {
            source: StreamSource::Url {
                url: Url::parse("https://cdn.test/s1e1.mp4").unwrap(),
            },
            name: None,
            description: None,
            thumbnail: None,
            subtitles: vec![],
            behavior_hints: Default::default(),
        },
        stream_request: Some(ResourceRequest {
            base: Url::parse("https://addon.test/manifest.json").unwrap(),
            path: ResourcePath::without_extra(STREAM_RESOURCE_NAME, "series", "tt_s1:1:1"),
        }),
        meta_request: Some(ResourceRequest {
            base: Url::parse("https://addon.test/manifest.json").unwrap(),
            path: ResourcePath::without_extra(META_RESOURCE_NAME, "series", "tt_s1"),
        }),
        subtitles_path: None,
    })));
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: series_load,
        });
    });
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Seek {
                time: 950_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Unload,
        });
    });
    {
        let model = runtime.model().unwrap();
        let item = model.ctx.library.items.get("tt_s1").unwrap();
        assert_eq!(item.state.video_id.as_deref(), Some("tt_s1:1:2"));
        assert_eq!(item.state.time_offset, 1);
        assert_eq!(item.state.times_watched, 1);
        assert!(item.state.watched.is_some());
    }
}

#[test]
fn f3_profile_switch_isolation_and_addons_loading() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");
    *FETCH_HANDLER.write().unwrap() = Box::new(|_request| {
        future::err(EnvError::Fetch("stubbed".to_owned())).boxed_env()
    });
    let adult_addon = test_addon("https://adult.test/manifest.json", "adult");
    let mut ctx = Ctx::default();
    ctx.profile = Profile {
        auth: Some(Auth {
            key: AuthKey("k1".to_owned()),
            user: test_user("adult_uid"),
        }),
        addons: vec![adult_addon.clone()],
        ..Profile::default()
    };

    // 1. Same-uid PIN unlock keeps addons intact and sets addons_loading = true.
    let effects = <Ctx as Update<TestEnv>>::update(
        &mut ctx,
        &Msg::Internal(Internal::ProfileSwitched {
            auth: Auth {
                key: AuthKey("k1_new".to_owned()),
                user: test_user("adult_uid"),
            },
            master_key: None,
        }),
    );
    assert!(effects.has_changed);
    assert_eq!(ctx.profile.addons, vec![adult_addon.clone()]);
    assert!(ctx.profile.addons_loading);

    // addons_loading must never serialize into localStorage["profile"] JSON.
    let json = serde_json::to_string(&ctx.profile).unwrap();
    assert!(!json.contains("addonsLoading"));

    // 1b. Addon mutations (Install/Upgrade/Uninstall) are rejected with UserAddonsAreLocked while
    //     addons_loading = true — tested while adult_addon IS installed so Upgrade and Uninstall
    //     actually hit the loading guard rather than AddonNotInstalled.
    let gen_during_loading = ctx.addons_generation;
    let second_addon = test_addon("https://second.test/manifest.json", "second");
    let mut upgraded_adult = adult_addon.clone();
    upgraded_adult.manifest.version = semver::Version::new(2, 0, 0);
    for msg in [
        Msg::Internal(Internal::InstallAddon {
            addon: second_addon,
            update_all_profiles: false,
        }),
        Msg::Action(crate::runtime::msg::Action::Ctx(
            crate::runtime::msg::ActionCtx::UpgradeAddon(upgraded_adult),
        )),
        Msg::Internal(Internal::UninstallAddon {
            addon: adult_addon.clone(),
            update_all_profiles: false,
        }),
    ] {
        let mut_effects = <Ctx as Update<TestEnv>>::update(&mut ctx, &msg);
        assert!(ctx.profile.addons_loading);
        assert_eq!(ctx.profile.addons, vec![adult_addon.clone()]);
        assert_eq!(ctx.addons_generation, gen_during_loading);
        assert!(!mut_effects.has_changed);
        let saw_locked_error = mut_effects.into_iter().any(|effect| {
            matches!(
                effect,
                crate::runtime::Effect::Msg(m)
                    if matches!(
                        *m,
                        Msg::Event(crate::runtime::msg::Event::Error {
                            error: crate::models::ctx::CtxError::Other(
                                crate::models::ctx::OtherError::UserAddonsAreLocked
                            ),
                            ..
                        })
                    )
            )
        });
        assert!(
            saw_locked_error,
            "Mutations during addons_loading must emit UserAddonsAreLocked"
        );
    }

    // 2. Different-uid switch (Adult -> Kids) clears addons immediately (no Adult->Kids leak)
    // and keeps addons_loading = true.
    let effects = <Ctx as Update<TestEnv>>::update(
        &mut ctx,
        &Msg::Internal(Internal::ProfileSwitched {
            auth: Auth {
                key: AuthKey("k_kids".to_owned()),
                user: test_user("kids_uid"),
            },
            master_key: Some(AuthKey("k1_new".to_owned())),
        }),
    );
    assert!(effects.has_changed);
    assert!(
        ctx.profile.addons.is_empty(),
        "Adult addons must never leak to Kids"
    );
    assert!(ctx.profile.addons_loading);

    // 3. Stale AddonsAPIResult (previous generation) is silently discarded (no AddonsPulledFromAPI
    //    event to wake bridge waiters early) and keeps addons_loading = true.
    let stale_gen = ctx.addons_generation.saturating_sub(1);
    let stale_effects = <Ctx as Update<TestEnv>>::update(
        &mut ctx,
        &Msg::Internal(Internal::AddonsAPIResult {
            auth_key: AuthKey("k_kids".to_owned()),
            generation: stale_gen,
            result: Ok(vec![adult_addon.clone()]),
        }),
    );
    assert!(
        ctx.profile.addons.is_empty(),
        "Stale pull must not write addons"
    );
    assert!(
        ctx.profile.addons_loading,
        "Stale pull must not prematurely clear addons_loading"
    );
    assert!(!stale_effects.has_changed);
    assert!(
        stale_effects.into_iter().next().is_none(),
        "Stale pull must not emit AddonsPulledFromAPI"
    );

    // 4. Matching AddonsAPIResult Err clears addons_loading AND marks has_changed = true so NewState fires.
    let current_gen = ctx.addons_generation;
    let effects = <Ctx as Update<TestEnv>>::update(
        &mut ctx,
        &Msg::Internal(Internal::AddonsAPIResult {
            auth_key: AuthKey("k_kids".to_owned()),
            generation: current_gen,
            result: Err(crate::models::ctx::CtxError::Env(EnvError::Fetch(
                "offline".to_owned(),
            ))),
        }),
    );
    assert!(!ctx.profile.addons_loading);
    assert!(ctx.profile.addons_locked);
    assert!(
        effects.has_changed,
        "Clearing addons_loading on Err must emit NewState"
    );

    // 4b. Subsequent Ok pull returning identical (empty) addons while addons_loading == false
    //     flips addons_locked true -> false and MUST still emit has_changed = true for NewState.
    let unlock_effects = <Ctx as Update<TestEnv>>::update(
        &mut ctx,
        &Msg::Internal(Internal::AddonsAPIResult {
            auth_key: AuthKey("k_kids".to_owned()),
            generation: current_gen,
            result: Ok(vec![]),
        }),
    );
    assert!(!ctx.profile.addons_locked);
    assert!(
        unlock_effects.has_changed,
        "Flipping addons_locked true -> false must emit NewState even when addons are unchanged"
    );

    // 6. Non-pull generation bumps (PushAddonsToAPI and UserAPIResult overwrites) while
    //    addons_loading = true clear addons_loading via supersede_addons_pull, emit NewState,
    //    and cause superseded pulls to be silently discarded.
    ctx.profile.addons_loading = true;
    let superseded_gen = ctx.addons_generation;
    let push_effects = <Ctx as Update<TestEnv>>::update(
        &mut ctx,
        &Msg::Action(crate::runtime::msg::Action::Ctx(
            crate::runtime::msg::ActionCtx::PushAddonsToAPI,
        )),
    );
    assert!(!ctx.profile.addons_loading);
    assert!(push_effects.has_changed);
    assert!(ctx.addons_generation > superseded_gen);
    let late_effects = <Ctx as Update<TestEnv>>::update(
        &mut ctx,
        &Msg::Internal(Internal::AddonsAPIResult {
            auth_key: AuthKey("k_kids".to_owned()),
            generation: superseded_gen,
            result: Ok(vec![adult_addon.clone()]),
        }),
    );
    assert!(ctx.profile.addons.is_empty());
    assert!(!ctx.profile.addons_loading);
    assert!(!late_effects.has_changed);
    assert!(late_effects.into_iter().next().is_none());

    // 6b. UserAPIResult overwritten with same uid + new auth_key clears addons_loading and bumps gen.
    ctx.profile.addons_loading = true;
    let prev_gen = ctx.addons_generation;
    let same_uid_overwrite = <Ctx as Update<TestEnv>>::update(
        &mut ctx,
        &Msg::Internal(Internal::UserAPIResult {
            request: crate::types::api::APIRequest::GetUser {
                auth_key: AuthKey("k_kids_2".to_owned()),
            },
            result: Ok(test_user("kids_uid")),
            overwritten: true,
        }),
    );
    assert!(!ctx.profile.addons_loading);
    assert!(same_uid_overwrite.has_changed);
    assert!(ctx.addons_generation > prev_gen);

    // 6c. UserAPIResult overwritten with different uid clears addons_loading and bumps gen.
    ctx.profile.addons_loading = true;
    let prev_gen = ctx.addons_generation;
    let diff_uid_overwrite = <Ctx as Update<TestEnv>>::update(
        &mut ctx,
        &Msg::Internal(Internal::UserAPIResult {
            request: crate::types::api::APIRequest::GetUser {
                auth_key: AuthKey("k_other".to_owned()),
            },
            result: Ok(test_user("other_uid")),
            overwritten: true,
        }),
    );
    assert!(!ctx.profile.addons_loading);
    assert!(diff_uid_overwrite.has_changed);
    assert!(ctx.addons_generation > prev_gen);

    // 7. Logout clears addons_loading.
    ctx.profile.addons_loading = true;
    let _ = <Ctx as Update<TestEnv>>::update(&mut ctx, &Msg::Internal(Internal::Logout(false)));
    assert!(!ctx.profile.addons_loading);
}

#[test]
fn f4_direct_http_proxy_skips_when_server_absent_while_torrent_keeps_server_url() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");

    #[derive(Model, Default, Clone, Debug)]
    #[model(TestEnv)]
    struct TestModel {
        ctx: Ctx,
        player: Player,
    }

    let (runtime, _rx) = Runtime::<TestEnv, _>::new(TestModel::default(), vec![], 1000);

    // Direct http(s):// stream with proxyHeaders when streaming server is NOT ready -> raw URL preserved.
    let mut req_headers = HashMap::new();
    req_headers.insert("Referer".to_owned(), "https://ref.test".to_owned());
    let direct_stream = Stream {
        source: StreamSource::Url {
            url: Url::parse("https://cdn.test/video.mp4").unwrap(),
        },
        name: None,
        description: None,
        thumbnail: None,
        subtitles: vec![],
        behavior_hints: StreamBehaviorHints {
            proxy_headers: Some(StreamProxyHeaders {
                request: req_headers,
                response: HashMap::new(),
            }),
            ..Default::default()
        },
    };
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Load(ActionLoad::Player(Box::new(PlayerSelected {
                stream: direct_stream,
                stream_request: None,
                meta_request: None,
                subtitles_path: None,
            }))),
        });
    });
    {
        let model = runtime.model().unwrap();
        let Loadable::Ready((_, converted)) = model.player.stream.as_ref().unwrap() else {
            panic!("expected ready stream");
        };
        assert_eq!(
            converted.source,
            ConvertedStreamSource::Url {
                url: Url::parse("https://cdn.test/video.mp4").unwrap()
            }
        );
        assert!(converted.behavior_hints.proxy_headers.is_some());
    }

    // Torrent stream when streaming server is NOT ready (iOS LAN case) -> MUST still convert with server URL!
    let torrent_stream = Stream {
        source: StreamSource::Torrent {
            info_hash: [0xab; 20],
            file_idx: Some(0),
            announce: vec![],
            file_must_include: vec![],
        },
        name: None,
        description: None,
        thumbnail: None,
        subtitles: vec![],
        behavior_hints: Default::default(),
    };
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Load(ActionLoad::Player(Box::new(PlayerSelected {
                stream: torrent_stream,
                stream_request: None,
                meta_request: None,
                subtitles_path: None,
            }))),
        });
    });
    {
        let model = runtime.model().unwrap();
        assert!(
            matches!(model.player.stream, Some(Loadable::Ready(_))),
            "Torrent must still convert with configured server URL when base_url is None (iOS safety)"
        );
    }
}

#[test]
fn f5_load_range_is_half_open() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");

    #[derive(Model, Default, Clone, Debug)]
    #[model(TestEnv)]
    struct TestModel {
        ctx: Ctx,
        board: CatalogsWithExtra,
    }

    fn fetch_handler(_request: Request) -> TryEnvFuture<Box<dyn Any + Send>> {
        future::ok(Box::new(ResourceResponse::Metas { metas: vec![] }) as Box<dyn Any + Send>)
            .boxed_env()
    }

    *FETCH_HANDLER.write().unwrap() = Box::new(fetch_handler);
    let mut ctx = Ctx::default();
    ctx.profile.settings.board_spotlight.enabled = false;
    ctx.profile.addons = vec![test_addon("https://addon.test/manifest.json", "addon")];
    let (runtime, _rx) = Runtime::<TestEnv, _>::new(
        TestModel {
            ctx,
            board: CatalogsWithExtra::default(),
        },
        vec![],
        1000,
    );

    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Load(ActionLoad::CatalogsWithExtra(CatalogsSelected {
                r#type: None,
                extra: vec![],
            })),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::CatalogsWithExtra(ActionCatalogsWithExtra::LoadRange(0..1)),
        });
    });
    let model = runtime.model().unwrap();
    assert_eq!(model.board.catalogs.len(), 2);
    assert!(
        model.board.catalogs[0][0].content.is_some(),
        "index 0 inside 0..1 must load"
    );
    assert!(
        model.board.catalogs[1][0].content.is_none(),
        "index 1 at exclusive end of 0..1 must NOT load"
    );
}

#[test]
fn f7_failed_update_settings_preserves_server_state_and_ready_reload_is_non_disruptive() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");

    #[derive(Model, Clone, Debug)]
    #[model(TestEnv)]
    struct TestModel {
        ctx: Ctx,
        streaming_server: StreamingServer,
    }

    let settings = StreamingServerSettings {
        app_path: String::new(),
        cache_root: "/cache".to_owned(),
        server_version: "4.20.17".to_owned(),
        cache_size: Some(2_000_000_000.0),
        bt_max_connections: 55,
        bt_handshake_timeout: 20000,
        bt_request_timeout: 4000,
        bt_download_speed_soft_limit: 0.0,
        bt_download_speed_hard_limit: 0.0,
        bt_min_peers_for_stable: 5,
        proxy_streams_enabled: false,
        remote_https: None,
        transcode_profile: None,
    };
    let settings_for_handler = settings.clone();
    *FETCH_HANDLER.write().unwrap() = Box::new(move |request: Request| match request {
        Request { url, method, .. }
            if method == "GET" && url == "http://127.0.0.1:11470/settings" =>
        {
            future::ok(Box::new(SettingsResponse {
                base_url: Url::parse("http://127.0.0.1:11470").unwrap(),
                values: settings_for_handler.clone(),
                options: vec![],
            }) as Box<dyn Any + Send>)
            .boxed_env()
        }
        Request { url, method, .. }
            if method == "POST" && url == "http://127.0.0.1:11470/settings" =>
        {
            future::err(EnvError::Fetch("write failed".to_owned())).boxed_env()
        }
        Request { url, .. } if url == "http://127.0.0.1:11470/casting" => {
            future::ok(Box::<Vec<PlaybackDevice>>::default() as Box<dyn Any + Send>).boxed_env()
        }
        Request { url, .. } if url == "http://127.0.0.1:11470/network-info" => {
            future::ok(Box::new(NetworkInfo {
                available_interfaces: vec![],
            }) as Box<dyn Any + Send>)
            .boxed_env()
        }
        Request { url, .. } if url == "http://127.0.0.1:11470/device-info" => {
            future::ok(Box::new(DeviceInfo {
                available_hardware_accelerations: vec![],
            }) as Box<dyn Any + Send>)
            .boxed_env()
        }
        _ => default_fetch_handler(request),
    });

    let ctx = Ctx::default();
    let (streaming_server, _effects) = StreamingServer::new::<TestEnv>(&ctx.profile);
    let (runtime, _rx) = Runtime::<TestEnv, _>::new(
        TestModel {
            ctx,
            streaming_server,
        },
        vec![],
        1000,
    );
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::StreamingServer(ActionStreamingServer::Reload),
        });
    });
    assert!(runtime.model().unwrap().streaming_server.base_url.is_some());

    // Failed UpdateSettings must restore previous settings and keep base_url & playback_devices intact.
    let mut next_settings = settings.clone();
    next_settings.bt_max_connections = 99;
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::StreamingServer(ActionStreamingServer::UpdateSettings(next_settings)),
        });
    });
    {
        let model = runtime.model().unwrap();
        assert!(
            model.streaming_server.base_url.is_some(),
            "Failed UpdateSettings must not wipe base_url"
        );
        assert!(
            model.streaming_server.playback_devices.is_ready(),
            "Failed UpdateSettings must not wipe playback_devices"
        );
        assert_eq!(
            model.streaming_server.settings.ready().unwrap().bt_max_connections,
            55,
            "Failed UpdateSettings must restore previous confirmed settings"
        );
    }
}

#[test]
fn f2_ended_then_seek_credits_then_unload_resets_movie_offset_without_double_count() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");
    let watched_requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let watched_requests_handler = std::sync::Arc::clone(&watched_requests);

    #[derive(Model, Default, Clone, Debug)]
    #[model(TestEnv)]
    struct TestModel {
        ctx: Ctx,
        player: Player,
    }

    *FETCH_HANDLER.write().unwrap() = Box::new(move |request: Request| match request {
        Request { url, .. } if url.ends_with("/meta/movie/tt_m2.json") => future::ok(Box::new(
            ResourceResponse::Meta {
                meta: MetaItem {
                    preview: MetaItemPreview {
                        id: "tt_m2".to_owned(),
                        r#type: "movie".to_owned(),
                        name: "Movie 2".to_owned(),
                        ..Default::default()
                    },
                    videos: vec![],
                },
            },
        )
            as Box<dyn Any + Send>)
        .boxed_env(),
        Request { url, .. } if url.ends_with("/api/send") => {
            watched_requests_handler.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            future::ok(Box::new(crate::types::rating::RatingSendResponse {
                message: "ok".to_owned(),
                rating: None,
                action: None,
            }) as Box<dyn Any + Send>)
            .boxed_env()
        }
        Request { url, .. } if url.contains("/api/datastorePut") => {
            future::ok(Box::new(crate::types::api::APIResult::Ok(
                crate::types::api::SuccessResponse {
                    success: crate::types::True {},
                },
            )) as Box<dyn Any + Send>)
            .boxed_env()
        }
        Request { url, .. } => {
            future::err(EnvError::Fetch(format!("stubbed: {url}"))).boxed_env()
        }
    });

    let addon = test_addon("https://addon.test/manifest.json", "addon");
    let mut ctx = Ctx::default();
    ctx.profile.auth = Some(Auth {
        key: AuthKey("auth_key_1".to_owned()),
        user: test_user("u1"),
    });
    ctx.profile.addons = vec![addon];

    let (runtime, _rx) = Runtime::<TestEnv, _>::new(
        TestModel {
            ctx,
            player: Player::default(),
        },
        vec![],
        1000,
    );

    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Load(ActionLoad::Player(Box::new(PlayerSelected {
                stream: Stream {
                    source: StreamSource::Url {
                        url: Url::parse("https://cdn.test/m2.mp4").unwrap(),
                    },
                    name: None,
                    description: None,
                    thumbnail: None,
                    subtitles: vec![],
                    behavior_hints: Default::default(),
                },
                stream_request: Some(ResourceRequest {
                    base: Url::parse("https://addon.test/manifest.json").unwrap(),
                    path: ResourcePath::without_extra(STREAM_RESOURCE_NAME, "movie", "tt_m2"),
                }),
                meta_request: Some(ResourceRequest {
                    base: Url::parse("https://addon.test/manifest.json").unwrap(),
                    path: ResourcePath::without_extra(META_RESOURCE_NAME, "movie", "tt_m2"),
                }),
                subtitles_path: None,
            }))),
        });
    });

    // Movie ends early (at 80%), then a trailing credits Seek(95%) arrives before Unload.
    // Core must mark watched once, send_watched once, and leave time_offset == 0 after Unload.
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Seek {
                time: 800_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Ended),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Seek {
                time: 950_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Unload,
        });
    });

    let model = runtime.model().unwrap();
    let item = model.ctx.library.items.get("tt_m2").expect("saved movie");
    assert_eq!(item.state.times_watched, 1, "must not double-count");
    assert_eq!(item.state.flagged_watched, 1);
    assert_eq!(
        item.state.time_offset, 0,
        "Unload after Ended + credits Seek must reset movie time_offset to 0"
    );
    assert_eq!(
        watched_requests.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "Ended completion must emit send_watched once when unflagged"
    );
}

#[test]
fn f4_profile_changed_url_resets_streaming_server_ready() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");
    let mut ctx = Ctx::default();
    let mut player = Player::default();
    let mut req_headers = HashMap::new();
    req_headers.insert("Referer".to_owned(), "https://ref.test".to_owned());
    let direct_stream = Stream {
        source: StreamSource::Url {
            url: Url::parse("https://cdn.test/video.mp4").unwrap(),
        },
        name: None,
        description: None,
        thumbnail: None,
        subtitles: vec![],
        behavior_hints: StreamBehaviorHints {
            proxy_headers: Some(StreamProxyHeaders {
                request: req_headers,
                response: HashMap::new(),
            }),
            ..Default::default()
        },
    };
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut player,
        &Msg::Action(Action::Load(ActionLoad::Player(Box::new(PlayerSelected {
            stream: direct_stream,
            stream_request: None,
            meta_request: None,
            subtitles_path: None,
        })))),
        &ctx,
    );
    // Mark current server ready -> direct stream gets proxied.
    let old_url = ctx.profile.settings.streaming_server_url.clone();
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut player,
        &Msg::Internal(Internal::StreamingServerSettingsResult(
            old_url.clone(),
            0,
            Ok(SettingsResponse {
                base_url: old_url,
                values: StreamingServerSettings {
                    app_path: String::new(),
                    cache_root: String::new(),
                    server_version: "4.20.17".to_owned(),
                    cache_size: None,
                    bt_max_connections: 55,
                    bt_handshake_timeout: 20000,
                    bt_request_timeout: 4000,
                    bt_download_speed_soft_limit: 0.0,
                    bt_download_speed_hard_limit: 0.0,
                    bt_min_peers_for_stable: 5,
                    proxy_streams_enabled: false,
                    remote_https: None,
                    transcode_profile: None,
                },
                options: vec![],
            }),
        )),
        &ctx,
    );
    assert!(player.streaming_server_ready);

    // Change profile streaming_server_url -> ProfileChanged must reset streaming_server_ready
    // and reconvert direct proxyHeaders stream back to raw URL until new server responds.
    ctx.profile.settings.streaming_server_url = Url::parse("http://192.168.1.99:11470").unwrap();
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut player,
        &Msg::Internal(Internal::ProfileChanged),
        &ctx,
    );
    assert!(!player.streaming_server_ready);
    let Loadable::Ready((_, converted)) = player.stream.as_ref().unwrap() else {
        panic!("expected ready stream");
    };
    assert_eq!(
        converted.source,
        ConvertedStreamSource::Url {
            url: Url::parse("https://cdn.test/video.mp4").unwrap()
        }
    );
}

#[test]
fn f6_env_error_fetch_timeout_code_9() {
    let err = EnvError::FetchTimeout("60s".to_owned());
    assert_eq!(err.code(), 9);
    assert_eq!(err.message(), "Request timed out: 60s");
}

#[test]
fn f7_stale_probe_does_not_clobber_inflight_update_settings() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");
    *FETCH_HANDLER.write().unwrap() = Box::new(|_request| {
        future::err(EnvError::Fetch("stubbed".to_owned())).boxed_env()
    });
    let ctx = Ctx::default();
    let url = ctx.profile.settings.streaming_server_url.clone();
    let old_settings = StreamingServerSettings {
        app_path: String::new(),
        cache_root: "/cache".to_owned(),
        server_version: "4.20.17".to_owned(),
        cache_size: Some(2_000_000_000.0),
        bt_max_connections: 55,
        bt_handshake_timeout: 20000,
        bt_request_timeout: 4000,
        bt_download_speed_soft_limit: 0.0,
        bt_download_speed_hard_limit: 0.0,
        bt_min_peers_for_stable: 5,
        proxy_streams_enabled: false,
        remote_https: None,
        transcode_profile: None,
    };
    let (mut server, _) = StreamingServer::new::<TestEnv>(&ctx.profile);
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Internal(Internal::StreamingServerSettingsResult(
            url.clone(),
            0,
            Ok(SettingsResponse {
                base_url: url.clone(),
                values: old_settings.clone(),
                options: vec![],
            }),
        )),
        &ctx,
    );
    // Start a non-disruptive Reload (sets probing = true, probe gen = 1), then user saves new settings before probe returns.
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Action(Action::StreamingServer(ActionStreamingServer::Reload)),
        &ctx,
    );
    let mut updated = old_settings.clone();
    updated.bt_max_connections = 88;
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Action(Action::StreamingServer(
            ActionStreamingServer::UpdateSettings(updated),
        )),
        &ctx,
    );
    // Stale probe arrives with old_settings (55) while save (88) is in flight -> must be ignored.
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Internal(Internal::StreamingServerSettingsResult(
            url.clone(),
            1,
            Ok(SettingsResponse {
                base_url: url,
                values: old_settings,
                options: vec![],
            }),
        )),
        &ctx,
    );
    assert_eq!(
        server.settings.ready().unwrap().bt_max_connections,
        88,
        "Stale get_settings probe must not overwrite in-flight UpdateSettings"
    );
}

#[test]
fn f2_series_ended_then_trailing_seek_and_unload_never_double_counts() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");
    let watched_requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let watched_requests_handler = std::sync::Arc::clone(&watched_requests);

    #[derive(Model, Default, Clone, Debug)]
    #[model(TestEnv)]
    struct TestModel {
        ctx: Ctx,
        player: Player,
    }

    *FETCH_HANDLER.write().unwrap() = Box::new(move |request: Request| match request {
        Request { url, .. } if url.ends_with("/meta/series/tt_s2.json") => future::ok(Box::new(
            ResourceResponse::Meta {
                meta: MetaItem {
                    preview: MetaItemPreview {
                        id: "tt_s2".to_owned(),
                        r#type: "series".to_owned(),
                        name: "Series 2".to_owned(),
                        ..Default::default()
                    },
                    videos: vec![
                        Video {
                            id: "tt_s2:1:1".to_owned(),
                            title: "E1".to_owned(),
                            released: None,
                            overview: None,
                            thumbnail: None,
                            streams: vec![],
                            series_info: Some(SeriesInfo {
                                season: 1,
                                episode: 1,
                            }),
                            epg_info: None,
                            trailer_streams: vec![],
                        },
                        Video {
                            id: "tt_s2:1:2".to_owned(),
                            title: "E2".to_owned(),
                            released: None,
                            overview: None,
                            thumbnail: None,
                            streams: vec![],
                            series_info: Some(SeriesInfo {
                                season: 1,
                                episode: 2,
                            }),
                            epg_info: None,
                            trailer_streams: vec![],
                        },
                    ],
                },
            },
        )
            as Box<dyn Any + Send>)
        .boxed_env(),
        Request { url, .. } if url.ends_with("/api/send") => {
            watched_requests_handler.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            future::ok(Box::new(crate::types::rating::RatingSendResponse {
                message: "ok".to_owned(),
                rating: None,
                action: None,
            }) as Box<dyn Any + Send>)
            .boxed_env()
        }
        Request { url, .. } if url.contains("/api/datastorePut") => {
            future::ok(Box::new(crate::types::api::APIResult::Ok(
                crate::types::api::SuccessResponse {
                    success: crate::types::True {},
                },
            )) as Box<dyn Any + Send>)
            .boxed_env()
        }
        Request { url, .. } => {
            future::err(EnvError::Fetch(format!("stubbed: {url}"))).boxed_env()
        }
    });

    let addon = test_addon("https://addon.test/manifest.json", "addon");
    let mut ctx = Ctx::default();
    ctx.profile.auth = Some(Auth {
        key: AuthKey("auth_key_1".to_owned()),
        user: test_user("u1"),
    });
    ctx.profile.addons = vec![addon];

    let (runtime, _rx) = Runtime::<TestEnv, _>::new(
        TestModel {
            ctx,
            player: Player::default(),
        },
        vec![],
        1000,
    );

    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Load(ActionLoad::Player(Box::new(PlayerSelected {
                stream: Stream {
                    source: StreamSource::Url {
                        url: Url::parse("https://cdn.test/s2e1.mp4").unwrap(),
                    },
                    name: None,
                    description: None,
                    thumbnail: None,
                    subtitles: vec![],
                    behavior_hints: Default::default(),
                },
                stream_request: Some(ResourceRequest {
                    base: Url::parse("https://addon.test/manifest.json").unwrap(),
                    path: ResourcePath::without_extra(STREAM_RESOURCE_NAME, "series", "tt_s2:1:1"),
                }),
                meta_request: Some(ResourceRequest {
                    base: Url::parse("https://addon.test/manifest.json").unwrap(),
                    path: ResourcePath::without_extra(META_RESOURCE_NAME, "series", "tt_s2"),
                }),
                subtitles_path: None,
            }))),
        });
    });

    // Episode 1 ends early -> advances library_item to Episode 2 (time_offset = 1, flagged = 0).
    // A trailing Seek(95%) on Episode 1 followed by Unload must NOT corrupt Episode 2 or double-count.
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Seek {
                time: 800_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Ended),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Seek {
                time: 950_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Unload,
        });
    });

    let model = runtime.model().unwrap();
    let item = model.ctx.library.items.get("tt_s2").expect("saved series");
    assert_eq!(item.state.video_id.as_deref(), Some("tt_s2:1:2"));
    assert_eq!(item.state.time_offset, 1, "must stay on E2 start offset");
    assert_eq!(item.state.times_watched, 1, "must not double-count series");
    assert_eq!(
        watched_requests.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "must emit send_watched only once"
    );
}

#[test]
fn f7_err_probe_during_inflight_save_marks_server_offline() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");
    *FETCH_HANDLER.write().unwrap() = Box::new(|_request| {
        future::err(EnvError::Fetch("stubbed".to_owned())).boxed_env()
    });
    let ctx = Ctx::default();
    let url = ctx.profile.settings.streaming_server_url.clone();
    let old_settings = StreamingServerSettings {
        app_path: String::new(),
        cache_root: "/cache".to_owned(),
        server_version: "4.20.17".to_owned(),
        cache_size: Some(2_000_000_000.0),
        bt_max_connections: 55,
        bt_handshake_timeout: 20000,
        bt_request_timeout: 4000,
        bt_download_speed_soft_limit: 0.0,
        bt_download_speed_hard_limit: 0.0,
        bt_min_peers_for_stable: 5,
        proxy_streams_enabled: false,
        remote_https: None,
        transcode_profile: None,
    };
    let (mut server, _) = StreamingServer::new::<TestEnv>(&ctx.profile);
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Internal(Internal::StreamingServerSettingsResult(
            url.clone(),
            0,
            Ok(SettingsResponse {
                base_url: url.clone(),
                values: old_settings.clone(),
                options: vec![],
            }),
        )),
        &ctx,
    );
    // Start a non-disruptive Reload (probe gen = 1), then user saves new settings (sets probing = false, update gen = 1).
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Action(Action::StreamingServer(ActionStreamingServer::Reload)),
        &ctx,
    );
    let mut updated = old_settings.clone();
    updated.bt_max_connections = 88;
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Action(Action::StreamingServer(
            ActionStreamingServer::UpdateSettings(updated),
        )),
        &ctx,
    );
    // Server dies -> current Reload probe (gen 1) returns Err even though probing == false.
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Internal(Internal::StreamingServerSettingsResult(
            url.clone(),
            1,
            Err(EnvError::Fetch("connection refused".to_owned())),
        )),
        &ctx,
    );
    assert!(
        server.settings.is_err(),
        "Err probe must surface offline server even while save is in flight"
    );
    assert!(server.base_url.is_none());

    // Subsequent failed UpdateSettingsResult for gen 1 must not resurrect Ready(old_settings).
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Internal(Internal::StreamingServerUpdateSettingsResult(
            url,
            1,
            Err(EnvError::Fetch("connection refused".to_owned())),
        )),
        &ctx,
    );
    assert!(
        server.settings.is_err(),
        "Failed UpdateSettingsResult after Err probe must not resurrect Ready settings"
    );
    assert!(server.base_url.is_none());
}

#[test]
fn f2_series_ended_then_late_time_changed_and_unload_never_double_counts() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");
    let watched_requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let watched_requests_handler = std::sync::Arc::clone(&watched_requests);

    #[derive(Model, Default, Clone, Debug)]
    #[model(TestEnv)]
    struct TestModel {
        ctx: Ctx,
        player: Player,
    }

    *FETCH_HANDLER.write().unwrap() = Box::new(move |request: Request| match request {
        Request { url, .. } if url.ends_with("/meta/series/tt_s3.json") => future::ok(Box::new(
            ResourceResponse::Meta {
                meta: MetaItem {
                    preview: MetaItemPreview {
                        id: "tt_s3".to_owned(),
                        r#type: "series".to_owned(),
                        name: "Series 3".to_owned(),
                        ..Default::default()
                    },
                    videos: vec![
                        Video {
                            id: "tt_s3:1:1".to_owned(),
                            title: "E1".to_owned(),
                            released: None,
                            overview: None,
                            thumbnail: None,
                            streams: vec![],
                            series_info: Some(SeriesInfo {
                                season: 1,
                                episode: 1,
                            }),
                            epg_info: None,
                            trailer_streams: vec![],
                        },
                        Video {
                            id: "tt_s3:1:2".to_owned(),
                            title: "E2".to_owned(),
                            released: None,
                            overview: None,
                            thumbnail: None,
                            streams: vec![],
                            series_info: Some(SeriesInfo {
                                season: 1,
                                episode: 2,
                            }),
                            epg_info: None,
                            trailer_streams: vec![],
                        },
                    ],
                },
            },
        )
            as Box<dyn Any + Send>)
        .boxed_env(),
        Request { url, .. } if url.ends_with("/meta/movie/tt_m3.json") => future::ok(Box::new(
            ResourceResponse::Meta {
                meta: MetaItem {
                    preview: MetaItemPreview {
                        id: "tt_m3".to_owned(),
                        r#type: "movie".to_owned(),
                        name: "Movie 3".to_owned(),
                        ..Default::default()
                    },
                    videos: vec![],
                },
            },
        )
            as Box<dyn Any + Send>)
        .boxed_env(),
        Request { url, .. } if url.ends_with("/api/send") => {
            watched_requests_handler.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            future::ok(Box::new(crate::types::rating::RatingSendResponse {
                message: "ok".to_owned(),
                rating: None,
                action: None,
            }) as Box<dyn Any + Send>)
            .boxed_env()
        }
        Request { url, .. } if url.contains("/api/datastorePut") => {
            future::ok(Box::new(crate::types::api::APIResult::Ok(
                crate::types::api::SuccessResponse {
                    success: crate::types::True {},
                },
            )) as Box<dyn Any + Send>)
            .boxed_env()
        }
        Request { url, .. } => {
            future::err(EnvError::Fetch(format!("stubbed: {url}"))).boxed_env()
        }
    });

    let addon = test_addon("https://addon.test/manifest.json", "addon");
    let mut ctx = Ctx::default();
    ctx.profile.auth = Some(Auth {
        key: AuthKey("auth_key_1".to_owned()),
        user: test_user("u1"),
    });
    ctx.profile.addons = vec![addon];

    let (runtime, _rx) = Runtime::<TestEnv, _>::new(
        TestModel {
            ctx,
            player: Player::default(),
        },
        vec![],
        1000,
    );

    // 1. Series E1 ends -> advances to E2; trailing near-EOF TimeChanged(999/1000) + Unload
    //    must NOT switch back to E1 or double-count.
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Load(ActionLoad::Player(Box::new(PlayerSelected {
                stream: Stream {
                    source: StreamSource::Url {
                        url: Url::parse("https://cdn.test/s3e1.mp4").unwrap(),
                    },
                    name: None,
                    description: None,
                    thumbnail: None,
                    subtitles: vec![],
                    behavior_hints: Default::default(),
                },
                stream_request: Some(ResourceRequest {
                    base: Url::parse("https://addon.test/manifest.json").unwrap(),
                    path: ResourcePath::without_extra(STREAM_RESOURCE_NAME, "series", "tt_s3:1:1"),
                }),
                meta_request: Some(ResourceRequest {
                    base: Url::parse("https://addon.test/manifest.json").unwrap(),
                    path: ResourcePath::without_extra(META_RESOURCE_NAME, "series", "tt_s3"),
                }),
                subtitles_path: None,
            }))),
        });
    });

    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Seek {
                time: 800_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Ended),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::TimeChanged {
                time: 999_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Unload,
        });
    });

    {
        let model = runtime.model().unwrap();
        let item = model.ctx.library.items.get("tt_s3").expect("saved series");
        assert_eq!(item.state.video_id.as_deref(), Some("tt_s3:1:2"));
        assert_eq!(item.state.time_offset, 1, "late EOF tick must not overwrite E2 offset");
        assert_eq!(item.state.times_watched, 1, "late EOF tick must not double-count series");
        assert_eq!(
            watched_requests.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "late EOF tick must not trigger a second send_watched"
        );
    }

    // 2. Genuine rewatch after Ended (time <= 0.9 * duration) switches back to E1,
    //    clears ended, and unloading before credits does not double-count.
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Load(ActionLoad::Player(Box::new(PlayerSelected {
                stream: Stream {
                    source: StreamSource::Url {
                        url: Url::parse("https://cdn.test/s3e1.mp4").unwrap(),
                    },
                    name: None,
                    description: None,
                    thumbnail: None,
                    subtitles: vec![],
                    behavior_hints: Default::default(),
                },
                stream_request: Some(ResourceRequest {
                    base: Url::parse("https://addon.test/manifest.json").unwrap(),
                    path: ResourcePath::without_extra(STREAM_RESOURCE_NAME, "series", "tt_s3:1:1"),
                }),
                meta_request: Some(ResourceRequest {
                    base: Url::parse("https://addon.test/manifest.json").unwrap(),
                    path: ResourcePath::without_extra(META_RESOURCE_NAME, "series", "tt_s3"),
                }),
                subtitles_path: None,
            }))),
        });
    });
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Seek {
                time: 800_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Ended),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::TimeChanged {
                time: 10_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
    });
    {
        let model = runtime.model().unwrap();
        assert!(!model.player.ended, "rewatch tick before credits must clear ended");
        assert_eq!(
            model.player.library_item.as_ref().unwrap().state.video_id.as_deref(),
            Some("tt_s3:1:1"),
            "rewatch tick before credits must switch back to E1"
        );
    }
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Unload,
        });
    });
    {
        let model = runtime.model().unwrap();
        let item = model.ctx.library.items.get("tt_s3").expect("saved series");
        assert_eq!(item.state.video_id.as_deref(), Some("tt_s3:1:1"));
        assert_eq!(item.state.time_offset, 10_000);
        assert_eq!(item.state.times_watched, 2, "unloading rewatch at 1% must not add extra count");
    }

    // 3. Movie late post-EOF TimeChanged after Ended must keep time_offset == 0.
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Load(ActionLoad::Player(Box::new(PlayerSelected {
                stream: Stream {
                    source: StreamSource::Url {
                        url: Url::parse("https://cdn.test/m3.mp4").unwrap(),
                    },
                    name: None,
                    description: None,
                    thumbnail: None,
                    subtitles: vec![],
                    behavior_hints: Default::default(),
                },
                stream_request: Some(ResourceRequest {
                    base: Url::parse("https://addon.test/manifest.json").unwrap(),
                    path: ResourcePath::without_extra(STREAM_RESOURCE_NAME, "movie", "tt_m3"),
                }),
                meta_request: Some(ResourceRequest {
                    base: Url::parse("https://addon.test/manifest.json").unwrap(),
                    path: ResourcePath::without_extra(META_RESOURCE_NAME, "movie", "tt_m3"),
                }),
                subtitles_path: None,
            }))),
        });
    });
    TestEnv::run(|| {
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Seek {
                time: 800_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::Ended),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Player(ActionPlayer::TimeChanged {
                time: 999_000,
                duration: 1_000_000,
                device: "test".to_owned(),
            }),
        });
        runtime.dispatch(RuntimeAction {
            field: None,
            action: Action::Unload,
        });
    });
    {
        let model = runtime.model().unwrap();
        let item = model.ctx.library.items.get("tt_m3").expect("saved movie");
        assert_eq!(item.state.time_offset, 0, "movie late EOF tick must keep time_offset == 0");
        assert_eq!(item.state.times_watched, 1);
    }
}

#[test]
fn f7_older_err_probe_does_not_clobber_newer_ok_probe_or_inflight_save() {
    let _env_mutex = TestEnv::reset().expect("Should have exclusive lock to TestEnv");
    *FETCH_HANDLER.write().unwrap() = Box::new(|_request| {
        future::err(EnvError::Fetch("stubbed".to_owned())).boxed_env()
    });
    let ctx = Ctx::default();
    let url = ctx.profile.settings.streaming_server_url.clone();
    let settings = StreamingServerSettings {
        app_path: String::new(),
        cache_root: "/cache".to_owned(),
        server_version: "4.20.17".to_owned(),
        cache_size: Some(2_000_000_000.0),
        bt_max_connections: 55,
        bt_handshake_timeout: 20000,
        bt_request_timeout: 4000,
        bt_download_speed_soft_limit: 0.0,
        bt_download_speed_hard_limit: 0.0,
        bt_min_peers_for_stable: 5,
        proxy_streams_enabled: false,
        remote_https: None,
        transcode_profile: None,
    };
    let (mut server, _) = StreamingServer::new::<TestEnv>(&ctx.profile);
    // Initial probe (gen 0) fails -> server is Err.
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Internal(Internal::StreamingServerSettingsResult(
            url.clone(),
            0,
            Err(EnvError::Fetch("initial offline".to_owned())),
        )),
        &ctx,
    );
    assert!(server.settings.is_err());

    // Two overlapping Reloads: Probe 1 (gen 1) and Probe 2 (gen 2).
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Action(Action::StreamingServer(ActionStreamingServer::Reload)),
        &ctx,
    );
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Action(Action::StreamingServer(ActionStreamingServer::Reload)),
        &ctx,
    );

    // Probe 2 (gen 2) succeeds first -> server is Ready.
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Internal(Internal::StreamingServerSettingsResult(
            url.clone(),
            2,
            Ok(SettingsResponse {
                base_url: url.clone(),
                values: settings.clone(),
                options: vec![],
            }),
        )),
        &ctx,
    );
    assert!(server.settings.is_ready());
    assert!(server.base_url.is_some());

    // User starts UpdateSettings(88) (update gen 3 after 2 non-ready Reloads + 1 save).
    let mut updated = settings.clone();
    updated.bt_max_connections = 88;
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Action(Action::StreamingServer(
            ActionStreamingServer::UpdateSettings(updated),
        )),
        &ctx,
    );

    // Older Probe 1 (gen 1) finally times out with Err -> must be ignored!
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut server,
        &Msg::Internal(Internal::StreamingServerSettingsResult(
            url.clone(),
            1,
            Err(EnvError::FetchTimeout("60s".to_owned())),
        )),
        &ctx,
    );
    assert!(
        server.settings.is_ready(),
        "Older Err probe (gen 1) must not overwrite newer Ok probe (gen 2)"
    );
    assert!(server.base_url.is_some());
    assert_eq!(server.settings.ready().unwrap().bt_max_connections, 88);

    // Player monotonic probe guard: after gen 2 Ok, older gen 1 Err must not flip ready to false.
    let mut player = Player::default();
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut player,
        &Msg::Internal(Internal::StreamingServerSettingsResult(
            url.clone(),
            2,
            Ok(SettingsResponse {
                base_url: url.clone(),
                values: settings,
                options: vec![],
            }),
        )),
        &ctx,
    );
    assert!(player.streaming_server_ready);
    let _ = crate::runtime::UpdateWithCtx::<TestEnv>::update(
        &mut player,
        &Msg::Internal(Internal::StreamingServerSettingsResult(
            url,
            1,
            Err(EnvError::FetchTimeout("60s".to_owned())),
        )),
        &ctx,
    );
    assert!(
        player.streaming_server_ready,
        "Older Err probe (gen 1) must not flip Player.streaming_server_ready back to false"
    );
}

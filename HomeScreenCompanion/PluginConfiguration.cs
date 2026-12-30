using MediaBrowser.Model.Plugins;
using System;
using System.Collections.Generic;
using System.Linq;

namespace HomeScreenCompanion
{
    public class PluginConfiguration : BasePluginConfiguration
    {
        public string TraktClientId { get; set; } = "";
        public string MdblistApiKey { get; set; } = "";
        public string TmdbApiKey { get; set; } = "";
        // At most this many entries are read from one list / asked of the AI per source (0 = no limit,
        // below 0 = the provider's default). Local sources have no such cap.
        public int TraktMaxItems { get; set; } = ListFetcher.DefaultTraktMax;
        public int MdblistMaxItems { get; set; } = ListFetcher.DefaultMdblistMax;
        public int TmdbMaxItems { get; set; } = ListFetcher.DefaultTmdbMax;
        public int JsonMaxItems { get; set; } = ListFetcher.DefaultJsonMax;
        public int AiMaxItems { get; set; } = ListFetcher.DefaultAiMax;
        // The country a TMDb website page is read for (two letters, e.g. "SE"), as a browser there sees it:
        // cinema releases, and what can be watched there (see TmdbWebLinks). "" = Emby's metadata country.
        public string TmdbCountry { get; set; } = "";
        public string OpenAiApiKey { get; set; } = "";
        public string OpenAiModel { get; set; } = "gpt-4o-mini";
        public string GeminiApiKey { get; set; } = "";
        public string GeminiModel { get; set; } = "gemini-2.5-flash-lite";
        public string ClaudeApiKey { get; set; } = "";
        public string ClaudeModel { get; set; } = "claude-haiku-4-5-20251001";
        public string OllamaBaseUrl { get; set; } = "http://localhost:11434";
        public string OllamaModel { get; set; } = "";
        // OpenAI-compatible AI services (Groq, OpenRouter, LM Studio …), any number of them.
        public List<AiConnection> AiConnections { get; set; } = new List<AiConnection>();
        public string AiSystemPrompt { get; set; } =
            "You are a movie and TV show recommendation assistant. " +
            "Respond ONLY with a valid JSON array. No explanation, no markdown, no code fences. " +
            "Each item must have these fields: " +
            "\"title\" (string, required), " +
            "\"year\" (integer or null), " +
            "\"imdb_id\" (string starting with \"tt\" if known, otherwise null), " +
            "\"type\" (\"movie\" or \"show\"). " +
            "Return exactly the items requested. Do not add any commentary. " +
            "Example: [{\"title\":\"Inception\",\"year\":2010,\"imdb_id\":\"tt1375666\",\"type\":\"movie\"}]";
        public bool ExtendedConsoleOutput { get; set; } = false;
        public bool LogMissingItems { get; set; } = false;
        // Keep movie top-list libraries out of users' "My Media" tiles and "Latest" rows.
        public bool HideTopListLibraries { get; set; } = true;
        public bool DryRunMode { get; set; } = false;
        public bool PreserveTagsOnEmptyResult { get; set; } = true;
        // Last Played / Popular rules and the AI's "recently watched": count only titles that were
        // really played (Emby's activity log), not ones only marked as watched. See PlaybackHistory.
        public bool IgnoreMarkedAsWatched { get; set; } = false;
        // Settings > Tags & Collections: a title Emby adds or updates gets the tags of the External/AI
        // lists it is on straight away (ServerEntryPoint + TagCacheManager). On by default, as it always
        // was (owner, 2026-11-30, issue #52). Off: titles get their tags at the next sync.
        public bool RealTimeTaggingEnabled { get; set; } = true;
        // Settings > Syncs: while someone is watching, runs space out their writes (GentleMode).
        // On by default (owner, 2026-11-10, also for existing installs). Off: every run goes at full
        // speed as if nobody watched.
        public bool GentleModeEnabled { get; set; } = true;
        // Settings > Advanced Settings: a film that is in the library more than once (versions, or
        // copies in different libraries) is held by collections, playlists and top-lists as its best
        // copy instead of the lowest id / first one (BestCopy). Off by default (owner, 2026-11-24).
        public bool PrioritizeHighQuality { get; set; } = false;
        // Give top-list copies the same collection memberships as their original movie.
        public bool TopListMirrorCollections { get; set; } = false;
        // Keeps show top-list copies out of Emby's "More Like This" and genre pages (PR #56): no
        // genres or studios in their nfo or synced metadata. Only show copies: a movie copy is merged
        // with its film as a version and does not show up there. On by default, also for existing
        // users (owner, 2026-12-14: a bug fix that can be switched off). Advanced.
        public bool TopListOmitGenresAndStudios { get; set; } = true;
        // Keeps show top-list copies out of Favorites (ShowCopyStatus, owner 2026-12-15): a copy
        // series keeps only its TMDb id (none without a TVDb or IMDb id), so it gets a user data
        // key of its own, and HSC carries watched status over both ways and moves a favorite or
        // rating set on a copy to the original. On by default, also for existing users (a bug fix
        // that can be switched off, like TopListOmitGenresAndStudios). Advanced.
        public bool TopListShowsOutOfFavorites { get; set; } = true;
        // A movie top-list's copies are merged with their films as versions, so a film shows once.
        // Off: the copies are left on their own (existing ones are unlinked at the next sync), so a
        // version list shows only the real files, and the film shows twice in Favorites, on genre
        // pages and in views of all movies. Ranked collections are not affected. On by default
        // (owner, 2026-12-27). Advanced.
        public bool MergeTopListMovies { get; set; } = true;
        // What such a copy is called in Emby's version list, as a template: "{quality} - top-list"
        // (TopListVersionName). Empty (default, owner 2026-12-28) = "Title (Year)", as in 4.10.0.0 and
        // before, with its files where they were: an update changes nothing. Advanced.
        public string TopListVersionName { get; set; } = "";
        // Settings > Features: show the Copy / Paste buttons and the Import collection button.
        public bool ShowCopyPasteButtons { get; set; } = false;
        public bool ShowImportCollectionButton { get; set; } = false;
        // Settings > Features: the Missing tab, with the list titles that are not in the library
        // (MissingTitles). The sync saves the lists only while it is on.
        public bool ShowMissingTitles { get; set; } = false;
        // Settings > Features: Your Next Watch leaves out everything in Emby's Live TV recording folders
        // (LiveTvRecordings), neither picked nor counted as taste. Off by default (owner, 2026-11-30,
        // instead of PR #54): a recording folder can be a whole movie or show library.
        public bool HideLiveTvRecordings { get; set; } = false;
        // Settings > Home screen > Schedule status: the title of a tag row outside its schedule.
        // "Mark" (default, as before) puts "[INACTIVE] " in front; "Keep" leaves the title as it
        // is, so it never changes (Emby's apps keep row titles until restarted, Apple TV report
        // 2026-12). Anything else counts as "Mark" (HomeScreenCompanionTask.MarksInactive).
        public string InactiveRowTitle { get; set; } = "Mark";
        // Settings > User groups (owner, 2026-12-21): saved sets of Emby users (Family, Kids …). Only the
        // page reads them: a group's link in a user list ticks its users. Nothing remembers the group,
        // so changing one later changes no source, run or profile. Empty = nothing new shows.
        public List<UserGroup> UserGroups { get; set; } = new List<UserGroup>();
        // The Missing tab's export: shows in the library that lack episodes go into downloads and the
        // kept file too; "Keep the list in a file" writes it to MissingExportFolder ("" = the plugin's
        // own folder) as JSON and / or CSV (MissingTitlesExport).
        public bool MissingIncludeGaps { get; set; } = false;
        public bool MissingExportToFile { get; set; } = false;
        public string MissingExportFolder { get; set; } = "";
        public bool MissingExportJson { get; set; } = true;
        public bool MissingExportCsv { get; set; } = true;
        // Settings > Features (experimental): offers "Keep the list order" on each source's Collection tab.
        public bool RankedCollectionsEnabled { get; set; } = false;
        // The page's settings level: "Basic" hides the power-user settings that are not in use,
        // "Advanced" shows them all. "" = not chosen yet (the page picks one from what is in use).
        public string SettingsLevel { get; set; } = "";
        // Settings > Features: the "Advanced" badges in the Advanced level (Basic always shows them).
        public bool ShowAdvancedBadges { get; set; } = true;
        // The welcome tour has been shown (it opens by itself once, then only from its Tour button).
        // Set by WelcomeTour/Seen; a Save from the page never clears it (see Plugin.UpdateConfiguration).
        public bool WelcomeTourSeen { get; set; } = false;
        public List<TagConfig> Tags { get; set; } = new List<TagConfig>();
        public List<TopListHomeSection> TopLists { get; set; } = new List<TopListHomeSection>();
        public List<SavedMediaInfoFilter> SavedFilters { get; set; } = new List<SavedMediaInfoFilter>();
        // The folders of the settings page's source list, in their order (see TagConfig.ListFolder).
        public List<string> SourceFolders { get; set; } = new List<string>();

        public bool HomeSyncEnabled { get; set; } = false;
        // Copy & Sync profiles: each copies one source user's home screen to its own target users.
        public List<HomeSyncProfile> HomeSyncProfiles { get; set; } = new List<HomeSyncProfile>();
        // Legacy (one source user, before profiles): read as a single profile by
        // EffectiveHomeSyncProfiles while HomeSyncProfiles is empty; the page clears them on save.
        public string HomeSyncSourceUserId { get; set; } = "";
        public List<string> HomeSyncTargetUserIds { get; set; } = new List<string>();
        public bool HomeSyncLibraryOrder { get; set; } = false;
        public List<HomeSyncAddition> HomeSyncAdditions { get; set; } = new List<HomeSyncAddition>();

        // Row shuffle (Home Screen → Row Shuffle): sets of HSC rows that take turns on their places.
        // Empty = off (nothing changes for existing users). See RowShuffle.
        public List<RowShuffleSet> RowShuffleSets { get; set; } = new List<RowShuffleSet>();

        // The profiles Copy & Sync runs: HomeSyncProfiles, or the legacy single source as one profile.
        public List<HomeSyncProfile> EffectiveHomeSyncProfiles()
        {
            if (HomeSyncProfiles != null && HomeSyncProfiles.Count > 0) return HomeSyncProfiles;
            if (string.IsNullOrWhiteSpace(HomeSyncSourceUserId)) return new List<HomeSyncProfile>();
            return new List<HomeSyncProfile>
            {
                new HomeSyncProfile
                {
                    SourceUserId = HomeSyncSourceUserId,
                    TargetUserIds = (HomeSyncTargetUserIds ?? new List<string>()).ToList(),
                    LibraryOrder = HomeSyncLibraryOrder
                }
            };
        }

        // Continue Watching bump: moves a finished series to the front of Next Up when a new episode arrives.
        public bool ContinueWatchingBumpEnabled { get; set; } = false;
        public string ContinueWatchingBumpMode { get; set; } = "AllEpisodes"; // "AllEpisodes" | "NewSeasonsOnly"
        public bool ContinueWatchingBumpAllUsers { get; set; } = false;
        public List<string> ContinueWatchingBumpUserIds { get; set; } = new List<string>();

        // Original-language posters (Home Screen Tweaks): titles whose original language is one of
        // OrigPostersLanguages (ISO 639-1) get a poster in that language (OriginalPosters).
        public bool OrigPostersEnabled { get; set; } = false;
        public List<string> OrigPostersLanguages { get; set; } = new List<string>();
        public bool OrigPostersMovies { get; set; } = true;
        public bool OrigPostersSeries { get; set; } = true;
        public bool OrigPostersSeasons { get; set; } = true;
        public bool OrigPostersEpisodes { get; set; } = false;

        // Set once LegacyForkCleanup has run (see there).
        public bool LegacyForkCleanupDone { get; set; } = false;

        // Set once the old Top-Lists tab lists have been moved to their sources (SourceTopLists.Migrate).
        public bool TopListsMovedToSources { get; set; } = false;

        // Legacy, for migration only: settings of the stoep-labs fork (4.2.0.x), read once by
        // LegacyForkCleanup and then cleared.
        public bool? ShowTopListsEnabled { get; set; } = null;
        public bool CollectionSortTitleEnabled { get; set; } = false;
    }

    // One Copy & Sync profile: SourceUserId's home screen (and library order, with LibraryOrder)
    // is copied to TargetUserIds. A user gets their home screen from one profile only; several
    // profiles may share a source user.
    public class HomeSyncProfile
    {
        public bool Active { get; set; } = true;
        public string SourceUserId { get; set; } = "";
        public List<string> TargetUserIds { get; set; } = new List<string>();
        public bool LibraryOrder { get; set; } = false;
        // "all" (Copy all): the target's home screen is replaced by the source user's; with
        // KeepOwnRows, rows of sources and top-lists the target is on (and the source user is not)
        // stay. "selected" (Copy selected): only the SelectedRows (HomeSectionSyncTask.RowKey) are
        // added or updated, the target's other rows stay.
        public string Mode { get; set; } = ModeAll;
        public bool KeepOwnRows { get; set; } = true;
        public List<string> SelectedRows { get; set; } = new List<string>();
        // The target is also put on the sources and top-lists of the rows it gets (remembered in
        // HomeSyncAdditions), so the full sync keeps those rows updated and makes its own
        // playlists, and an exact copy takes it off the lists of rows the source user does not
        // have. Off (as before 4.4.3): nobody's lists change; the rows are only copied, top-list
        // rows only to the list's own users.
        public bool AddToSources { get; set; } = false;

        public const string ModeAll = "all";
        public const string ModeSelected = "selected";
        public bool CopiesSelected() => string.Equals(Mode, ModeSelected, StringComparison.OrdinalIgnoreCase);
    }

    // What Copy & Sync added for a target user, so it can take it away again when the row is no
    // longer copied to them: the user on a source / top-list (List "home" = its home-row users,
    // "playlist" = the source's playlist users), or a home row it copied ("row", Copy selected).
    // Key: the row's HomeSectionSyncTask.RowKey. Never made for a user who was already there.
    public class HomeSyncAddition
    {
        public string List { get; set; } = "";
        public string Key { get; set; } = "";
        public string UserId { get; set; } = "";
        // The row was ticked in Copy selected (the last run of the profile): unticking it removes
        // the row. Not for a row only left out by a switch from Copy all, which stays.
        public bool Picked { get; set; } = false;
        // "row": the home row Copy & Sync added (its section id), so only that row is updated or
        // removed, never a row of the user's own with the same title. Empty in older records.
        public string SectionId { get; set; } = "";
        // "row" written by Copy all (it records the rows only Copy & Sync can tell apart, by id), so
        // a switch to Copy selected updates them instead of adding a second one. Copy selected
        // makes it a normal record when it takes the row over; one left unticked is dropped and
        // its row stays as a plain copy.
        public bool FromCopyAll { get; set; } = false;

        public const string Home = "home";
        public const string Playlist = "playlist";
        public const string Row = "row";
    }

    // One Row shuffle set: its rows (row keys as Copy & Sync's, "src:…" / "tl:…", in start order)
    // take turns on the places they have on each user's home screen. See RowShuffle.
    public class RowShuffleSet
    {
        public string Id { get; set; } = "";
        public string Name { get; set; } = "";
        public bool Active { get; set; } = true;
        // "Rolling" (each row climbs one place, the top one goes to the bottom) or "Random".
        public string Mode { get; set; } = RowShuffle.Rolling;
        // "Hour", "Day", "Week" or "Days" (every EveryDays days).
        public string Every { get; set; } = RowShuffle.Day;
        public int EveryDays { get; set; } = 2;
        // When the start order applies from ("yyyy-MM-ddTHH", server time). Set by the server when
        // the set is saved new or changed (RowShuffle.Saved); the page never sets it.
        public string StartDate { get; set; } = "";
        public List<string> Rows { get; set; } = new List<string>();
    }

    // One user group (Settings > User groups): a name and the Emby user ids in it. A shortcut for the
    // page's user lists only; no run reads it.
    public class UserGroup
    {
        public string Name { get; set; } = "";
        public List<string> UserIds { get; set; } = new List<string>();
    }

    public class TagConfig
    {
        public bool Active { get; set; } = true;
        public string Name { get; set; } = "";
        public string Tag { get; set; } = "";
        public string Url { get; set; } = "";
        public int Limit { get; set; } = 50;

        public string SourceType { get; set; } = "External";
        // The folder this source is in on the settings page's list ("" = none). Only how the list
        // looks: no sync reads it.
        public string ListFolder { get; set; } = "";
        public string LocalSourceId { get; set; } = "";
        public List<string> LocalSources { get; set; } = new List<string>();
        // "Manual" source: Emby item ids (movies and series), in list order.
        public List<string> ManualItemIds { get; set; } = new List<string>();
        // What each of them is (by id), to find it again when Emby gives it a new id (TitleRefs).
        public List<TitleRef> ManualItemRefs { get; set; } = new List<TitleRef>();
        // "Rotating from existing" source (see RotatingRow): its items, every how many days it moves
        // on, the weekday it starts on ("" = the day it was saved) and its order ("List" or "Shuffle").
        public List<RotationItem> RotationItems { get; set; } = new List<RotationItem>();
        public int RotationEveryDays { get; set; } = 7;
        public string RotationStartDay { get; set; } = "";
        public string RotationOrder { get; set; } = "List";
        public List<string> MediaInfoConditions { get; set; } = new List<string>();
        public List<MediaInfoFilter> MediaInfoFilters { get; set; } = new List<MediaInfoFilter>();

        // "Pinned titles": movies and shows (Emby item ids) that always get this source's tag,
        // collection and playlist, first, and take places in its Max (see RandomPick).
        public List<string> PinnedItemIds { get; set; } = new List<string>();
        // What each of them is (by id), to find it again when Emby gives it a new id (TitleRefs).
        public List<TitleRef> PinnedItemRefs { get; set; } = new List<TitleRef>();
        // "Random pick": the source's Max (less its pinned titles) is filled with titles picked at
        // random from everything it finds, the same pick for each period (RandomPickEvery
        // "Hour", "Day" or "Week"; see RandomPick.Every).
        public bool RandomPick { get; set; } = false;
        public string RandomPickEvery { get; set; } = "Day";
        // "Timed runs": the source also gets a Run Group of its own every 1, 3, 6, 12 or 24 hours,
        // at whole hours, between full syncs (TimedRuns). 0 = only with the syncs (the default).
        public int TimedRunHours { get; set; } = 0;

        // AI source settings
        public string AiProvider { get; set; } = "OpenAI";
        public string AiPrompt { get; set; } = "";
        public bool AiIncludeRecentlyWatched { get; set; } = false;
        public string AiRecentlyWatchedUserId { get; set; } = "";
        public int AiRecentlyWatchedCount { get; set; } = 20;
        public int AiRefreshIntervalDays { get; set; } = 0;
        public DateTime AiLastRunDate { get; set; } = DateTime.MinValue;
        
        public List<string> Blacklist { get; set; } = new List<string>();
        public List<DateInterval> ActiveIntervals { get; set; } = new List<DateInterval>();

        public bool OverrideWhenActive { get; set; } = false;
        public bool EnableTag { get; set; } = true;
        // More tags put on the same titles as Tag ("Add another tag"). Only Tag drives the home
        // row, tag art, top-list and priority override; these are just written and cleaned up with it.
        public List<string> ExtraTags { get; set; } = new List<string>();

        // Tag followed by ExtraTags: trimmed, without empties or repeats. A rotating source tags
        // nothing: its Tag is only a name, and a real tag of that name is not its to clean up.
        public List<string> AllTags() => RotatingRow.Is(this) ? new List<string>() : Distinct(new[] { Tag }.Concat(ExtraTags ?? new List<string>()));

        private static List<string> Distinct(IEnumerable<string?> tags)
        {
            var all = new List<string>();
            foreach (var t in tags)
            {
                var s = (t ?? "").Trim();
                if (s.Length > 0 && !all.Contains(s, StringComparer.OrdinalIgnoreCase)) all.Add(s);
            }
            return all;
        }

        // Generated art on the tag's own page (the Emby Tag item), same styles as the collection
        // art. "" = none: Emby's own collage poster and no background (or TagBackgroundPath).
        public string TagPosterStyle { get; set; } = "";
        public string TagBackgroundStyle { get; set; } = "";
        // Text drawn on the tag art; "" = the tag name. {name} and {week} as for CollectionArtTitle.
        public string TagArtTitle { get; set; } = "";
        // Customise options of the generated tag poster / background (ArtOptions JSON; "" = the style's own look).
        public string TagPosterOptions { get; set; } = "";
        public string TagBackgroundOptions { get; set; } = "";
        // Uploaded background (used when TagBackgroundStyle is "", i.e. Custom).
        public string TagBackgroundPath { get; set; } = "";
        public bool EnableCollection { get; set; } = false;
        public string CollectionName { get; set; } = "";
        // Optional sort title for the collection (empty = Emby sorts it by its name).
        public string CollectionSortName { get; set; } = "";
        public string CollectionDescription { get; set; } = "";
        public string CollectionPosterPath { get; set; } = "";
        // Generated collection art ("" = none / the uploaded poster). See CollectionArtRenderer.
        public string CollectionPosterStyle { get; set; } = "";
        public string CollectionBackgroundStyle { get; set; } = "";
        // Text drawn on the generated art; "" = the collection name. {name} and {week} (ISO week
        // number) are filled in, e.g. "{name} {week}" → "Top Movies for the Week 41".
        public string CollectionArtTitle { get; set; } = "";
        // Customise options of the generated poster / background (ArtOptions JSON; "" = the style's own look).
        public string CollectionPosterOptions { get; set; } = "";
        public string CollectionBackgroundOptions { get; set; } = "";
        // Uploaded background (used when CollectionBackgroundStyle is "", i.e. Custom).
        public string CollectionBackgroundPath { get; set; } = "";
        // Thumb (16:9, drawn like the background) and banner of the collection. Thumb: a generated
        // style, "" = Custom (CollectionThumbPath) or "keep". Banner: "" = Custom (CollectionBannerPath)
        // or "keep" — there is no generated banner.
        public string CollectionThumbStyle { get; set; } = "";
        public string CollectionThumbOptions { get; set; } = "";
        public string CollectionThumbPath { get; set; } = "";
        public string CollectionBannerStyle { get; set; } = "";
        public string CollectionBannerPath { get; set; } = "";
        // Experimental (needs RankedCollectionsEnabled): the collection holds ranked .strm copies of
        // its movies so it opens in list order. See RankedCollections.
        public bool CollectionKeepOrder { get; set; } = false;
        // The collection existed before HSC (Import collection) and was taken over. It is never
        // deleted when the source is removed, disabled or out of schedule: HSC just stops managing it.
        public bool CollectionImported { get; set; } = false;
        // The last run's titles against Limit, for the "9 of 10" chip on the group's card:
        // LastRunLimit is the Limit that run had (0 = no run with a limit recorded).
        public int LastRunCount { get; set; } = 0;
        public int LastRunLimit { get; set; } = 0;
        // Imported collection: set by the sync once HSC's own poster / background has replaced the
        // collection's original image; from then on "Keep current image" is no longer offered for it.
        public bool CollectionPosterReplaced { get; set; } = false;
        public bool CollectionBackgroundReplaced { get; set; } = false;
        public bool CollectionThumbReplaced { get; set; } = false;
        public bool CollectionBannerReplaced { get; set; } = false;
        public bool OnlyCollection { get; set; } = false;
        // "Custom tag on collection/playlist": a tag put on the collection / the playlists this group
        // creates (not on their titles). Kept in sync by CleanupBoxSetTags / SyncPlaylistTags.
        public bool EnableCollectionTag { get; set; } = false;
        public string CollectionTag { get; set; } = "";
        public List<string> CollectionExtraTags { get; set; } = new List<string>();
        public bool EnablePlaylistTag { get; set; } = false;
        public string PlaylistTag { get; set; } = "";
        public List<string> PlaylistExtraTags { get; set; } = new List<string>();
        // The custom tags in force (switched on, and the collection / playlist is made): trimmed, no repeats.
        internal List<string> ActiveCollectionTags() => EnableCollection && EnableCollectionTag
            ? Distinct(new[] { CollectionTag }.Concat(CollectionExtraTags ?? new List<string>())) : new List<string>();
        internal List<string> ActivePlaylistTags() => EnablePlaylist && EnablePlaylistTag
            ? Distinct(new[] { PlaylistTag }.Concat(PlaylistExtraTags ?? new List<string>())) : new List<string>();

        // Legacy, for migration only (stoep-labs fork, see LegacyForkCleanup): "Show at the top of
        // Collections" and its custom sort title.
        public bool CollectionSortToTop { get; set; } = false;
        public string CollectionSortTitle { get; set; } = "";

        // Legacy fields — kept for backwards compat, never written by new code
        public bool MediaInfoSeasonMode { get; set; } = false;
        public string MediaInfoTargetType { get; set; } = "";
        public bool MediaInfoTargetEpisode { get; set; } = false;
        public bool MediaInfoTargetSeason { get; set; } = false;
        public bool MediaInfoTargetSeries { get; set; } = false;

        // Tag output targets (what level to tag when scanning episodes)
        public bool TagTargetEpisode { get; set; } = false;
        public bool TagTargetSeason  { get; set; } = false;
        public bool TagTargetSeries  { get; set; } = false;

        // Collection output targets (what level to add to collection when scanning episodes)
        public bool CollectionTargetEpisode { get; set; } = false;
        public bool CollectionTargetSeason  { get; set; } = false;
        public bool CollectionTargetSeries  { get; set; } = false;

        public bool EnableHomeSection { get; set; } = false;
        public List<string> HomeSectionUserIds { get; set; } = new List<string>();
        public string HomeSectionLibraryId { get; set; } = "auto";
        public string HomeSectionSettings { get; set; } = "{}";
        public List<HomeSectionTracking> HomeSectionTracked { get; set; } = new List<HomeSectionTracking>();

        public bool EnablePlaylist { get; set; } = false;
        public string PlaylistName { get; set; } = "";
        public List<string> PlaylistUserIds { get; set; } = new List<string>();
        public List<PlaylistMapping> PlaylistMappings { get; set; } = new List<PlaylistMapping>();
        // Your Next Watch: true once the one-time move of the Home Screen tab's users to the
        // Playlist tab (HomeScreenCompanionTask.NormalizeNextWatch) has been done, so an emptied
        // Playlist user list stays empty.
        public bool NextWatchUsersMigrated { get; set; } = false;
        // Your Next Watch: the history window in days (titles finished in it are the user's taste),
        // and whether favourites and the user's own ratings count.
        public int NextWatchSeedDays { get; set; } = 90;
        public bool NextWatchUseTaste { get; set; } = true;
        // The look of every playlist this source makes (same for all its users, also Your Next
        // Watch): Overview, and a Primary / Backdrop image, generated in a CollectionArtRenderer
        // style or uploaded (style "" = the uploaded image; none = Emby's own). Title as CollectionArtTitle.
        public string PlaylistDescription { get; set; } = "";
        public string PlaylistPosterPath { get; set; } = "";
        public string PlaylistPosterStyle { get; set; } = "";
        public string PlaylistBackgroundStyle { get; set; } = "";
        public string PlaylistBackgroundPath { get; set; } = "";
        public string PlaylistArtTitle { get; set; } = "";
        // Customise options of the generated playlist poster / background (ArtOptions JSON; "" = the style's own look).
        public string PlaylistPosterOptions { get; set; } = "";
        public string PlaylistBackgroundOptions { get; set; } = "";

        // Create as top-list (Home Screen tab): the source's home row is a ranked top-list (its own hidden library with
        // numbered posters) instead of a plain row. Users, title, position, display mode, image type
        // and card size come from the Home Screen tab; the TopLists entry is derived from this
        // source on every save (see SourceTopLists).
        public bool EnableTopList { get; set; } = false;
        // "Auto" (movies or TV shows by the source's titles, see SourceTopLists.ResolveAutoTypes), "Movies" or "Shows".
        public string TopListContentType { get; set; } = "Auto";
        public int TopListMaxItems { get; set; } = 0;
        public string TopListBadgeStyle { get; set; } = "neutral";
        public string TopListBadgeOptions { get; set; } = "";
        public string TopListRealPoster { get; set; } = "";
        // The libraries the top-list takes its titles from (empty = all, see TopListLibraries).
        public List<string> TopListLibraryIds { get; set; } = new List<string>();

        // Recently Added TV (RecentTv): a show can have several entries in the row, not only its latest.
        // The number of entries is Limit.
        public bool RecentMultiplePerShow { get; set; } = false;

        public DateTime LastModified { get; set; } = DateTime.MinValue;
    }

    public class PlaylistMapping
    {
        public string UserId { get; set; } = "";
        public string PlaylistId { get; set; } = ""; // Guid of the playlist BaseItem
        public List<long> LastSyncedItemIds { get; set; } = new List<long>(); // media InternalIds from last sync
    }

    public class TopListHomeSection
    {
        public string TagName { get; set; } = "";
        public int MaxItems { get; set; } = 0;
        public List<string> HomeSectionUserIds { get; set; } = new List<string>();
        public string HomeSectionLibraryId { get; set; } = "auto";
        public string HomeSectionSettings { get; set; } = "{}";
        public List<HomeSectionTracking> HomeSectionTracked { get; set; } = new List<HomeSectionTracking>();
        // "Movies" (default) or "Shows" — see ShowTopList.
        public string ContentType { get; set; } = "Movies";
        // Made by a source's Create as top-list (SourceTopLists): edited there, not in the Top-Lists tab.
        public bool FromSource { get; set; } = false;
        // The libraries its titles come from (empty = all, see TopListLibraries). A source's list gets
        // them from its source; a manual list keeps what its search is narrowed to.
        public List<string> LibraryIds { get; set; } = new List<string>();

        // Legacy, for migration only (stoep-labs fork, see LegacyForkCleanup): the fork's tag-based
        // show lists.
        public List<ShowTopListEntry> ShowEntries { get; set; } = new List<ShowTopListEntry>();
        public string ShowSourceTag { get; set; } = "";
        public List<string> ShowParkedSeriesIds { get; set; } = new List<string>();
    }

    // Legacy, for migration only: one ranked series of a fork show list and the tag it was given.
    public class ShowTopListEntry
    {
        public string SeriesId { get; set; } = "";
        public string TagName { get; set; } = "";
    }

    public class HomeSectionTracking
    {
        public string UserId { get; set; } = "";
        public string SectionId { get; set; } = "";
        // A rotating row (RotatingRow): the title and content it last got.
        public string RowTitle { get; set; } = "";
        public string RowShows { get; set; } = "";
    }

    // One item of a "Rotating from existing" source: a "Collection", "Tag" or "Playlist" (by name),
    // and the name that goes in the row's title ("" = its own name).
    public class RotationItem
    {
        public string Kind { get; set; } = "Collection";
        public string Value { get; set; } = "";
        public string Name { get; set; } = "";
    }

    // What groups deleted on the settings page left behind, waiting for the next full run to
    // remove it (deleted_groups.xml in the plugin data folder).
    public class DeletedGroupCleanup
    {
        public List<RemovedHomeRow> HomeRows { get; set; } = new List<RemovedHomeRow>();
        public List<RemovedPlaylist> Playlists { get; set; } = new List<RemovedPlaylist>();
    }

    public class RemovedPlaylist
    {
        public string GroupName { get; set; } = "";
        public string UserId { get; set; } = "";
        public string PlaylistId { get; set; } = "";
    }

    public class RemovedHomeRow
    {
        public string GroupName { get; set; } = "";
        public string UserId { get; set; } = "";
        public string SectionId { get; set; } = "";
        public string SectionMarker { get; set; } = "";
        public string HomeSectionSettings { get; set; } = "{}";
        // The title the row got when its Custom Title was empty (the group's name, else its tag).
        public string DefaultTitle { get; set; } = "";
        // What the row showed, so it is found by that when its id is gone (see
        // HomeScreenCompanionTask.SourceRowShows). Empty in files written before 4.8.0.x.
        public string SectionType { get; set; } = "";
        public string Tag { get; set; } = "";
        public string CollectionName { get; set; } = "";
        public string HomeSectionLibraryId { get; set; } = "";
        public string PlaylistId { get; set; } = "";
    }

    public class MediaInfoFilter
    {
        public string Operator { get; set; } = "AND";
        public List<string> Criteria { get; set; } = new List<string>();
        public string GroupOperator { get; set; } = "AND";
    }

    public class SavedMediaInfoFilter
    {
        public string Name { get; set; } = "";
        public List<MediaInfoFilter> Filters { get; set; } = new List<MediaInfoFilter>();
    }

    public class DateInterval
    {
        public string Type { get; set; } = "SpecificDate";
        public DateTime? Start { get; set; }
        public DateTime? End { get; set; }
        public string DayOfWeek { get; set; } = "Friday";
        // "TimeOfDay" only: active from FromTime to ToTime ("HH:mm", server time) on the days in
        // DayOfWeek (empty = every day). A window past midnight (22:00 → 02:00) is allowed.
        public string FromTime { get; set; } = "";
        public string ToTime { get; set; } = "";
        // "MovingDate" (Yearly weekday) and "Easter": every year around a date that moves — the
        // Occurrence-th ("1".."4" or "last") DayOfWeek (one weekday name) of Month, or for "Easter"
        // (or a MovingDate with Occurrence "easter") Western Easter Sunday, weekday and month ignored;
        // active from DaysBefore days before to DaysAfter days after. "Advent" (first Sunday of
        // Advent through Christmas Day) and "Friday13" (every Friday the 13th) use the same
        // DaysBefore / DaysAfter.
        public string Occurrence { get; set; } = "1";
        public int Month { get; set; } = 1;
        public int DaysBefore { get; set; } = 0;
        public int DaysAfter { get; set; } = 0;
    }
}
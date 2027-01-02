using MediaBrowser.Common.Net;
using MediaBrowser.Controller.Collections;
using MediaBrowser.Controller.Playlists;
using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Library;
using MediaBrowser.Controller.Providers;
using MediaBrowser.Model.Entities;
using MediaBrowser.Model.IO;
using MediaBrowser.Model.Logging;
using MediaBrowser.Model.Querying;
using MediaBrowser.Model.Serialization;
using MediaBrowser.Model.Tasks;
using MediaBrowser.Model.Users;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;

namespace HomeScreenCompanion
{
    public class HomeScreenCompanionTask : IScheduledTask
    {
        private readonly ILibraryManager _libraryManager;
        private readonly ICollectionManager _collectionManager;
        private readonly IUserManager _userManager;
        private readonly IUserViewManager _userViewManager;
        private readonly IUserDataManager _userDataManager;
        private readonly IHttpClient _httpClient;
        private readonly IJsonSerializer _jsonSerializer;
        private readonly PluginLogger _logger;
        private readonly ILibraryMonitor _libraryMonitor;
        private readonly IPlaylistManager _playlistManager;
        private readonly IProviderManager _providerManager;
        private readonly IFileSystem _fileSystem;
        private RunLog _log;

        public static HomeScreenCompanionTask? Instance { get; private set; }
        public static string LastRunStatus { get; private set; } = "Never";
        public static List<string> ExecutionLog { get; } = new List<string>();
        public static bool IsRunning { get; private set; } = false;
        public static DateTime? LastStartedUtc { get; private set; }

        private static void PersistLog() { Progress.Clear(); LogStore.Save(LogStore.Sync, ExecutionLog, LastRunStatus, LastStartedUtc); }
        /// <summary>The step a running sync / Run Group is on, shown next to "Running" on the page.</summary>
        internal static RunProgress Progress { get; } = new RunProgress();

        // Brings back the last run's log and status after a server restart.
        internal static void RestoreLog()
        {
            var saved = LogStore.Load(LogStore.Sync);
            if (saved == null || IsRunning) return;
            lock (ExecutionLog)
            {
                if (ExecutionLog.Count > 0) return;
                ExecutionLog.AddRange(saved.Lines ?? new List<string>());
            }
            LastRunStatus = LogStore.RestoredStatus(saved.Status);
            LastStartedUtc = saved.StartedUtc;
        }

        private struct CachedMediaInfo
        {
            public bool Is4k, Is8k, Is1440, Is1080, Is720, IsSd;
            // Emby gave the file a resolution label we know (see ApplyResolution). False = not probed
            // or an unknown word: such a file matches no resolution rule, not even "not 1080p".
            public bool ResolutionKnown;
            public bool IsHevc, IsAv1, IsH264;
            public bool IsHdr, IsHdr10, IsDv;
            public bool IsAtmos, IsTrueHd, IsDtsHdMa, IsDts, IsAc3, IsAac;
            public bool Is71, Is51, IsStereo, IsMono;
            public HashSet<string> AudioLanguages;
            public double? DateModifiedDays;
            public double? FileSizeMb;
            public int? VideoBitRate;  // kbps, the highest video stream's (BestCopy)
            // Music-specific fields
            public int? BitRate;       // kbps
            public int? SampleRate;    // Hz
            public int? BitsPerSample; // bit depth
            public int? TrackNumber;   // IndexNumber on the item
            public int? DiscNumber;    // ParentIndexNumber on the item
        }

        // Utökar ItemsQuery med IsUnplayed så att Embys JSON-serialisering inkluderar fältet.
        // IsPlayed finns nativt i ItemsQuery (Emby 4.10.0.10+) och sätts via basklassen.
        private class ExtendedItemsQuery : ItemsQuery
        {
            public bool? IsUnplayed { get; set; }
        }

        internal class GroupRunStats
        {
            public string? DisplayName;
            public string? GroupName;   // the group's Name (with TagName: its key in GroupIssues)
            public string? SourceType;
            public bool Skipped;
            public string? SkipReason;
            public string? ErrorMessage;
            public int ListCount;
            public int MatchCount;
            public string? RecentEntries;   // Recently Added TV: "1 show, 19 seasons, 10 episodes"
            public int DatesChanged;        // Recently Added TV: seasons and shows whose Date added was set or put back (RecentTvDates)
            public string? LimitShort;   // "9 of 10": the run put fewer titles in than Limit
            public bool EnableTag;
            public List<string> Tags = new List<string>();   // TagName and the source's extra tags
            public int TagsAdded;
            public int TagsRemoved;
            public bool EnableCollection;
            public bool CollectionCreated;
            public int CollectionItemsAdded;
            public int CollectionItemsRemoved;
            public bool EnableHomeSection;
            public bool HomeSectionSynced;
            public int HomeSectionUserCount;
            public bool HomeSectionRemoved;
            public bool BoxSetHse;   // tag applied to BoxSet only, not to items
            public bool BoxSetFound; // the target BoxSet was found in the library
            public int BoxSetTaggedCount; // how many BoxSets were successfully tagged (for merged log display)
            public string? TagName;
            public string? CollectionName;
            public int GroupIndex;
            public int GroupTotal;
            // Display-only fields used by the execution log
            public string? SourceLabel;                 // "Trakt", "AI · OpenAI", "Smart playlist", ...
            public bool EnablePlaylist;
            public string? PlaylistName;
            public int PlaylistUsersTotal;
            public int PlaylistUsersCreated;
            public int PlaylistUsersUpdated;
            public int PlaylistUsersFailed;
            public List<string> Warnings = new List<string>();
            // A source could not be read (HTTP error, no API key …): reported as an error, but the
            // group is handled exactly as for the matching "returned 0 items" warning.
            public List<string> Errors = new List<string>();
            public List<string> MissingItems = new List<string>(); // list titles not found in the library
            public long ElapsedMs;
        }

        private readonly MediaBrowser.Model.Activity.IActivityManager _activityManager;

        public HomeScreenCompanionTask(ILibraryManager libraryManager, ICollectionManager collectionManager, IPlaylistManager playlistManager, IUserManager userManager, IUserViewManager userViewManager, IUserDataManager userDataManager, IHttpClient httpClient, IJsonSerializer jsonSerializer, ILogManager logManager, ILibraryMonitor libraryMonitor, IProviderManager providerManager, IFileSystem fileSystem, MediaBrowser.Model.Activity.IActivityManager activityManager)
        {
            _activityManager = activityManager;
            _libraryManager = libraryManager;
            _collectionManager = collectionManager;
            _userManager = userManager;
            _userViewManager = userViewManager;
            _userDataManager = userDataManager;
            _httpClient = httpClient;
            _jsonSerializer = jsonSerializer;
            _logger = PluginLog.Wrap(logManager.GetLogger("HomeScreenCompanion"), "Sync");
            _libraryMonitor = libraryMonitor;
            _playlistManager = playlistManager;
            _providerManager = providerManager;
            _fileSystem = fileSystem;
            _log = new RunLog(ExecutionLog, _logger, "", false);
            Instance = this;
        }

        public string Key => "HomeScreenCompanionSyncTask";
        public string Name => "Tag & Collection Sync";
        public string Description => "Syncs tags and collections from MDBList, Trakt, Playlists and Local Media.";
        public string Category => "Home Screen Companion";

        public IEnumerable<TaskTriggerInfo> GetDefaultTriggers()
        {
            return new[] { new TaskTriggerInfo { Type = TaskTriggerInfo.TriggerDaily, TimeOfDayTicks = TimeSpan.FromHours(4).Ticks } };
        }

        public async Task Execute(CancellationToken cancellationToken, IProgress<double> progress)
        {
            // One run at a time (see RunGate): a running Run Group or other sync finishes first.
            using (await RunGate.EnterAsync(Name, _logger, cancellationToken).ConfigureAwait(false))
                await ExecuteCore(cancellationToken, progress).ConfigureAwait(false);
        }

        private async Task ExecuteCore(CancellationToken cancellationToken, IProgress<double> progress)
        {
            IsRunning = true;
            try
            {
                lock (ExecutionLog) ExecutionLog.Clear();
                LastStartedUtc = DateTime.UtcNow;
                LastRunStatus = "Running...";

                var config = Plugin.Instance?.Configuration;
                if (config == null) return;
                _writtenTags = BuildWrittenTags(config);
                _deletedGroupRowsRemoved = 0;
                lock (_appliedPicks) _appliedPicks.Clear();
                _userStatus = UserStatus.Read(_userManager);

                // The detail lines are always made: the plugin's log file gets them all, the page
                // shows them only with Extended log on (RunLog).
                bool debug = true;
                bool dryRun = config.DryRunMode;
                bool logMissing = config.LogMissingItems;
                _log = new RunLog(ExecutionLog, _logger, "", config.ExtendedConsoleOutput, Progress);

                var startTime = DateTime.Now;
                var runTimer = System.Diagnostics.Stopwatch.StartNew();
                _log.Rule();
                _log.Info($"Home Screen Companion v{Plugin.Instance?.Version}  ·  {startTime:yyyy-MM-dd HH:mm}  ·  Full sync");
                if (dryRun) _log.Warn("DRY RUN — nothing will be changed, the log shows what would happen");
                GentleMode.Announce(_log);

                var allItems = _libraryManager.GetItemList(new InternalItemsQuery
                {
                    IncludeItemTypes = BuildItemTypes(config),
                    Recursive = true,
                    IsVirtualItem = false
                }).ToList();

                // Items that live under the top-list folder are .strm virtual copies — never tag them
                // so they don't bleed into tag-based home screen sections.
                var topListsFolder = Path.Combine(Plugin.Instance!.DataFolderPath, "toplists") + Path.DirectorySeparatorChar;

                var imdbLookup = new Dictionary<string, List<BaseItem>>(StringComparer.OrdinalIgnoreCase);
                foreach (var item in allItems)
                {
                    if (item.LocationType != LocationType.FileSystem) continue;
                    if (!string.IsNullOrEmpty(item.Path) &&
                        (item.Path.StartsWith(topListsFolder, StringComparison.OrdinalIgnoreCase) || RankedCollections.IsRankedPath(item.Path)))
                        continue;
                    var imdb = item.GetProviderId("Imdb");
                    if (!string.IsNullOrEmpty(imdb))
                    {
                        if (!imdbLookup.ContainsKey(imdb)) imdbLookup[imdb] = new List<BaseItem>();
                        imdbLookup[imdb].Add(item);
                    }
                }

                // Candidates for local matching (MediaInfo filters, AI title fallback) — top-list
                // copies share genre/year/media info with their original and must never match.
                // allItems itself still includes them so stale managed tags get cleaned off.
                var matchableItems = allItems.Where(i => string.IsNullOrEmpty(i.Path)
                    || !(i.Path.StartsWith(topListsFolder, StringComparison.OrdinalIgnoreCase) || RankedCollections.IsRankedPath(i.Path))).ToList();

                int movieCount = allItems.Count(i => i.GetType().Name.Contains("Movie"));
                int seriesCount = allItems.Count(i => i.GetType().Name.Contains("Series"));
                int activeGroupTotal = config.Tags.Count(t => t.Active && !string.IsNullOrWhiteSpace(t.Tag));
                _log.Info($"  Library: {movieCount:N0} movies, {seriesCount:N0} series");
                _log.Info($"  Groups: {activeGroupTotal} active");
                RefreshTitleRefs(config.Tags, dryRun);
                _log.Rule();
                _log.Debug($"Library scan: {allItems.Count:N0} items, {imdbLookup.Count:N0} with IMDb id  ·  {RunLog.Elapsed(runTimer.Elapsed)}");

                var fetcher = new ListFetcher(_httpClient, _jsonSerializer);
                var missingRun = config.ShowMissingTitles ? new MissingTitles.Run() : null;
                var desiredTagsMap = new Dictionary<Guid, HashSet<string>>();
                var allScannedEpisodeItems = new Dictionary<Guid, BaseItem>();
                var allScannedSeasonItems = new Dictionary<Guid, BaseItem>();
                var desiredCollectionsMap = new Dictionary<string, HashSet<long>>(StringComparer.OrdinalIgnoreCase);
                // Ranked collections (experimental): each collection's items in list order.
                var collectionOrder = new Dictionary<string, List<BaseItem>>(StringComparer.OrdinalIgnoreCase);
                var collectionDescriptions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                var collectionSortNames = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                var collectionSources = new Dictionary<string, TagConfig>(StringComparer.OrdinalIgnoreCase);
                // Tag art (ApplyTagArt): the source that owns each tag and its titles in list order,
                // across all flat entries of the tag.
                var tagArtSources = new Dictionary<string, TagConfig>(StringComparer.OrdinalIgnoreCase);
                var tagArtTitles = new Dictionary<string, List<BaseItem>>(StringComparer.OrdinalIgnoreCase);
                var managedTags = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var activeCollections = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var failedFetches = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                // A group with several sources (URLs / local sources) is stored as one flat TagConfig per
                // source. Playlists and rank files must be built from the union of all sources in the group,
                // so they are accumulated here and written once after the loop.
                var groupPlaylistItems = new Dictionary<string, (TagConfig Owner, List<BaseItem> Items, HashSet<Guid> Seen)>(StringComparer.OrdinalIgnoreCase);
                // "Your Next Watch": one list per user, written to that user's own playlist.
                var nextWatchByGroup = new Dictionary<string, (TagConfig Owner, Dictionary<string, List<BaseItem>> PerUser)>(StringComparer.OrdinalIgnoreCase);
                var rankIdsByTag = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
                // Each group's matched titles in list order, per tag, for the source's top-list (TopListMembers),
                // and the groups that failed with their titles kept (their part is kept too).
                var memberItemsByGroup = new Dictionary<string, Dictionary<string, List<BaseItem>>>(StringComparer.OrdinalIgnoreCase);
                var failedGroups = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                // Groups where a source failed / returned nothing — their playlists are left untouched
                var playlistGroupsToSkip = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

                // managedTags = tags of every configured group + tags from the history file. The
                // history holds tags of groups that have since been deleted, so this run can take
                // them off the items once; afterwards they are dropped from the history (see
                // below) and the tag is free to be used by hand again.
                var previouslyManagedTags = LoadFileHistory("homescreencompanion_history.txt");
                foreach (var t in previouslyManagedTags) managedTags.Add(t);
                var configuredTags = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                // Tags of deleted groups that could not be taken off every item — kept in the
                // history so the next run tries again.
                var orphanCleanupFailed = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

                var previouslyManagedCollections = LoadFileHistory("homescreencompanion_collections.txt");
                // Imported collections (TagConfig.CollectionImported): remembered for good, so they
                // are kept even after their source is gone from the config.
                var importedCollections = RecordImportedCollections(config);
                // Also track collection names from inactive groups so they get cleaned up
                // even if their collection was never recorded in the history file
                foreach (var tc in config.Tags)
                {
                    if (tc.EnableCollection && !string.IsNullOrWhiteSpace(tc.Tag))
                    {
                        string cn = CollectionNameOf(tc);
                        if (!previouslyManagedCollections.Contains(cn))
                            previouslyManagedCollections.Add(cn);
                    }
                }

                TagCacheManager.Instance.Initialize(Plugin.Instance.DataFolderPath, _jsonSerializer);
                TagCacheManager.Instance.ClearCache();
                // Real-time tagging may put back a tag something else keeps removing again (its guard starts over).
                if (!dryRun) RealTimeTagger.ForgetHistory();

                double step = 30.0 / (config.Tags.Count > 0 ? config.Tags.Count : 1);
                double currentProgress = 0;

                var seriesEpisodeCache = new Dictionary<long, BaseItem>();

                var personCache = new Dictionary<string, HashSet<long>>(StringComparer.OrdinalIgnoreCase);
                {
                    bool anyEpisodePersonCriteria = config.Tags.Any(t => t.Active
                        && TagConfigTargetsEpisodes(t)
                        && GetAllCriteria(t).Any(c => { var s = c.TrimStart('!'); return s.StartsWith("Actor:") || s.StartsWith("Director:") || s.StartsWith("Writer:"); }));
                    var allPersonCriteria = config.Tags
                        .Where(t => t.Active && (t.MediaInfoFilters?.Count > 0 || t.MediaInfoConditions?.Count > 0))
                        .SelectMany(t => (t.MediaInfoFilters ?? new List<MediaInfoFilter>())
                            .SelectMany(f => f.Criteria ?? new List<string>())
                            .Concat(t.MediaInfoConditions ?? new List<string>()))
                        .Select(c => c.Length > 0 && c[0] == '!' ? c.Substring(1) : c)
                        .Distinct(StringComparer.OrdinalIgnoreCase);
                    BaseItem[]? allPersonsGlobal = null;
                    foreach (var c in allPersonCriteria)
                    {
                        var p = SplitTextCriterion(c);
                        if ((p.Length == 2 || (p.Length == 3 && (p[1] == "exact" || p[1] == "contains")))
                            && (p[0] == "Actor" || p[0] == "Director" || p[0] == "Writer")
                            && Enum.TryParse<MediaBrowser.Model.Entities.PersonType>(p[0], out var personTypeEnum))
                        {
                            string matchOp = p.Length == 3 ? p[1] : "exact";
                            string personNameRaw = p.Length == 3 ? p[2].Trim() : p[1].Trim();
                            var personTypes = anyEpisodePersonCriteria && p[0] == "Actor"
                                ? new[] { personTypeEnum, MediaBrowser.Model.Entities.PersonType.GuestStar }
                                : new[] { personTypeEnum };
                            foreach (var singleName in personNameRaw.Split(new[] { ',', '\n', '\r' }, StringSplitOptions.RemoveEmptyEntries).Select(n => n.Trim()).Where(n => n.Length > 0))
                            {
                                if (matchOp == "contains")
                                {
                                    string containsKey = $"{p[0]}:contains:{singleName}";
                                    if (personCache.ContainsKey(containsKey)) continue;
                                    allPersonsGlobal ??= _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Person" } }).ToArray();
                                    var combinedIds = new HashSet<long>();
                                    foreach (var matchingPerson in allPersonsGlobal.Where(person => person.Name?.IndexOf(singleName, StringComparison.OrdinalIgnoreCase) >= 0))
                                    {
                                        foreach (var mi in _libraryManager.GetItemList(new InternalItemsQuery
                                        {
                                            PersonIds = new[] { matchingPerson.InternalId },
                                            PersonTypes = personTypes,
                                            IncludeItemTypes = anyEpisodePersonCriteria ? new[] { "Movie", "Series", "Episode" } : new[] { "Movie", "Series" },
                                            Recursive = true,
                                            IsVirtualItem = false
                                        })) combinedIds.Add(mi.InternalId);
                                    }
                                    personCache[containsKey] = combinedIds;
                                }
                                else
                                {
                                    string indivKey = p.Length == 3 ? $"{p[0]}:{p[1]}:{singleName}" : $"{p[0]}:{singleName}";
                                    if (personCache.ContainsKey(indivKey)) continue;
                                    var personItem = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Person" }, Name = singleName }).FirstOrDefault();
                                    personCache[indivKey] = personItem == null ? new HashSet<long>() :
                                        _libraryManager.GetItemList(new InternalItemsQuery
                                        {
                                            PersonIds = new[] { personItem.InternalId },
                                            PersonTypes = personTypes,
                                            IncludeItemTypes = anyEpisodePersonCriteria ? new[] { "Movie", "Series", "Episode" } : new[] { "Movie", "Series" },
                                            Recursive = true,
                                            IsVirtualItem = false
                                        }).Select(x => x.InternalId).ToHashSet();
                                }
                            }
                        }
                    }
                }

                var collectionMembershipCache = new Dictionary<string, HashSet<long>>(StringComparer.OrdinalIgnoreCase);
                {
                    var allCollPlCriteria = config.Tags
                        .Where(t => t.Active && (t.MediaInfoFilters?.Count > 0 || t.MediaInfoConditions?.Count > 0))
                        .SelectMany(t => GetAllCriteria(t))
                        .Select(c => c.Length > 0 && c[0] == '!' ? c.Substring(1) : c)
                        .Where(c => c.StartsWith("Collection:", StringComparison.OrdinalIgnoreCase) || c.StartsWith("Playlist:", StringComparison.OrdinalIgnoreCase))
                        .Distinct(StringComparer.OrdinalIgnoreCase);
                    Dictionary<string, List<long>>? versionIdsByKey = null;
                    foreach (var crit in allCollPlCriteria)
                    {
                        var colonIdx = crit.IndexOf(':');
                        if (colonIdx < 1) continue;
                        var sourceKind = crit.Substring(0, colonIdx);
                        var sourceNamesRaw = crit.Substring(colonIdx + 1).Trim();
                        string[] folderTypes = sourceKind.Equals("Playlist", StringComparison.OrdinalIgnoreCase)
                            ? new[] { "Playlist" } : new[] { "BoxSet" };
                        foreach (var singleName in SplitCommaValues(sourceNamesRaw))
                        {
                            var indivKey = sourceKind + ":" + singleName;
                            if (collectionMembershipCache.ContainsKey(indivKey)) continue;
                            var folder = _libraryManager.GetItemList(new InternalItemsQuery
                            {
                                IncludeItemTypes = folderTypes,
                                Recursive = true
                            }).FirstOrDefault(i => string.Equals(i.Name, singleName, StringComparison.OrdinalIgnoreCase));
                            if (folder == null) { collectionMembershipCache[indivKey] = new HashSet<long>(); continue; }
                            var members = sourceKind.Equals("Playlist", StringComparison.OrdinalIgnoreCase)
                                ? _libraryManager.GetItemList(new InternalItemsQuery { ListIds = new[] { folder.InternalId } })
                                : _libraryManager.GetItemList(new InternalItemsQuery { CollectionIds = new[] { folder.InternalId }, IsVirtualItem = false });
                            collectionMembershipCache[indivKey] = MembershipIds(members, allItems, ref versionIdsByKey);
                        }
                    }
                }

                var mediaInfoCache = new Dictionary<long, CachedMediaInfo>();
                _otherVersions.Clear();
                _seriesInfo.Clear();
                _tmdb = new TmdbRatings(config.TmdbApiKey, _httpClient, _jsonSerializer);
                // No source has a TMDb Rating / Votes rule any more: the saved ratings go.
                if (!dryRun && !config.Tags.Any(TmdbRatings.Uses)) TmdbRatings.DeleteFile();
                if (config.Tags.Any(t => t.Active && NeedsMediaDetails(t)))
                {
                    foreach (var item in allItems)
                    {
                        // A show's details come from all its episodes, made when a rule needs them (SeriesMediaInfo).
                        if (item.LocationType != LocationType.FileSystem || IsSeries(item)) continue;
                        mediaInfoCache[item.InternalId] = ExtractMediaInfo(item);
                    }
                }

                var userDataCache = new Dictionary<(Guid, long), (bool Played, DateTimeOffset? LastPlayedDate, int PlayCount)>();
                var seriesLastPlayedCache = new Dictionary<(Guid, long), DateTimeOffset?>();
                StartPopularity(allItems);
                StartPlaybackHistory(config, config.Tags.Where(t => t.Active));
                var preloadedUsers = _userManager.GetUserList(new UserQuery { IsDisabled = false });

                var activeTagOverrides = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var activeCollectionOverrides = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                // When several overrides for one tag (or collection) are in schedule at once, the first
                // one in the list that finds items owns it; the others are skipped.
                var overrideOwnerByTag = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                var overrideOwnerByCollection = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                foreach (var tc in config.Tags)
                {
                    if (!tc.Active || !tc.OverrideWhenActive || string.IsNullOrWhiteSpace(tc.Tag)) continue;
                    if (!IsScheduleActive(tc.ActiveIntervals)) continue;
                    activeTagOverrides.Add(tc.Tag.Trim());
                    if (tc.EnableCollection)
                    {
                        var overrideCName = CollectionNameOf(tc);
                        activeCollectionOverrides.Add(overrideCName);
                    }
                }

                // Determine which pre-loads are needed based on active group criteria
                bool _needsSeriesLastPlayed = config.Tags.Any(t => t.Active && GetAllCriteria(t).Any(c =>
                    c.TrimStart('!').Split(':') is var _p && _p.Length == 4 && _p[0] == "LastPlayed"));
                bool _needsItemUserData = _needsSeriesLastPlayed || config.Tags.Any(t => t.Active && GetAllCriteria(t).Any(c =>
                {
                    var _p2 = c.TrimStart('!').Split(':');
                    return _p2[0] == "IsPlayed" || _p2[0] == "PlayCount" || _p2[0] == "WatchedByCount";
                }));

                if (_needsItemUserData && preloadedUsers?.Length > 0)
                {
                    // Pre-populate userDataCache for all top-level items (movies + series).
                    // Covers lazy GetUserData calls for IsPlayed / PlayCount / WatchedByCount / LastPlayed on movies.
                    foreach (var _user in preloadedUsers)
                    {
                        foreach (var _topItem in allItems)
                        {
                            var _k = (_user.Id, _topItem.InternalId);
                            if (userDataCache.ContainsKey(_k)) continue;
                            userDataCache[_k] = UserDataOf(_user, _topItem);
                        }
                    }
                }

                if (_needsSeriesLastPlayed && preloadedUsers?.Length > 0)
                {
                    // Every show's last play per user (seriesLastPlayedCache), from all episodes at once.
                    // Without this, Execute() falls back to O(series × users) lazy GetItemList calls during the scan.
                    var _allEps = _libraryManager.GetItemList(new InternalItemsQuery
                    {
                        IncludeItemTypes = new[] { "Episode" },
                        Recursive = true,
                        IsVirtualItem = false
                    });
                    PreloadSeriesLastPlayed(preloadedUsers, _allEps, userDataCache, seriesLastPlayedCache);
                }

                _log.Debug($"Caches ready after {RunLog.Elapsed(runTimer.Elapsed)}  ·  media-info {mediaInfoCache.Count:N0} items  ·  user-data {userDataCache.Count:N0} entries for {preloadedUsers?.Length ?? 0} users  ·  person lookups {personCache.Count}  ·  collection/playlist lookups {collectionMembershipCache.Count}");
                _log.Blank();
                _log.Info("» Fetching sources");
                var phaseTimer = System.Diagnostics.Stopwatch.StartNew();

                var statsList = new List<GroupRunStats>();
                var statsByGroupKey = new Dictionary<string, GroupRunStats>(StringComparer.OrdinalIgnoreCase);
                int activeGroupIdx = 0;
                bool aiConfigChanged = false;
                var tagAddedByTag = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
                var tagRemovedByTag = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
                var collCreatedSet = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var collChangedArt = new List<(string Name, TagConfig Source, IList<BaseItem> Items)>();
                var collItemsAdded = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
                var collItemsRemoved = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);

                // Process OverrideWhenActive entries first so they can remove themselves from
                // activeTagOverrides before non-override entries for the same tag are evaluated.
                // A rotating source reads and writes no titles: ManageHomeSections does its row.
                var orderedTags = config.Tags
                    .Where(t => t.OverrideWhenActive)
                    .Concat(config.Tags.Where(t => !t.OverrideWhenActive))
                    .Where(t => !RotatingRow.Is(t))
                    .ToList();

                // A group with several URLs is stored as one flat entry per URL. Its fetch lines wait
                // until its last entry is done: only then is it known whether every URL came back
                // empty, and the "other lists were used" messages become "being cleared".
                var fetchEntriesLeft = orderedTags.Where(t => t.Active && !string.IsNullOrWhiteSpace(t.Tag))
                    .GroupBy(GroupKey, StringComparer.OrdinalIgnoreCase)
                    .ToDictionary(g => g.Key, g => g.Count(), StringComparer.OrdinalIgnoreCase);
                var heldFetchLines = new Dictionary<string, List<GroupRunStats>>(StringComparer.OrdinalIgnoreCase);
                var groupsWithItems = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var clearedIfAllEmpty = new Dictionary<string, List<(List<string> Messages, int Index, string Text)>>(StringComparer.OrdinalIgnoreCase);
                void FlushFetchLines(string key)
                {
                    if (!groupsWithItems.Contains(key) && clearedIfAllEmpty.TryGetValue(key, out var notes))
                        foreach (var (messages, index, text) in notes) messages[index] = text;
                    clearedIfAllEmpty.Remove(key);
                    if (heldFetchLines.TryGetValue(key, out var held))
                        foreach (var g in held) WriteFetchLine(g);
                    heldFetchLines.Remove(key);
                }
                void FetchLineDone(GroupRunStats g, TagConfig source)
                {
                    var key = GroupKey(source);
                    if (!g.Skipped && g.ListCount > 0) groupsWithItems.Add(key);
                    if (!heldFetchLines.TryGetValue(key, out var held)) heldFetchLines[key] = held = new List<GroupRunStats>();
                    held.Add(g);
                    int left = fetchEntriesLeft.TryGetValue(key, out var n) ? n - 1 : 0;
                    fetchEntriesLeft[key] = left;
                    if (left <= 0) FlushFetchLines(key);
                }

                foreach (var tagConfig in orderedTags)
                {
                    if (string.IsNullOrWhiteSpace(tagConfig.Tag)) continue;
                    string tagName = tagConfig.Tag.Trim();
                    // Tag and the source's extra tags, all put on the same titles.
                    var outTags = tagConfig.AllTags();
                    foreach (var t in outTags)
                    {
                        managedTags.Add(t); // track all groups (active or inactive) so cleanup always runs
                        configuredTags.Add(t);
                    }
                    NormalizeNextWatch(tagConfig);

                    if (!tagConfig.Active) continue;

                    string displayName = !string.IsNullOrWhiteSpace(tagConfig.Name) ? $"{tagConfig.Name} [{tagName}]" : tagName;
                    string srcLabel = string.IsNullOrEmpty(tagConfig.SourceType) ? "External" : tagConfig.SourceType;
                    var ruleFeatures = new List<string>();
                    if (tagConfig.EnableTag && !tagConfig.OnlyCollection) ruleFeatures.Add("Tag");
                    if (tagConfig.EnableCollection) ruleFeatures.Add("Collection");
                    if (SourceTopLists.PlainRow(tagConfig)) ruleFeatures.Add("HS");
                    if (SourceTopLists.IsOn(tagConfig)) ruleFeatures.Add("Top-list");
                    string featureStr = ruleFeatures.Count > 0 ? $"  ({string.Join(", ", ruleFeatures)})" : "";

                    activeGroupIdx++;
                    var gs = new GroupRunStats
                    {
                        DisplayName = displayName,
                        GroupName = tagConfig.Name,
                        SourceType = srcLabel,
                        EnableTag = tagConfig.EnableTag && !tagConfig.OnlyCollection,
                        EnableCollection = tagConfig.EnableCollection,
                        EnableHomeSection = SourceTopLists.PlainRow(tagConfig),
                        BoxSetHse = IsBoxSetHomeSectionEntry(tagConfig),
                        TagName = tagName,
                        Tags = outTags,
                        GroupIndex = activeGroupIdx,
                        GroupTotal = activeGroupTotal,
                        SourceLabel = DescribeSource(tagConfig),
                        EnablePlaylist = tagConfig.EnablePlaylist,
                        PlaylistName = string.IsNullOrWhiteSpace(tagConfig.PlaylistName) ? tagConfig.Name : tagConfig.PlaylistName,
                        PlaylistUsersTotal = tagConfig.PlaylistUserIds?.Count ?? 0
                    };
                    // A multi-source group is stored as several flat entries; the playlist is synced once
                    // per group, so only the first entry's stats carry (and display) the playlist result.
                    if (!statsByGroupKey.ContainsKey(GroupKey(tagConfig))) statsByGroupKey[GroupKey(tagConfig)] = gs;
                    else gs.EnablePlaylist = false;

                    if (!IsScheduleActive(tagConfig.ActiveIntervals))
                    {
                        gs.Skipped = true;
                        gs.SkipReason = "not in schedule";
                        statsList.Add(gs);
                        FetchLineDone(gs, tagConfig);
                        continue;
                    }

                    if (tagConfig.SourceType == "AI" && tagConfig.AiRefreshIntervalDays > 0 &&
                        tagConfig.AiLastRunDate > DateTime.MinValue &&
                        (DateTime.UtcNow - tagConfig.AiLastRunDate).TotalDays < tagConfig.AiRefreshIntervalDays)
                    {
                        var _nextAiRun = tagConfig.AiLastRunDate.AddDays(tagConfig.AiRefreshIntervalDays);
                        gs.Skipped = true;
                        gs.SkipReason = $"AI refresh not due until {_nextAiRun:yyyy-MM-dd}";
                        // Not asked this time: the last answer stays — its tags, collection and playlist are kept.
                        failedFetches.Add(tagName);
                        failedGroups.Add(GroupKey(tagConfig));
                        if (tagConfig.EnableCollection)
                        {
                            string _aiCName = string.IsNullOrWhiteSpace(tagConfig.CollectionName) ? tagName : tagConfig.CollectionName.Trim();
                            failedFetches.Add(_aiCName);
                            activeCollections.Add(_aiCName);
                        }
                        playlistGroupsToSkip.Add(GroupKey(tagConfig));
                        statsList.Add(gs);
                        FetchLineDone(gs, tagConfig);
                        continue;
                    }

                    string cName = string.IsNullOrWhiteSpace(tagConfig.CollectionName) ? tagName : tagConfig.CollectionName.Trim();
                    gs.CollectionName = cName;

                    if (!tagConfig.OverrideWhenActive &&
                        (activeTagOverrides.Contains(tagName) ||
                         (tagConfig.EnableCollection && activeCollectionOverrides.Contains(cName))))
                    {
                        gs.Skipped = true;
                        gs.SkipReason = "overridden by a priority group with the same tag";
                        statsList.Add(gs);
                        FetchLineDone(gs, tagConfig);
                        continue;
                    }
                    if (tagConfig.OverrideWhenActive &&
                        ((overrideOwnerByTag.TryGetValue(tagName, out var _tagOwner) && _tagOwner != GroupKey(tagConfig)) ||
                         (tagConfig.EnableCollection && overrideOwnerByCollection.TryGetValue(cName, out var _collOwner) && _collOwner != GroupKey(tagConfig))))
                    {
                        gs.Skipped = true;
                        gs.SkipReason = "another priority group higher in the list is active for the same tag";
                        statsList.Add(gs);
                        FetchLineDone(gs, tagConfig);
                        continue;
                    }
                    if (tagConfig.EnableCollection)
                    {
                        activeCollections.Add(cName);
                        collectionSortNames[cName] = (tagConfig.CollectionSortName ?? "").Trim();
                        CollectCollectionMeta(tagConfig, cName, collectionDescriptions);
                        collectionSources[cName] = tagConfig;
                    }

                    // Saved without a URL / local source yet: skipped, and its tags, collection, playlist
                    // and home row stay exactly as they are (never treated as an empty list).
                    if (HasNoSourceYet(tagConfig))
                    {
                        failedFetches.Add(tagName);
                        failedGroups.Add(GroupKey(tagConfig));
                        if (tagConfig.EnableCollection) failedFetches.Add(cName);
                        playlistGroupsToSkip.Add(GroupKey(tagConfig));
                        gs.Skipped = true;
                        gs.SkipReason = NoSourceYetReason(tagConfig);
                        statsList.Add(gs);
                        FetchLineDone(gs, tagConfig);
                        currentProgress += step;
                        progress.Report(currentProgress);
                        continue;
                    }

                    _log.Step($"Fetching sources — [{gs.GroupIndex}/{gs.GroupTotal}] {StepName(tagConfig.Name, tagName)}");
                    var groupTimer = System.Diagnostics.Stopwatch.StartNew();
                    try
                    {
                        _tmdb?.BeginSource();
                        int effectiveLimit = FetchLimit(tagConfig);
                        _log.Section($"[{gs.GroupIndex}/{gs.GroupTotal}] {displayName}");
                        _log.Debug("  " + DescribeSourceDetail(tagConfig, effectiveLimit));
                        var blacklist = new HashSet<string>(tagConfig.Blacklist ?? new List<string>(), StringComparer.OrdinalIgnoreCase);
                        var matchedLocalItems = new List<BaseItem>();
                        List<BaseItem> tagOutputItems = matchedLocalItems;
                        List<BaseItem> collectionOutputItems = matchedLocalItems;
                        int matchCount = 0;
                        int? randomCounted = null;   // Random pick: the titles counted in its Max (pinned ones included)
                        string? fetchError = null;   // why a list / the AI came back empty (ListFetcher.LastError)
                        Dictionary<long, List<string>>? seriesEpisodeNamesCache = null;
                        if (GetAllCriteria(tagConfig).Any(c => c.TrimStart('!').StartsWith("EpisodeTitle:", StringComparison.OrdinalIgnoreCase)))
                        {
                            seriesEpisodeNamesCache = new Dictionary<long, List<string>>();
                            var allEpsForTitle = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Episode" }, Recursive = true, IsVirtualItem = false });
                            foreach (var ep in allEpsForTitle)
                            {
                                if (string.IsNullOrEmpty(ep.Name)) continue;
                                BaseItem? ser = null;
                                var par = ep.Parent;
                                if (par != null)
                                {
                                    if (par.GetType().Name.Contains("Series")) ser = par;
                                    else if (par.GetType().Name.Contains("Season") && par.Parent?.GetType().Name.Contains("Series") == true) ser = par.Parent;
                                }
                                if (ser == null) continue;
                                if (!seriesEpisodeNamesCache.TryGetValue(ser.InternalId, out var nl)) { nl = new List<string>(); seriesEpisodeNamesCache[ser.InternalId] = nl; }
                                nl.Add(ep.Name);
                            }
                        }
                        var passesFilters = FilterConditionsCheck(tagConfig, seriesEpisodeCache, personCache, userDataCache, mediaInfoCache,
                            preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache);

                        if (string.IsNullOrEmpty(tagConfig.SourceType) || tagConfig.SourceType == "External")
                        {
                            var fetchTimer = System.Diagnostics.Stopwatch.StartNew();
                            var items = await fetcher.FetchItems(tagConfig.Url!, effectiveLimit, config.TraktClientId, config.MdblistApiKey, config.TmdbApiKey, cancellationToken,
                                CountsTowardLimit(imdbLookup, blacklist, passesFilters), LibraryImdb(imdbLookup));
                            fetchTimer.Stop();
                            fetchError = fetcher.LastError;
                            // Entries of a JSON list left out, or a TMDb list cut at TMDb's page limit
                            // (see ListFetcher.LastNote): a warning, not a failure.
                            if (fetcher.LastNote != null) gs.Warnings.Add($"{tagConfig.Url!.Trim()}: {fetcher.LastNote}");
                            // Empty with "Preserve…" on: the URL's last good entries stand in for it (see LastGoodLists).
                            if (items.Count > 0) { if (!dryRun) LastGoodLists.Save(tagConfig.Url!, items, _jsonSerializer); }
                            else if (config.PreserveTagsOnEmptyResult && LastGoodLists.Load(tagConfig.Url!, _jsonSerializer) is var _lastGood && _lastGood != null)
                            {
                                items = _lastGood.Value.Items;
                                (ListFetcher.IsFailure(fetchError) ? gs.Errors : gs.Warnings).Add(StandInMessage(tagConfig.Url!, fetchError, _lastGood.Value.SavedUtc));
                            }
                            gs.ListCount = items.Count;
                            missingRun?.Record(tagConfig, items, i => string.IsNullOrEmpty(i.Imdb) || !blacklist.Contains(i.Imdb));
                            int _extBlacklisted = 0, _extNoImdb = 0;

                            if (items.Count > 0)
                            {
                                foreach (var extItem in items)
                                {
                                    if (string.IsNullOrEmpty(extItem.Imdb)) { _extNoImdb++; continue; }

                                    if (blacklist.Contains(extItem.Imdb))
                                    {
                                        _extBlacklisted++;
                                        _log.Debug($"    Blacklisted: {extItem.Name} ({extItem.Imdb})");
                                        continue;
                                    }

                                    if (tagConfig.EnableTag && !tagConfig.OnlyCollection && CachesWholeList(tagConfig))
                                        foreach (var t in outTags) TagCacheManager.Instance.AddToCache($"imdb_{extItem.Imdb}", t);

                                    if (imdbLookup.TryGetValue(extItem.Imdb, out var localItems))
                                    {
                                        foreach (var localItem in localItems)
                                        {
                                            if (!matchedLocalItems.Contains(localItem)) matchedLocalItems.Add(localItem);
                                        }
                                    }
                                    else
                                    {
                                        gs.MissingItems.Add($"{extItem.Name}  {extItem.Imdb}");
                                    }
                                }
                            }
                            _log.Debug($"  Fetched {gs.ListCount} items in {fetchTimer.ElapsedMilliseconds} ms  ·  {matchedLocalItems.Count} matched by IMDb id  ·  {gs.MissingItems.Count} not in library  ·  {_extBlacklisted} blacklisted  ·  {_extNoImdb} without IMDb id");
                        }
                        else if (tagConfig.SourceType == "LocalCollection" || tagConfig.SourceType == "LocalPlaylist")
                        {
                            if (!string.IsNullOrEmpty(tagConfig.LocalSourceId))
                            {
                                string[] folderTypes = tagConfig.SourceType == "LocalPlaylist"
                                    ? new[] { "Playlist" }
                                    : new[] { "BoxSet" };
                                var allFolders = _libraryManager.GetItemList(new InternalItemsQuery
                                {
                                    IncludeItemTypes = folderTypes,
                                    Recursive = true
                                });
                                var localSourceFolder = allFolders.FirstOrDefault(i =>
                                    string.Equals(i.Name, tagConfig.LocalSourceId, StringComparison.OrdinalIgnoreCase)
                                );

                                if (localSourceFolder != null)
                                {
                                    var children = new List<BaseItem>();
                                    _log.Debug($"  Found source '{localSourceFolder.Name}'  ({localSourceFolder.GetType().Name})");

                                    if (tagConfig.SourceType == "LocalCollection")
                                    {
                                        children = _libraryManager.GetItemList(new InternalItemsQuery
                                        {
                                            CollectionIds = new[] { localSourceFolder.InternalId },
                                            IsVirtualItem = false
                                        }).ToList();
                                    }
                                    else
                                    {
                                        children = _libraryManager.GetItemList(new InternalItemsQuery
                                        {
                                            ListIds = new[] { localSourceFolder.InternalId }
                                        }).ToList();
                                    }

                                    gs.ListCount = children.Count;
                                    if (children.Count == 0)
                                        gs.Warnings.Add($"'{tagConfig.LocalSourceId}' is empty (or only contains virtual items)");
                                    else
                                        _log.Debug($"  Items in source: {children.Count}");

                                    foreach (var child in children)
                                    {
                                        if (child == null) continue;

                                        BaseItem itemToTag = child;

                                        if (child.GetType().Name.Contains("PlaylistItem"))
                                        {
                                            try { 
                                                var inner = ((dynamic)child).Item; 
                                                if (inner != null) itemToTag = inner;
                                            } catch { }
                                        }

                                        if (itemToTag.GetType().Name.Contains("Episode"))
                                        {
                                            try {
                                                var series = ((dynamic)itemToTag).Series;
                                                if (series != null) itemToTag = series;
                                            } catch { }
                                        }

                                        if (!IsTaggableTopLevelItem(itemToTag))
                                            continue;

                                        // Top-list and ranked copies are never a source's titles: a copy counts as
                                        // its original (the collection mirror puts copies in the film's collections,
                                        // and a playlist can hold a copy picked from a top-list row).
                                        foreach (var title in OriginalsOf(itemToTag, imdbLookup))
                                        {
                                            var imdb = title.GetProviderId("Imdb");
                                            if (!string.IsNullOrEmpty(imdb) && blacklist.Contains(imdb))
                                            {
                                                _log.Debug($"    Blacklisted: {title.Name} ({imdb})");
                                                continue;
                                            }

                                            if (passesFilters != null && !passesFilters(title)) continue;

                                            if (!matchedLocalItems.Contains(title))
                                            {
                                                matchedLocalItems.Add(title);
                                            }
                                        }
                                    }
                                    _log.Debug($"  {matchedLocalItems.Count} usable movies/series in source");
                                }
                                else
                                {
                                    gs.Warnings.Add($"{DescribeSource(tagConfig)} '{tagConfig.LocalSourceId}' was not found in the library");
                                }

                                if (effectiveLimit < NoLimit)
                                    matchedLocalItems = FirstTitles(matchedLocalItems, effectiveLimit);
                            }
                        }
                        else if (tagConfig.SourceType == "Manual")
                        {
                            matchedLocalItems = ManualItems(tagConfig, blacklist, effectiveLimit, gs, passesFilters);
                            gs.ListCount = tagConfig.ManualItemIds?.Count ?? 0;
                            _log.Debug($"  {matchedLocalItems.Count} of {gs.ListCount} hand-picked items found");
                        }
                        else if (IsNextWatch(tagConfig))
                        {
                            Func<BaseItem, bool>? _nwAllow = null;
                            if (tagConfig.MediaInfoFilters?.Count > 0 || tagConfig.MediaInfoConditions?.Count > 0)
                                _nwAllow = item => ItemMatchesMediaInfo(item, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache,
                                    mediaInfoCache.TryGetValue(item.InternalId, out var _nwCi) ? _nwCi : (CachedMediaInfo?)null,
                                    preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache);
                            if (_nwAllow != null) await PrefetchTmdbAsync(tagConfig, matchableItems, _nwAllow, cancellationToken).ConfigureAwait(false);
                            var _nwPerUser = ComputeNextWatch(tagConfig, matchableItems, config, blacklist, _nwAllow, gs, NextWatchUserIds(tagConfig));
                            _tmdb?.ThrowIfFailed();
                            if (_nwPerUser.Count > 0 && !dryRun)
                                nextWatchByGroup[GroupKey(tagConfig)] = (tagConfig, _nwPerUser);
                            // The source's shared items (a tag or collection, when enabled): the titles picked
                            // for the most users — the same list the playlist art is drawn from.
                            matchedLocalItems = PlaylistArtItems(_nwPerUser.Values);
                        }
                        else if (RecentTv.Is(tagConfig))
                        {
                            matchedLocalItems = RecentTv.Pick(tagConfig, _libraryManager, _jsonSerializer);
                            gs.ListCount = matchedLocalItems.Count;
                            gs.RecentEntries = RecentTv.Describe(matchedLocalItems);
                            // Tagged below from these (shows are in allItems).
                            foreach (var i in matchedLocalItems)
                                if (i is MediaBrowser.Controller.Entities.TV.Season) allScannedSeasonItems.TryAdd(i.Id, i);
                                else if (i is MediaBrowser.Controller.Entities.TV.Episode) allScannedEpisodeItems.TryAdd(i.Id, i);
                        }

                        if (tagConfig.SourceType == "MediaInfo")
                        {
                            IList<BaseItem> itemsToScan;
                            if (TagConfigTargetsEpisodes(tagConfig))
                            {
                                var episodeQuery = new InternalItemsQuery
                                {
                                    IncludeItemTypes = new[] { "Episode" },
                                    Recursive = true,
                                    IsVirtualItem = false
                                };
                                // Never a top-list copy's episodes (rule 2), as matchableItems.
                                itemsToScan = _libraryManager.GetItemList(episodeQuery).Where(TopListCollectionMirror.IsOriginal).ToList();
                            }
                            else
                            {
                                itemsToScan = matchableItems;
                            }

                            bool _stopsAtMax = PopularRuleDays(tagConfig) == null && effectiveLimit < NoLimit;
                            if (!_stopsAtMax)
                                await PrefetchTmdbAsync(tagConfig, itemsToScan.Where(i => i.LocationType == LocationType.FileSystem && !blacklist.Contains(i.GetProviderId("Imdb") ?? "")),
                                    i => ItemMatchesMediaInfo(i, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache, mediaInfoCache.TryGetValue(i.InternalId, out var pci) ? pci : (CachedMediaInfo?)null,
                                        preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache), cancellationToken).ConfigureAwait(false);
                            foreach (var item in itemsToScan)
                            {
                                if (item.LocationType != LocationType.FileSystem) continue;

                                var imdb = item.GetProviderId("Imdb");
                                if (!string.IsNullOrEmpty(imdb) && blacklist.Contains(imdb)) continue;

                                CachedMediaInfo? ci = mediaInfoCache.TryGetValue(item.InternalId, out var ciVal) ? ciVal : (CachedMediaInfo?)null;
                                if (ItemMatchesMediaInfo(item, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache, ci, preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache))
                                {
                                    matchedLocalItems.Add(item);
                                    if (_stopsAtMax && matchedLocalItems.Count >= effectiveLimit) break;
                                }
                            }
                            _tmdb?.ThrowIfFailed();
                            OrderByPopularity(tagConfig, matchedLocalItems, effectiveLimit);
                            if (RandomPick.Shapes(tagConfig))
                            {
                                var _rp = ApplyRandomPick(config, tagConfig, matchedLocalItems, !dryRun, TagConfigTargetsEpisodes(tagConfig));
                                matchedLocalItems.Clear();
                                matchedLocalItems.AddRange(_rp.Items);
                                randomCounted = _rp.Counted;
                            }
                            if (!dryRun)
                                RankWeekAgo(tagName, tagConfig, itemsToScan.Where(i => i.LocationType == LocationType.FileSystem && !blacklist.Contains(i.GetProviderId("Imdb") ?? "")),
                                    i => ItemMatchesMediaInfo(i, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache, mediaInfoCache.TryGetValue(i.InternalId, out var wci) ? wci : (CachedMediaInfo?)null,
                                        preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache), effectiveLimit);
                            gs.ListCount = itemsToScan.Count;
                            if (TagConfigTargetsEpisodes(tagConfig))
                            {
                                foreach (var ep in itemsToScan)
                                    allScannedEpisodeItems.TryAdd(ep.Id, ep);
                            }
                            // Redirect matched items to the selected output level (tag and collection independently)
                            tagOutputItems = matchedLocalItems;
                            collectionOutputItems = matchedLocalItems;
                            {
                                bool scannedEpisodes = TagConfigTargetsEpisodes(tagConfig);
                                var (tEp, tSea, tSer) = EffectiveTagTargets(tagConfig);
                                var (cEp, cSea, cSer) = EffectiveCollectionTargets(tagConfig);

                                List<BaseItem> BuildOutputList(bool ep, bool sea, bool ser, bool anyNew)
                                {
                                    if (!anyNew) return scannedEpisodes ? ResolveParentSeries(matchedLocalItems) : matchedLocalItems.ToList();
                                    var list = new List<BaseItem>();
                                    var seriesOnly = matchedLocalItems.Where(i => i.GetType().Name.Contains("Series")).ToList();
                                    if (scannedEpisodes)
                                    {
                                        // Collapse up: episodes → season/series
                                        if (ep) list.AddRange(matchedLocalItems);
                                        if (sea) { var s = ResolveParentSeasons(matchedLocalItems); _log.Debug($"  Output level: {matchedLocalItems.Count} episodes → {s.Count} seasons"); list.AddRange(s); foreach (var x in s) allScannedSeasonItems.TryAdd(x.Id, x); }
                                        if (ser) { var s = ResolveParentSeries(matchedLocalItems); _log.Debug($"  Output level: {matchedLocalItems.Count} episodes → {s.Count} series"); list.AddRange(s); }
                                    }
                                    else
                                    {
                                        // Expand down: series → seasons/episodes; movies stay as-is for any target
                                        var movies = matchedLocalItems.Where(i => !i.GetType().Name.Contains("Series")).ToList();
                                        if (ser) list.AddRange(matchedLocalItems);
                                        if (sea) { var s = ResolveChildSeasons(seriesOnly); _log.Debug($"  Output level: {seriesOnly.Count} series → {s.Count} seasons"); list.AddRange(s); foreach (var x in s) allScannedSeasonItems.TryAdd(x.Id, x); list.AddRange(movies); }
                                        if (ep)  { var e = ResolveChildEpisodes(seriesOnly); _log.Debug($"  Output level: {seriesOnly.Count} series → {e.Count} episodes"); list.AddRange(e); foreach (var x in e) allScannedEpisodeItems.TryAdd(x.Id, x); list.AddRange(movies); }
                                    }
                                    return list;
                                }

                                tagOutputItems        = BuildOutputList(tEp, tSea, tSer, tEp || tSea || tSer);
                                collectionOutputItems = BuildOutputList(cEp, cSea, cSer, cEp || cSea || cSer);
                            }
                            if (debug)
                            {
                                _log.Debug($"  Scanned {itemsToScan.Count:N0} items in {groupTimer.ElapsedMilliseconds} ms  ·  {matchedLocalItems.Count} matched  (tag output {tagOutputItems.Count}, collection output {collectionOutputItems.Count})");
                                WriteMatchedItemsDebug(matchedLocalItems);
                            }
                        }
                        else if (tagConfig.SourceType == "AI")
                        {
                            var recentlyWatchedContext = BuildRecentlyWatchedContext(tagConfig);
                            var fetchTimer = System.Diagnostics.Stopwatch.StartNew();
                            var aiItems = await fetcher.FetchAiList(
                                tagConfig.AiProvider,
                                tagConfig.AiPrompt,
                                config.OpenAiApiKey,
                                config.OpenAiModel,
                                config.GeminiApiKey,
                                config.GeminiModel,
                                config.ClaudeApiKey,
                                config.ClaudeModel,
                                config.OllamaBaseUrl,
                                config.OllamaModel,
                                config.AiConnections,
                                config.AiSystemPrompt,
                                recentlyWatchedContext,
                                AiAskCount(AiLimit(tagConfig), config),
                                cancellationToken);
                            fetchTimer.Stop();

                            gs.ListCount = aiItems.Count;
                            fetchError = fetcher.LastError;
                            int _aiTitleMatched = 0, _aiBlacklisted = 0, _aiSeen = 0, _aiFiltered = 0;
                            // The filters are applied while the answer is read, so only titles that pass
                            // them fill the limit (as External's CountsTowardLimit).
                            bool _aiPasses(BaseItem item)
                            {
                                if (passesFilters == null || passesFilters(item)) return true;
                                _aiFiltered++;
                                return false;
                            }
                            if (passesFilters != null)
                                await PrefetchTmdbAsync(tagConfig, AiCandidates(aiItems, imdbLookup, blacklist), passesFilters, cancellationToken).ConfigureAwait(false);

                            foreach (var aiItem in aiItems)
                            {
                                // Asked for more than the limit (see AiAskCount): the first hits fill it.
                                if (effectiveLimit < NoLimit && TitleCount(matchedLocalItems) >= effectiveLimit) break;
                                _aiSeen++;
                                if (string.IsNullOrWhiteSpace(aiItem.title)) continue;
                                string _aiLabel = aiItem.year.HasValue ? $"{aiItem.title} ({aiItem.year})" : aiItem.title;

                                if (!string.IsNullOrEmpty(aiItem.imdb_id))
                                {
                                    var imdbId = aiItem.imdb_id!.Trim();
                                    if (blacklist.Contains(imdbId))
                                    {
                                        _aiBlacklisted++;
                                        _log.Debug($"    Blacklisted: {_aiLabel} ({imdbId})");
                                        continue;
                                    }

                                    if (tagConfig.EnableTag && !tagConfig.OnlyCollection && CachesWholeList(tagConfig))
                                        foreach (var t in outTags) TagCacheManager.Instance.AddToCache($"imdb_{imdbId}", t);

                                    if (imdbLookup.TryGetValue(imdbId, out var localItems))
                                    {
                                        foreach (var localItem in localItems)
                                        {
                                            if (!matchedLocalItems.Contains(localItem) && _aiPasses(localItem))
                                                matchedLocalItems.Add(localItem);
                                        }
                                    }
                                    else
                                    {
                                        // IMDB ID not found in library — fall back to title+year match
                                        var titleMatches = FindByTitleAndYear(matchableItems, aiItem.title, aiItem.year);
                                        if (titleMatches.Count > 0) { _aiTitleMatched++; _log.Debug($"    {imdbId} not in library — matched '{_aiLabel}' by title"); }
                                        else gs.MissingItems.Add($"{_aiLabel}  {imdbId}");
                                        foreach (var localItem in titleMatches)
                                        {
                                            var imdb = localItem.GetProviderId("Imdb");
                                            if (!string.IsNullOrEmpty(imdb) && blacklist.Contains(imdb)) continue;
                                            if (!matchedLocalItems.Contains(localItem) && _aiPasses(localItem))
                                                matchedLocalItems.Add(localItem);
                                        }
                                    }
                                }
                                else
                                {
                                    // Fallback: title+year match when AI didn't return an IMDB ID
                                    var titleMatches = FindByTitleAndYear(matchableItems, aiItem.title, aiItem.year);
                                    if (titleMatches.Count > 0) _aiTitleMatched++;
                                    else gs.MissingItems.Add($"{_aiLabel}  (no IMDb id from AI)");
                                    foreach (var localItem in titleMatches)
                                    {
                                        var imdb = localItem.GetProviderId("Imdb");
                                        if (!string.IsNullOrEmpty(imdb) && blacklist.Contains(imdb))
                                        {
                                            _aiBlacklisted++;
                                            _log.Debug($"    Blacklisted: {localItem.Name} ({imdb})");
                                            continue;
                                        }
                                        if (!matchedLocalItems.Contains(localItem) && _aiPasses(localItem))
                                            matchedLocalItems.Add(localItem);
                                    }
                                }
                            }

                            // Only the titles the AI's answer was read up to (the limit was filled after them).
                            missingRun?.Record(tagConfig, aiItems.Take(_aiSeen).Select(MissingTitles.FromAi),
                                i => string.IsNullOrEmpty(i.Imdb) || !blacklist.Contains(i.Imdb));
                            _log.Debug($"  AI ({AiConnection.Label(tagConfig.AiProvider)}) returned {gs.ListCount} items in {fetchTimer.ElapsedMilliseconds} ms  ·  {matchedLocalItems.Count} matched ({_aiTitleMatched} by title only)  ·  {gs.MissingItems.Count} not in library  ·  {_aiBlacklisted} blacklisted"
                                + (passesFilters != null ? $"  ·  {_aiFiltered} left out by the filters" : ""));
                            if (tagConfig.AiRefreshIntervalDays > 0 && aiItems.Count > 0)
                            {
                                tagConfig.AiLastRunDate = DateTime.UtcNow;
                                aiConfigChanged = true;
                            }
                        }
                        // MediaInfo post-filter for External lists. Local collections / playlists, Manual
                        // lists and AI answers were already filtered while they were read (passesFilters).
                        bool _filteredWhileRead = passesFilters != null
                            && (tagConfig.SourceType == "LocalCollection" || tagConfig.SourceType == "LocalPlaylist" || tagConfig.SourceType == "Manual" || tagConfig.SourceType == "AI");
                        if (tagConfig.SourceType != "MediaInfo" && !_filteredWhileRead && matchedLocalItems.Count > 0
                            && (tagConfig.MediaInfoFilters?.Count > 0 || tagConfig.MediaInfoConditions?.Count > 0))
                        {
                            var beforeCount = matchedLocalItems.Count;
                            bool _postFilter(BaseItem item)
                            {
                                CachedMediaInfo? ci = mediaInfoCache.TryGetValue(item.InternalId, out var ciVal) ? ciVal : (CachedMediaInfo?)null;
                                return ItemMatchesMediaInfo(item, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache, ci, preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache);
                            }
                            await PrefetchTmdbAsync(tagConfig, matchedLocalItems, _postFilter, cancellationToken).ConfigureAwait(false);
                            matchedLocalItems = matchedLocalItems.Where(_postFilter).ToList();
                            _log.Debug($"  Filter conditions: {beforeCount} → {matchedLocalItems.Count} items");
                        }
                        _tmdb?.ThrowIfFailed();
                        // Pinned titles and Max (MediaInfo above): after the blacklist and filters, so
                        // pinned titles are never dropped by them.
                        if (tagConfig.SourceType != "MediaInfo" && RandomPick.Shapes(tagConfig))
                        {
                            var _rp = ApplyRandomPick(config, tagConfig, matchedLocalItems, !dryRun);
                            matchedLocalItems.Clear();
                            matchedLocalItems.AddRange(_rp.Items);
                            randomCounted = _rp.Counted;
                        }
                        // For non-MediaInfo sources, apply output level selection (expand down from Series/Movie)
                        if (tagConfig.SourceType != "MediaInfo")
                        {
                            var (tEp, tSea, tSer) = EffectiveTagTargets(tagConfig);
                            var (cEp, cSea, cSer) = EffectiveCollectionTargets(tagConfig);

                            List<BaseItem> BuildNonMiOutputList(bool ep, bool sea, bool ser, bool any)
                            {
                                if (!any) return matchedLocalItems.ToList();
                                var list = new List<BaseItem>();
                                var seriesOnly = matchedLocalItems.Where(i => i.GetType().Name.Contains("Series")).ToList();
                                var movies = matchedLocalItems.Where(i => !i.GetType().Name.Contains("Series")).ToList();
                                if (ser) list.AddRange(matchedLocalItems);
                                if (sea) { var s = ResolveChildSeasons(seriesOnly); list.AddRange(s); foreach (var x in s) allScannedSeasonItems.TryAdd(x.Id, x); list.AddRange(movies); }
                                if (ep)  { var e = ResolveChildEpisodes(seriesOnly); list.AddRange(e); foreach (var x in e) allScannedEpisodeItems.TryAdd(x.Id, x); list.AddRange(movies); }
                                return list;
                            }

                            tagOutputItems        = BuildNonMiOutputList(tEp, tSea, tSer, tEp || tSea || tSer);
                            collectionOutputItems = BuildNonMiOutputList(cEp, cSea, cSer, cEp || cSea || cSer);
                        }

                        var allOutputIds = new HashSet<Guid>(tagOutputItems.Select(i => i.Id));
                        foreach (var id in collectionOutputItems.Select(i => i.Id)) allOutputIds.Add(id);
                        // List sources count titles ("54 in list, 50 in your library"), not Emby items: a film
                        // with two versions, or a show tagged with its seasons, is one title.
                        if (!IsNextWatch(tagConfig)) gs.MatchCount = tagConfig.SourceType == "MediaInfo" ? allOutputIds.Count : TitleCount(matchedLocalItems);
                        matchCount += allOutputIds.Count;
                        if (!dryRun && !gs.BoxSetHse) RecordLastRun(new[] { (tagConfig, randomCounted ?? TitleCount(matchedLocalItems)) }, gs);

                        // Collect rank order so top-list .strm files can be numbered in list order.
                        // Accumulated across all flat entries of the tag; written once after the loop.
                        if (!rankIdsByTag.TryGetValue(tagName, out var rankIds))
                        {
                            rankIds = new List<string>();
                            rankIdsByTag[tagName] = rankIds;
                        }
                        var rankSeen = new HashSet<string>(rankIds, StringComparer.OrdinalIgnoreCase);
                        foreach (var rankId in matchedLocalItems.Select(RankKey).Where(id => !string.IsNullOrEmpty(id)))
                            if (rankSeen.Add(rankId)) rankIds.Add(rankId);
                        if (!memberItemsByGroup.TryGetValue(tagName, out var memberGroups))
                            memberItemsByGroup[tagName] = memberGroups = new Dictionary<string, List<BaseItem>>(StringComparer.OrdinalIgnoreCase);
                        if (!memberGroups.TryGetValue(GroupKey(tagConfig), out var memberItems)) memberGroups[GroupKey(tagConfig)] = memberItems = new List<BaseItem>();
                        memberItems.AddRange(matchedLocalItems);

                        // If this is a priority-override entry but produced zero results,
                        // remove it from the override sets so other entries for the same tag are not suppressed.
                        if (tagConfig.OverrideWhenActive && allOutputIds.Count == 0)
                        {
                            activeTagOverrides.Remove(tagName);
                            if (tagConfig.EnableCollection) activeCollectionOverrides.Remove(cName);
                        }
                        else if (tagConfig.OverrideWhenActive)
                        {
                            if (!overrideOwnerByTag.ContainsKey(tagName)) overrideOwnerByTag[tagName] = GroupKey(tagConfig);
                            if (tagConfig.EnableCollection && !overrideOwnerByCollection.ContainsKey(cName)) overrideOwnerByCollection[cName] = GroupKey(tagConfig);
                        }

                        // A TMDb Rating / Votes rule that could not be answered: the source failed (caught
                        // below, its tags, collection and playlist are kept).
                        _tmdb?.ThrowIfFailed();

                        // For External and AI sources: if the remote returned zero items and the user has
                        // opted to preserve tags on empty results, treat it as a failed fetch.
                        bool isRemoteSource = string.IsNullOrEmpty(tagConfig.SourceType) || tagConfig.SourceType == "External" || tagConfig.SourceType == "AI";
                        // A group with several URLs gets one message per URL: say which one.
                        string emptySrc = isRemoteSource && gs.ListCount == 0 && tagConfig.SourceType != "AI"
                            && config.Tags.Count(t => string.Equals(GroupKey(t), GroupKey(tagConfig), StringComparison.OrdinalIgnoreCase)) > 1
                            ? (tagConfig.Url ?? "").Trim() + ": " : "";
                        var emptyList = ListFetcher.IsFailure(fetchError) ? gs.Errors : gs.Warnings;
                        // One URL of several that does not exist (404) is left out: keeping the whole group
                        // as it was would stop it from ever losing a title (see LastGoodLists for URLs that
                        // were read before).
                        bool goneInGroup = emptySrc.Length > 0 && ListFetcher.IsGone(fetchError);
                        if (isRemoteSource && gs.ListCount == 0 && goneInGroup)
                        {
                            emptyList.Add($"{emptySrc}the list does not exist{Why(fetchError)} — it was left out and the group's other lists were used. Remove the URL from the source or fix it.");
                        }
                        else if (isRemoteSource && gs.ListCount == 0 && config.PreserveTagsOnEmptyResult)
                        {
                            emptyList.Add(emptySrc + (tagConfig.SourceType == "AI"
                                ? $"The AI returned 0 items{Why(fetchError)} — existing tags, collection, playlist and top-list were kept. Check the prompt and the API key in Settings."
                                : $"The list returned 0 items{Why(fetchError)} — existing tags, collection, playlist and top-list were kept. Check the list URL and the API key in Settings."));
                            failedFetches.Add(tagName);
                            failedGroups.Add(GroupKey(tagConfig));
                            if (tagConfig.EnableCollection) failedFetches.Add(cName);
                            playlistGroupsToSkip.Add(GroupKey(tagConfig));
                            gs.ElapsedMs = groupTimer.ElapsedMilliseconds;
                            statsList.Add(gs);
                            FetchLineDone(gs, tagConfig);
                            currentProgress += step;
                            progress.Report(currentProgress);
                            continue;
                        }
                        else if (isRemoteSource && gs.ListCount == 0 && emptySrc.Length > 0)
                        {
                            // Same wording as Run Group: the group's other URLs still supply its items,
                            // unless they all come back empty (FlushFetchLines then swaps in the second text).
                            emptyList.Add($"{emptySrc}the list returned 0 items{Why(fetchError)} — the group's other lists were used");
                            var groupKey = GroupKey(tagConfig);
                            if (!clearedIfAllEmpty.TryGetValue(groupKey, out var notes)) clearedIfAllEmpty[groupKey] = notes = new List<(List<string>, int, string)>();
                            notes.Add((emptyList, emptyList.Count - 1,
                                $"{emptySrc}the list returned 0 items{Why(fetchError)} — the group's tags, collection and playlist are being cleared (\"Preserve tags and collections on empty result\" is off in Settings). Check the list URLs and the API key."));
                        }
                        else if (isRemoteSource && gs.ListCount == 0)
                            emptyList.Add(tagConfig.SourceType == "AI"
                                ? $"The AI returned 0 items{Why(fetchError)} — its tags, collection and playlist are being cleared (\"Preserve tags and collections on empty result\" is off in Settings)"
                                : $"The list returned 0 items{Why(fetchError)} — its tags, collection and playlist are being cleared (\"Preserve tags and collections on empty result\" is off in Settings). Check the list URL and the API key.");

                        if (tagConfig.EnableTag && !tagConfig.OnlyCollection && !IsBoxSetHomeSectionEntry(tagConfig))
                        {
                            if (!tagArtSources.ContainsKey(tagName)) { tagArtSources[tagName] = tagConfig; tagArtTitles[tagName] = new List<BaseItem>(); }
                            tagArtTitles[tagName].AddRange(RecentTv.Is(tagConfig) ? PlaylistArtItems(new[] { matchedLocalItems }) : matchedLocalItems);
                            foreach (var localItem in tagOutputItems)
                            {
                                if (!desiredTagsMap.ContainsKey(localItem.Id))
                                    desiredTagsMap[localItem.Id] = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                                foreach (var t in outTags) desiredTagsMap[localItem.Id].Add(t);

                                // The real-time tag cache is keyed by IMDb id, so only list sources belong in
                                // it (cached from the list itself above, unless the source has filter
                                // conditions: then only the titles that passed them, i.e. these). MediaInfo
                                // and local collection/playlist results are per item: caching them would
                                // re-tag every other item with the same IMDb id (other versions, top-list
                                // copies) on its next update, straight after this sync removed the tag.
                                var imdb = localItem.GetProviderId("Imdb");
                                bool listSource = IsListSource(tagConfig);
                                if (!string.IsNullOrEmpty(imdb) && listSource)
                                    foreach (var t in outTags) TagCacheManager.Instance.AddToCache($"imdb_{imdb}", t);
                            }
                        }

                        if (tagConfig.EnableCollection)
                        {
                            if (!desiredCollectionsMap.ContainsKey(cName))
                                desiredCollectionsMap[cName] = new HashSet<long>();
                            foreach (var localItem in collectionOutputItems)
                                desiredCollectionsMap[cName].Add(localItem.InternalId);
                            if (!collectionOrder.TryGetValue(cName, out var _order)) collectionOrder[cName] = _order = new List<BaseItem>();
                            _order.AddRange(collectionOutputItems);
                        }

                        // Collect this entry's items for the group's playlist sync (done once per group after
                        // the loop so all sources of a multi-source group end up in the same playlist).
                        // Placed here so it inherits the loop's skip/preserve/override guards above.
                        if (tagConfig.EnablePlaylist && !IsNextWatch(tagConfig))
                        {
                            var groupKey = GroupKey(tagConfig);
                            if (!groupPlaylistItems.TryGetValue(groupKey, out var plGroup))
                            {
                                plGroup = (tagConfig, new List<BaseItem>(), new HashSet<Guid>());
                                groupPlaylistItems[groupKey] = plGroup;
                            }
                            foreach (var localItem in collectionOutputItems)
                                if (plGroup.Seen.Add(localItem.Id)) plGroup.Items.Add(localItem);
                        }

                        gs.BoxSetFound = ApplyTagToSourceBoxSet(tagConfig, tagName, dryRun, cancellationToken);
                        gs.BoxSetTaggedCount = gs.BoxSetFound ? 1 : 0;
                        if (gs.BoxSetHse && !gs.BoxSetFound)
                            gs.Warnings.Add($"Collection '{tagConfig.LocalSourceId}' was not found in the library");
                        if (gs.MissingItems.Count > 0 && debug)
                        {
                            _log.Debug($"  Not in library ({gs.MissingItems.Count}):");
                            foreach (var _missing in gs.MissingItems) _log.Debug("    " + _missing);
                        }
                        _log.Debug($"  Group done in {groupTimer.ElapsedMilliseconds} ms");
                    }
                    catch (Exception ex)
                    {
                        gs.ErrorMessage = ex.Message;
                        WriteExceptionDebug(ex);
                        failedFetches.Add(tagName);
                        failedGroups.Add(GroupKey(tagConfig));
                        if (tagConfig.EnableCollection) failedFetches.Add(cName);
                        playlistGroupsToSkip.Add(GroupKey(tagConfig));
                    }

                    gs.ElapsedMs = groupTimer.ElapsedMilliseconds;
                    statsList.Add(gs);
                    FetchLineDone(gs, tagConfig);
                    currentProgress += step;
                    progress.Report(currentProgress);
                }
                foreach (var key in heldFetchLines.Keys.ToList()) FlushFetchLines(key);
                // A failed group keeps its extra tags too, like its Tag above.
                foreach (var tc in config.Tags.Where(t => failedGroups.Contains(GroupKey(t))))
                    foreach (var t in tc.AllTags()) failedFetches.Add(t);
                // A failed group with Random pick keeps its current pick as it is: its other lists'
                // new pick is not added on top (owner 2026-11-17), as in Run Group (_keepExisting).
                foreach (var tc in config.Tags.Where(t => failedGroups.Contains(GroupKey(t)) && RandomPick.On(t))
                    .GroupBy(GroupKey, StringComparer.OrdinalIgnoreCase).Select(g => g.First()).ToList())
                    KeepCurrentPick(config, tc, desiredTagsMap, desiredCollectionsMap, collectionOrder, dryRun);
                _log.Debug($"Fetch phase done in {RunLog.Elapsed(phaseTimer.Elapsed)}");

                // Playlist sync — once per group, with the union of all its sources.
                // Skipped for groups where any source failed, so a bad fetch never empties the playlist.
                if (groupPlaylistItems.Count > 0 || nextWatchByGroup.Count > 0)
                {
                    _log.Blank();
                    _log.Info("» Playlists");
                    phaseTimer.Restart();
                    if (dryRun) _log.Skip("Dry run — playlists are not changed");
                }
                foreach (var kvp in groupPlaylistItems)
                {
                    statsByGroupKey.TryGetValue(kvp.Key, out var plStats);
                    if (playlistGroupsToSkip.Contains(kvp.Key))
                    {
                        plStats?.Warnings.Add("Playlist left unchanged because the source failed or returned nothing");
                        _log.Skip($"Playlist for '{plStats?.DisplayName ?? kvp.Value.Owner.Name}' left unchanged — source failed or returned nothing");
                        continue;
                    }
                    await SyncPlaylistsForEntryAsync(kvp.Value.Owner, kvp.Value.Items, dryRun, plStats, null, cancellationToken);
                }
                foreach (var kvp in nextWatchByGroup)
                {
                    statsByGroupKey.TryGetValue(kvp.Key, out var nwStats);
                    await SyncPlaylistsForEntryAsync(kvp.Value.Owner, new List<BaseItem>(), dryRun, nwStats, kvp.Value.PerUser, cancellationToken);
                }
                if ((groupPlaylistItems.Count > 0 || nextWatchByGroup.Count > 0) && !dryRun)
                {
                    int _plCreated = statsList.Sum(g => g.PlaylistUsersCreated), _plUpdated = statsList.Sum(g => g.PlaylistUsersUpdated), _plFailed = statsList.Sum(g => g.PlaylistUsersFailed);
                    _log.Info($"    {_plCreated} created, {_plUpdated} updated{(_plFailed > 0 ? $", {_plFailed} failed" : "")}  ·  {RunLog.Elapsed(phaseTimer.Elapsed)}");
                }

                if (!dryRun)
                {
                    foreach (var kvp in rankIdsByTag)
                        WriteRankFile(kvp.Key, kvp.Value);
                    SaveTopListMembers(config, memberItemsByGroup, failedGroups);
                    TagCacheManager.Instance.Save();
                    LastGoodLists.Prune(config.Tags.Where(t => string.IsNullOrEmpty(t.SourceType) || t.SourceType == "External").Select(t => t.Url ?? ""));
                }

                // Collect episodes that currently carry managed tags so they can be cleaned up
                // even when the corresponding group is inactive or removed
                foreach (var managedTag in managedTags)
                {
                    var taggedEpisodes = _libraryManager.GetItemList(new InternalItemsQuery
                    {
                        IncludeItemTypes = new[] { "Episode" },
                        Tags = new[] { managedTag },
                        Recursive = true,
                        IsVirtualItem = false
                    });
                    foreach (var ep in taggedEpisodes)
                        allScannedEpisodeItems.TryAdd(ep.Id, ep);

                    // Collect seasons that currently carry managed tags for cleanup
                    var taggedSeasons = _libraryManager.GetItemList(new InternalItemsQuery
                    {
                        IncludeItemTypes = new[] { "Season" },
                        Tags = new[] { managedTag },
                        Recursive = true,
                        IsVirtualItem = false
                    });
                    foreach (var s in taggedSeasons)
                        allScannedSeasonItems.TryAdd(s.Id, s);
                }

                _log.Blank();
                _log.Info("» Applying tags");
                phaseTimer.Restart();
                // A tag row back in schedule loses [INACTIVE] before its titles get the tag.
                RestoreInactiveTitlesFirst(config, dryRun, cancellationToken);
                int tagsAdded = 0, tagsRemoved = 0, itemsChanged = 0, updateCount = 0;
                var _dbgTagAdded = debug ? new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase) : null;
                var _dbgTagRemoved = debug ? new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase) : null;
                int _tagScanDone = 0;
                foreach (var item in allItems)
                {
                    _log.Count("Applying tags:", ++_tagScanDone, allItems.Count, "items");
                    var existingTags = new HashSet<string>(item.Tags, StringComparer.OrdinalIgnoreCase);
                    var targetTags = desiredTagsMap.ContainsKey(item.Id) ? desiredTagsMap[item.Id] : new HashSet<string>();

                    var toRemove = existingTags.Where(t => managedTags.Contains(t) && !targetTags.Contains(t) && !failedFetches.Contains(t)).ToList();
                    var toAdd = targetTags.Where(t => !existingTags.Contains(t)).ToList();

                    if (toRemove.Count == 0 && toAdd.Count == 0) continue;

                    itemsChanged++;
                    if (debug)
                    {
                        var _tagYr = item.ProductionYear.HasValue ? $" ({item.ProductionYear})" : "";
                        var _tagTp = item.GetType().Name.Contains("Series") ? "Series" : "Movie";
                        string _itemLabel = $"{item.Name}{_tagYr}  [{_tagTp}]";
                        foreach (var t in toAdd) { if (!_dbgTagAdded!.ContainsKey(t)) _dbgTagAdded[t] = new List<string>(); _dbgTagAdded[t].Add(_itemLabel); }
                        foreach (var t in toRemove) { if (!_dbgTagRemoved!.ContainsKey(t)) _dbgTagRemoved[t] = new List<string>(); _dbgTagRemoved[t].Add(_itemLabel); }
                    }
                    if (!dryRun)
                    {
                        foreach (var t in toRemove) { item.RemoveTag(t); tagsRemoved++; tagRemovedByTag[t] = tagRemovedByTag.GetValueOrDefault(t) + 1; }
                        foreach (var t in toAdd) { item.AddTag(t); tagsAdded++; tagAddedByTag[t] = tagAddedByTag.GetValueOrDefault(t) + 1; }
                        try { SaveTags(item); }
                        catch (Exception ex)
                        {
                            _log.Warn($"Could not save tags for '{item.Name}': {ex.Message}");
                            foreach (var t in toRemove) if (!configuredTags.Contains(t)) orphanCleanupFailed.Add(t);
                        }
                        GentleMode.Wrote(cancellationToken);
                        if (++updateCount % 25 == 0)
                            await Task.Yield();
                    }
                    else
                    {
                        tagsAdded += toAdd.Count; tagsRemoved += toRemove.Count;
                        foreach (var t in toAdd) tagAddedByTag[t] = tagAddedByTag.GetValueOrDefault(t) + 1;
                        foreach (var t in toRemove) tagRemovedByTag[t] = tagRemovedByTag.GetValueOrDefault(t) + 1;
                    }
                }
                foreach (var item in allScannedEpisodeItems.Values)
                {
                    var existingTags = new HashSet<string>(item.Tags, StringComparer.OrdinalIgnoreCase);
                    var targetTags = desiredTagsMap.ContainsKey(item.Id) ? desiredTagsMap[item.Id] : new HashSet<string>();

                    var toRemove = existingTags.Where(t => managedTags.Contains(t) && !targetTags.Contains(t) && !failedFetches.Contains(t)).ToList();
                    var toAdd = targetTags.Where(t => !existingTags.Contains(t)).ToList();

                    if (toRemove.Count == 0 && toAdd.Count == 0) continue;

                    itemsChanged++;
                    if (debug)
                    {
                        var _tagYr = item.ProductionYear.HasValue ? $" ({item.ProductionYear})" : "";
                        string _itemLabel = $"{item.Name}{_tagYr}  [Episode]";
                        foreach (var t in toAdd) { if (!_dbgTagAdded!.ContainsKey(t)) _dbgTagAdded[t] = new List<string>(); _dbgTagAdded[t].Add(_itemLabel); }
                        foreach (var t in toRemove) { if (!_dbgTagRemoved!.ContainsKey(t)) _dbgTagRemoved[t] = new List<string>(); _dbgTagRemoved[t].Add(_itemLabel); }
                    }
                    if (!dryRun)
                    {
                        foreach (var t in toRemove) { item.RemoveTag(t); tagsRemoved++; tagRemovedByTag[t] = tagRemovedByTag.GetValueOrDefault(t) + 1; }
                        foreach (var t in toAdd) { item.AddTag(t); tagsAdded++; tagAddedByTag[t] = tagAddedByTag.GetValueOrDefault(t) + 1; }
                        try { SaveTags(item); }
                        catch (Exception ex)
                        {
                            _log.Warn($"Could not save tags for '{item.Name}': {ex.Message}");
                            foreach (var t in toRemove) if (!configuredTags.Contains(t)) orphanCleanupFailed.Add(t);
                        }
                        GentleMode.Wrote(cancellationToken);
                        if (++updateCount % 25 == 0)
                            await Task.Yield();
                    }
                    else
                    {
                        tagsAdded += toAdd.Count; tagsRemoved += toRemove.Count;
                        foreach (var t in toAdd) tagAddedByTag[t] = tagAddedByTag.GetValueOrDefault(t) + 1;
                        foreach (var t in toRemove) tagRemovedByTag[t] = tagRemovedByTag.GetValueOrDefault(t) + 1;
                    }
                }
                foreach (var item in allScannedSeasonItems.Values)
                {
                    var existingTags = new HashSet<string>(item.Tags, StringComparer.OrdinalIgnoreCase);
                    var targetTags = desiredTagsMap.ContainsKey(item.Id) ? desiredTagsMap[item.Id] : new HashSet<string>();

                    var toRemove = existingTags.Where(t => managedTags.Contains(t) && !targetTags.Contains(t) && !failedFetches.Contains(t)).ToList();
                    var toAdd = targetTags.Where(t => !existingTags.Contains(t)).ToList();

                    if (toRemove.Count == 0 && toAdd.Count == 0) continue;

                    itemsChanged++;
                    if (debug)
                    {
                        var _tagYr = item.ProductionYear.HasValue ? $" ({item.ProductionYear})" : "";
                        string _itemLabel = $"{item.Name}{_tagYr}  [Season]";
                        foreach (var t in toAdd) { if (!_dbgTagAdded!.ContainsKey(t)) _dbgTagAdded[t] = new List<string>(); _dbgTagAdded[t].Add(_itemLabel); }
                        foreach (var t in toRemove) { if (!_dbgTagRemoved!.ContainsKey(t)) _dbgTagRemoved[t] = new List<string>(); _dbgTagRemoved[t].Add(_itemLabel); }
                    }
                    if (!dryRun)
                    {
                        foreach (var t in toRemove) { item.RemoveTag(t); tagsRemoved++; tagRemovedByTag[t] = tagRemovedByTag.GetValueOrDefault(t) + 1; }
                        foreach (var t in toAdd) { item.AddTag(t); tagsAdded++; tagAddedByTag[t] = tagAddedByTag.GetValueOrDefault(t) + 1; }
                        try { SaveTags(item); }
                        catch (Exception ex)
                        {
                            _log.Warn($"Could not save tags for season '{item.Name}': {ex.Message}");
                            foreach (var t in toRemove) if (!configuredTags.Contains(t)) orphanCleanupFailed.Add(t);
                        }
                        GentleMode.Wrote(cancellationToken);
                        if (++updateCount % 25 == 0)
                            await Task.Yield();
                    }
                    else
                    {
                        tagsAdded += toAdd.Count; tagsRemoved += toRemove.Count;
                        foreach (var t in toAdd) tagAddedByTag[t] = tagAddedByTag.GetValueOrDefault(t) + 1;
                        foreach (var t in toRemove) tagRemovedByTag[t] = tagRemovedByTag.GetValueOrDefault(t) + 1;
                    }
                }
                // Saved after the clean-up above, not before: a deleted group's tag stays in the
                // history only until it has been taken off its items. Keeping every tag ever
                // managed made the plugin strip a name forever, even when it was later added by hand.
                if (!dryRun)
                    SaveFileHistory("homescreencompanion_history.txt", configuredTags.Concat(orphanCleanupFailed).ToList());

                foreach (var gs in statsList)
                {
                    if (gs.TagName != null)
                    {
                        // The group's extra tags count with its Tag.
                        var _gsTags = gs.Tags.Count > 0 ? gs.Tags : new List<string> { gs.TagName };
                        gs.TagsAdded = _gsTags.Sum(t => tagAddedByTag.GetValueOrDefault(t));
                        gs.TagsRemoved = _gsTags.Sum(t => tagRemovedByTag.GetValueOrDefault(t));
                    }
                }

                WriteTagDiffDebug(_dbgTagAdded, _dbgTagRemoved);
                _log.Info(tagsAdded == 0 && tagsRemoved == 0
                    ? $"    No tag changes needed  ·  {RunLog.Elapsed(phaseTimer.Elapsed)}"
                    : dryRun
                        ? $"    Would add {tagsAdded} and remove {tagsRemoved} tags on {RunLog.Plural(itemsChanged, "item")}"
                        : $"    +{tagsAdded} added, -{tagsRemoved} removed on {RunLog.Plural(itemsChanged, "item")}  ·  {RunLog.Elapsed(phaseTimer.Elapsed)}");
                // After the tags: those were saved on the items as they were read when the run started.
                RecentTvDates.Sync(config, _libraryManager, _jsonSerializer, _log, dryRun, cancellationToken);
                if (!dryRun)
                    foreach (var kvp in tagArtSources)
                        ApplyTagArt(kvp.Key, kvp.Value, tagArtTitles[kvp.Key].GroupBy(i => i.Id).Select(g => g.First()).ToList());

                _log.Blank();
                _log.Info("» Collections");
                phaseTimer.Restart();
                int collCreated = 0, collUpdated = 0, collWouldCreate = 0, collWouldUpdate = 0;
                _log.Section("Collections");
                // Ranked collections (experimental): sources that keep it (also when their list failed
                // to load this time); every other ranked folder, its copies and library go first, so
                // this run puts the real films back.
                // Collections with a source's name that HSC did not make and that were not imported.
                var notOwned = new Dictionary<string, BoxSet>(StringComparer.OrdinalIgnoreCase);
                foreach (var _cn in desiredCollectionsMap.Keys)
                {
                    var _nb = NotOwnedCollection(_libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = _cn, Recursive = true }).FirstOrDefault(), _cn, importedCollections);
                    if (_nb != null) notOwned[_cn] = _nb;
                }
                var rankedSources = collectionSources
                    .Where(c => RankedCollections.Wants(config, c.Value) && !notOwned.ContainsKey(c.Key))
                    .ToDictionary(c => c.Key, c => c.Value, StringComparer.OrdinalIgnoreCase);
                if (!dryRun)
                    RankedCollections.Cleanup(new HashSet<string>(rankedSources.Values.Select(RankedCollections.FolderName), StringComparer.OrdinalIgnoreCase),
                        null, _libraryManager, _collectionManager, _userManager, _log);
                int _collIdx = 0;
                var allItemsById = ItemsById(allItems);
                foreach (var kvp in desiredCollectionsMap)
                {
                    string cName = kvp.Key;
                    _log.Step($"Collections — [{++_collIdx}/{desiredCollectionsMap.Count}] {cName}");
                    var _extraVersions = ExtraVersionIds(OrderedItems(allItemsById, kvp.Value));
                    var desiredIds = kvp.Value.Where(id => !_extraVersions.Contains(id)).ToHashSet();
                    if (desiredIds.Count == 0) continue;
                    bool _ranked = false;
                    List<BaseItem>? _rankProbe = null;
                    if (!dryRun && rankedSources.TryGetValue(cName, out var _rankSrc) && collectionOrder.TryGetValue(cName, out var _rankOrder))
                    {
                        try
                        {
                            _log.Step($"Ranked collections — {cName}");
                            var _rankedIds = await RankedCollections.SyncAsync(_rankSrc, cName, _rankOrder, _libraryManager, _providerManager,
                                _fileSystem, _userManager, _collectionManager, config, _log, cancellationToken);
                            if (_rankedIds != null)
                            {
                                desiredIds = _rankedIds.Value.Members.ToHashSet(); _rankProbe = _rankedIds.Value.ToProbe; _ranked = true;
                                // Before the members change: that queues a refresh of the collection, which
                                // would save the order it loaded over a later change.
                                RankedCollections.SetDisplayOrder(_libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = cName, Recursive = true }).FirstOrDefault(), _libraryManager);
                            }
                        }
                        catch (OperationCanceledException) { throw; }
                        catch (Exception ex) { _log.Warn($"Ranked collection '{cName}' failed, the real films are used: {ex.Message}"); }
                    }

                    try
                    {
                        if (notOwned.TryGetValue(cName, out var _notOwned))
                        {
                            var (_nAdd, _nRemove, _nCount) = await SyncNotOwnedCollectionAsync(_notOwned, cName, desiredIds, dryRun, cancellationToken);
                            if (_nAdd + _nRemove == 0) _log.Debug($"  {cName}  →  up to date ({_nCount} items)");
                            else if (dryRun) { collWouldUpdate++; _log.Debug($"  {cName}  →  would be updated (+{_nAdd}, -{_nRemove})"); }
                            else
                            {
                                collUpdated++;
                                collItemsAdded[cName] = _nAdd;
                                collItemsRemoved[cName] = _nRemove;
                                _log.Debug($"  {cName}  →  updated (+{_nAdd}, -{_nRemove})");
                            }
                            continue;
                        }

                        var existingColl = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = cName, Recursive = true }).FirstOrDefault();

                        if (existingColl == null)
                        {
                            if (dryRun) { collWouldCreate++; _log.Debug($"  {cName}  →  would be created ({desiredIds.Count} items)"); continue; }
                            var createdRef = await CreateCollectionGently(cName, desiredIds.ToList(), cancellationToken);
                            if (createdRef != null)
                            {
                                collCreated++;
                                collCreatedSet.Add(cName);
                                collItemsAdded[cName] = desiredIds.Count;
                                _log.Debug($"  {cName}  →  created ({desiredIds.Count} items)");
                                if (collectionDescriptions.ContainsKey(cName))
                                    ApplyCollectionMeta(createdRef, cName, collectionDescriptions, debug);
                                ApplyCollectionSortName(createdRef, cName, collectionSortNames.GetValueOrDefault(cName));
                                if (collectionSources.TryGetValue(cName, out var _artSrc))
                                {
                                    var _artItems = _ranked ? RankedArtItems(collectionOrder[cName]) : OrderedItems(allItemsById, desiredIds);
                                    ApplyCollectionArt(createdRef, cName, _artSrc, _artItems);
                                    collChangedArt.Add((cName, _artSrc, _artItems));
                                }
                            }
                        }
                        else
                        {
                            // Top-list copies are managed by TopListCollectionMirror — never remove them here,
                            // except from a ranked collection: it holds only its own copies.
                            var currentMembers = _libraryManager.GetItemList(new InternalItemsQuery { CollectionIds = new[] { existingColl.InternalId }, Recursive = true, IsVirtualItem = false }).Where(i => _ranked || !TopListCollectionMirror.IsTopListItem(i)).Select(i => i.InternalId).ToHashSet();
                            var toAdd = desiredIds.Where(id => !currentMembers.Contains(id)).ToList();
                            var toRemove = currentMembers.Where(id => !desiredIds.Contains(id)).ToList();
                            if (toAdd.Count > 0 && !dryRun)
                                await AddToCollectionGently(existingColl.InternalId, toAdd, cancellationToken);
                            if (toRemove.Count > 0 && !dryRun && existingColl is BoxSet boxSet)
                                await RemoveFromCollectionGently(boxSet, toRemove, cancellationToken);
                            if ((toAdd.Count > 0 || toRemove.Count > 0) && !dryRun)
                            {
                                collUpdated++;
                                collItemsAdded[cName] = toAdd.Count;
                                collItemsRemoved[cName] = toRemove.Count;
                                if (debug)
                                {
                                    _log.Debug($"  {cName}  →  updated (+{toAdd.Count}, -{toRemove.Count})");
                                    string CollLabel(long id) => allItemsById.TryGetValue(id, out var _ci) ? _ci.Name + (_ci.ProductionYear.HasValue ? $" ({_ci.ProductionYear})" : "") : id.ToString();
                                    foreach (var id in toAdd) _log.Debug($"    + {CollLabel(id)}");
                                    foreach (var id in toRemove) _log.Debug($"    - {CollLabel(id)}");
                                }
                            }
                            // A dry run does not work out a ranked collection's copies (RankedCollections.SyncAsync
                            // writes them), so its films compared with its copies would say every title changes.
                            else if (dryRun && rankedSources.ContainsKey(cName))
                                _log.Debug($"  {cName}  →  ranked collection: its copies are not worked out in a dry run");
                            else if (toAdd.Count > 0 || toRemove.Count > 0)
                            {
                                collWouldUpdate++;
                                _log.Debug($"  {cName}  →  would be updated (+{toAdd.Count}, -{toRemove.Count})");
                            }
                            else
                            {
                                _log.Debug($"  {cName}  →  up to date ({currentMembers.Count} items)");
                            }
                            if (!dryRun && collectionDescriptions.ContainsKey(cName))
                                ApplyCollectionMeta(existingColl, cName, collectionDescriptions, debug);
                            if (!dryRun)
                            {
                                ApplyCollectionSortName(existingColl, cName, collectionSortNames.GetValueOrDefault(cName));
                                HealImportedMark(existingColl, cName, config);
                            }
                            if (!dryRun && collectionSources.TryGetValue(cName, out var _artSrc2))
                            {
                                var _artItems2 = _ranked ? RankedArtItems(collectionOrder[cName]) : OrderedItems(allItemsById, desiredIds);
                                ApplyCollectionArt(existingColl, cName, _artSrc2, _artItems2);
                                if (toAdd.Count > 0 || toRemove.Count > 0) collChangedArt.Add((cName, _artSrc2, _artItems2));
                            }
                        }
                        if (_ranked)
                            RankedCollections.SetDisplayOrder(_libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = cName, Recursive = true }).FirstOrDefault(), _libraryManager);
                        RankedCollections.Probe(_rankProbe, _providerManager, _fileSystem, cancellationToken);
                    }
                    catch (Exception ex)
                    {
                        _log.Error($"Collection \"{cName}\" could not be updated: {ex.Message}");
                        WriteExceptionDebug(ex);
                        foreach (var _gsC in statsList.Where(g => string.Equals(g.CollectionName, cName, StringComparison.OrdinalIgnoreCase)))
                            _gsC.Warnings.Add($"Collection could not be updated: {ex.Message}");
                    }
                }
                if (!dryRun) RankedCollections.RestoreDisplayOrders(rankedSources.Keys, _libraryManager);
                await ReapplyCollectionArtAsync(collChangedArt, cancellationToken);
                foreach (var gs in statsList)
                {
                    if (gs.CollectionName != null)
                    {
                        gs.CollectionCreated = collCreatedSet.Contains(gs.CollectionName);
                        gs.CollectionItemsAdded = collItemsAdded.GetValueOrDefault(gs.CollectionName);
                        gs.CollectionItemsRemoved = collItemsRemoved.GetValueOrDefault(gs.CollectionName);
                    }
                }

                int collDeleted = 0;
                var toDelete = previouslyManagedCollections.Where(h => !activeCollections.Contains(h)).ToList();
                foreach (var oldName in toDelete)
                {
                    if (failedFetches.Contains(oldName))
                    {
                        _log.Warn($"Collection \"{oldName}\" was kept because its source failed to load (safety check)");
                        activeCollections.Add(oldName);
                        continue;
                    }
                    try
                    {
                        var coll = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = oldName, Recursive = true }).FirstOrDefault();
                        if (TagAnchor.IsAnchor(coll, _jsonSerializer)) coll = null;
                        // Taken over with Import collection: it existed before HSC, so it stays in Emby.
                        // A collection HSC made itself is HSC's, whatever the imported list says.
                        if (importedCollections.Contains(oldName) && !(coll != null && CollectionOwnership.IsCreated(coll, _libraryManager)))
                        {
                            _log.Skip($"Collection \"{oldName}\" kept (imported collection; its group is deleted, disabled or not in schedule, so HSC no longer changes it)");
                            continue;
                        }
                        var _release = NotOwnedCollection(coll, oldName, importedCollections);
                        if (_release != null)
                        {
                            // Not made by HSC: only the titles HSC put in come out.
                            int _out = ReleaseNotOwnedCollection(_release, dryRun);
                            _log.Skip($"Collection \"{oldName}\" kept (not made by HSC); {RunLog.Plural(_out, "title")} HSC added {(dryRun ? "would be " : "")}taken out");
                        }
                        else if (coll != null && !dryRun)
                        {
                            _libraryManager.DeleteItem(coll, new DeleteOptions { DeleteFileLocation = false });
                            collDeleted++;
                            _log.Skip($"Collection \"{oldName}\" removed (its group is deleted, disabled or not in schedule)");
                        }
                        else if (coll != null)
                        {
                            _log.Skip($"Collection \"{oldName}\" would be removed (its group is deleted, disabled or not in schedule)");
                        }
                    }
                    catch (Exception ex)
                    {
                        _log.Warn($"Collection \"{oldName}\" could not be removed: {ex.Message}");
                    }
                }
                _log.Info(dryRun
                    ? $"    Would create {collWouldCreate} and update {collWouldUpdate} collections"
                    : $"    {collCreated} created, {collUpdated} updated, {collDeleted} removed  ·  {RunLog.Elapsed(phaseTimer.Elapsed)}");
                if (!dryRun) SaveFileHistory("homescreencompanion_collections.txt", activeCollections.ToList());
                if (!dryRun) Plugin.Instance.SaveConfiguration();

                tagsRemoved += CleanupBoxSetTags(config, dryRun, cancellationToken);

                _log.Blank();
                _log.Info("» Home sections");
                phaseTimer.Restart();
                // Top-lists switched off in their source go first: the source's plain row comes back
                // in their place (and must not take over their rows).
                if (!dryRun) SourceTopLists.RemoveQueued(config, _libraryManager, _userManager, _log, cancellationToken);
                if (!dryRun) ManageHomeSections(config, cancellationToken, debug, statsList);
                else _log.Skip("Dry run — home sections are not changed");
                if (!dryRun)
                    _log.Info($"    {statsList.Count(g => g.HomeSectionSynced)} synced, {statsList.Count(g => g.HomeSectionRemoved) + _deletedGroupRowsRemoved} removed  ·  {RunLog.Elapsed(phaseTimer.Elapsed)}");

                CleanupDisabledPlaylists(config, dryRun);
                SyncPlaylistTags(config, dryRun);
                bool _hasTopLists = (config.TopLists ?? new List<TopListHomeSection>()).Any(t => !string.IsNullOrWhiteSpace(t.TagName));
                if (_hasTopLists) { _log.Blank(); _log.Info("» Top-lists"); }
                SyncTopListFolders(config, dryRun, null, cancellationToken);
                if (!dryRun) TopListSyncTask.SyncAll(_libraryManager, _userViewManager, _userManager, _jsonSerializer, _logger, cancellationToken, _log);

                progress.Report(100);
                string elapsedStr = RunLog.Elapsed(DateTime.Now - startTime);

                // Merge BoxSet HSE entries with the same DisplayName + TagName into one display block
                var displayStatsList = new List<GroupRunStats>();
                var boxSetMergeMap = new Dictionary<string, GroupRunStats>(StringComparer.OrdinalIgnoreCase);
                foreach (var gs in statsList)
                {
                    if (gs.BoxSetHse)
                    {
                        var key = $"{gs.DisplayName}\x00{gs.TagName}";
                        if (boxSetMergeMap.TryGetValue(key, out var existing))
                        {
                            existing.BoxSetTaggedCount += gs.BoxSetTaggedCount;
                            existing.Warnings.AddRange(gs.Warnings);
                            existing.Errors.AddRange(gs.Errors);
                            existing.ElapsedMs += gs.ElapsedMs;
                            if (gs.HomeSectionSynced)
                            {
                                existing.HomeSectionSynced = true;
                                existing.HomeSectionUserCount = Math.Max(existing.HomeSectionUserCount, gs.HomeSectionUserCount);
                            }
                            if (gs.HomeSectionRemoved) existing.HomeSectionRemoved = true;
                        }
                        else
                        {
                            var merged = new GroupRunStats
                            {
                                DisplayName      = gs.DisplayName,
                                SourceType       = gs.SourceType,
                                Skipped          = gs.Skipped,
                                SkipReason       = gs.SkipReason,
                                ErrorMessage     = gs.ErrorMessage,
                                EnableTag        = gs.EnableTag,
                                EnableCollection = gs.EnableCollection,
                                EnableHomeSection = gs.EnableHomeSection,
                                HomeSectionSynced = gs.HomeSectionSynced,
                                HomeSectionUserCount = gs.HomeSectionUserCount,
                                HomeSectionRemoved = gs.HomeSectionRemoved,
                                BoxSetHse        = true,
                                BoxSetFound      = gs.BoxSetFound,
                                BoxSetTaggedCount = gs.BoxSetTaggedCount,
                                TagName          = gs.TagName,
                                CollectionName   = gs.CollectionName,
                                SourceLabel      = gs.SourceLabel,
                                EnablePlaylist   = gs.EnablePlaylist,
                                PlaylistName     = gs.PlaylistName,
                                PlaylistUsersTotal = gs.PlaylistUsersTotal,
                                PlaylistUsersCreated = gs.PlaylistUsersCreated,
                                PlaylistUsersUpdated = gs.PlaylistUsersUpdated,
                                PlaylistUsersFailed = gs.PlaylistUsersFailed,
                                Warnings         = new List<string>(gs.Warnings),
                                Errors           = new List<string>(gs.Errors),
                                MissingItems     = new List<string>(gs.MissingItems),
                                ElapsedMs        = gs.ElapsedMs,
                            };
                            boxSetMergeMap[key] = merged;
                            displayStatsList.Add(merged);
                        }
                    }
                    else
                    {
                        displayStatsList.Add(gs);
                    }
                }
                int displayTotal = displayStatsList.Count;
                for (int i = 0; i < displayStatsList.Count; i++)
                {
                    displayStatsList[i].GroupIndex = i + 1;
                    displayStatsList[i].GroupTotal = displayTotal;
                }

                // Emit per-group blocks
                _log.Blank();
                _log.Info("Results");
                _resultsShown = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                foreach (var gs in displayStatsList)
                    WriteGroupBlock(gs, dryRun, logMissing);
                _resultsShown = null;
                // Dry runs skip writes, so they would clear real failures; inactive groups count as gone.
                if (!dryRun) RecordGroupIssues(statsList, config.Tags.Where(t => t.Active).Select(GroupKey));

                // Log cleanup of tags from deleted/disabled groups (tags that had removals but
                // no matching entry in displayStatsList to attribute them to).
                var displayedTagNames = new HashSet<string>(
                    displayStatsList.Where(g => g.TagName != null).Select(g => g.TagName!),
                    StringComparer.OrdinalIgnoreCase);
                foreach (var kvp in tagRemovedByTag.Where(kvp => kvp.Value > 0 && !displayedTagNames.Contains(kvp.Key)))
                {
                    _log.Info("[Cleanup]");
                    _log.Skip($"Tag \"{kvp.Key}\" {(dryRun ? "would be removed" : "removed")} from {RunLog.Plural(kvp.Value, "item")} (its group is deleted or disabled)");
                    _log.Blank();
                }

                if (missingRun != null)
                {
                    _log.Blank();
                    _log.Info("» Missing titles");
                    try
                    {
                        await MissingTitles.SaveAsync(missingRun, config, _httpClient, _jsonSerializer, _log, cancellationToken).ConfigureAwait(false);
                        if (config.MissingExportToFile)
                        {
                            var folder = MissingTitlesExport.Write();
                            if (folder != null) _log.Debug($"  Missing titles written to {folder}");
                            else if (MissingTitlesExport.LastError != null) _log.Warn($"The missing titles could not be written to a file: {MissingTitlesExport.LastError}");
                        }
                    }
                    catch (OperationCanceledException) { throw; }
                    catch (Exception ex) { _log.Warn($"The missing titles could not be saved: {ex.Message}"); }
                }

                // Final summary
                int totalCollCreated = statsList.Count(g => g.CollectionCreated);
                int totalCollUpdated = statsList.Count(g => !g.CollectionCreated && !g.Skipped && g.EnableCollection && (g.CollectionItemsAdded > 0 || g.CollectionItemsRemoved > 0));
                int totalHsSynced = statsList.Count(g => g.HomeSectionSynced);
                int totalHsRemoved = statsList.Count(g => g.HomeSectionRemoved);

                int totalBoxSetsTagged = displayStatsList
                    .Where(g => g.BoxSetHse && !g.Skipped && g.ErrorMessage == null)
                    .Sum(g => g.BoxSetTaggedCount);
                int summaryTagsAdded = tagsAdded + totalBoxSetsTagged;

                if (aiConfigChanged)
                    Plugin.Instance.SaveConfiguration();

                int groupsFailed  = displayStatsList.Count(g => g.ErrorMessage != null || g.Errors.Count > 0);
                int groupsSkipped = displayStatsList.Count(g => g.Skipped);
                int groupsWarned  = displayStatsList.Count(g => !g.Skipped && g.ErrorMessage == null && g.Errors.Count == 0 && g.Warnings.Count > 0);
                int groupsOk      = displayStatsList.Count - groupsFailed - groupsSkipped - groupsWarned;
                string finalStatus = BuildFinalStatus(dryRun, groupsFailed, groupsWarned);
                LastRunStatus = $"{finalStatus} ({DateTime.Now:HH:mm})";

                _log.Rule();
                _log.Info("Summary");
                var _groupParts = new List<string> { $"{groupsOk} OK" };
                if (groupsWarned > 0) _groupParts.Add($"{groupsWarned} with warnings");
                if (groupsSkipped > 0) _groupParts.Add($"{groupsSkipped} skipped");
                if (groupsFailed > 0) _groupParts.Add($"{groupsFailed} failed");
                _log.Info($"  Groups:        {string.Join(", ", _groupParts)}");
                _log.Info($"  Tags:          +{summaryTagsAdded} added, -{tagsRemoved} removed");
                _log.Info(dryRun
                    ? $"  Collections:   {collWouldCreate} would be created, {collWouldUpdate} updated"
                    : $"  Collections:   {totalCollCreated} created, {totalCollUpdated} updated, {collDeleted} removed");
                if (statsList.Any(g => g.EnablePlaylist))
                    _log.Info($"  Playlists:     {statsList.Sum(g => g.PlaylistUsersCreated)} created, {statsList.Sum(g => g.PlaylistUsersUpdated)} updated{(statsList.Sum(g => g.PlaylistUsersFailed) > 0 ? $", {statsList.Sum(g => g.PlaylistUsersFailed)} failed" : "")}");
                _log.Info($"  Home sections: {totalHsSynced} synced, {totalHsRemoved + _deletedGroupRowsRemoved} removed");
                if (_userStatus?.SummaryLine() is string _disabledLine) _log.Info("  " + _disabledLine);
                GentleMode.WriteSummary(_log, "  ");
                _log.Info($"  Done in {elapsedStr}  ·  {StatusSymbol(groupsFailed, groupsWarned)} {finalStatus}");
                _log.Rule();
                SaveAppliedPicks();
                TimedRunsDone(config, config.Tags, startTime);   // the sync updated them: no timed run this period
            }
            catch (Exception ex)
            {
                LastRunStatus = $"Failed: {ex.Message}";
                _log.Error($"Sync aborted: {ex.Message}");
                WriteExceptionDebug(ex);
            }
            finally { ReleaseRunState(); IsRunning = false; PersistLog(); RealPosterBadges.QueueRebuild(); }
        }

        public async Task<(bool Success, string Message)> RunSingleEntryAsync(string entryName, CancellationToken cancellationToken)
        {
            // One run at a time (see RunGate): waits for a running sync / Run Group to finish.
            using (await RunGate.EnterAsync($"Run Group '{EntryLabel(entryName)}'", _logger, cancellationToken).ConfigureAwait(false))
                return await RunSingleEntryGatedAsync(entryName, cancellationToken).ConfigureAwait(false);
        }

        // The stats of the last single-group run (its footer), read by the Random pick task.
        internal GroupRunStats? LastSingleRun { get; private set; }

        // Set while the Random pick task runs a source (RunRandomPickAsync).
        private bool _pickOnly;

        /// <summary>
        /// Random pick task: Run Group for one source, limited to its tags and its collection
        /// (no playlists, home rows, top-lists or tag art), through the same paced code. The page's
        /// log and last-run status are left as they are. Null when the run did not get as far.
        /// </summary>
        internal async Task<GroupRunStats?> RunRandomPickAsync(string entryName, CancellationToken cancellationToken)
        {
            using (await RunGate.EnterAsync($"Random pick '{EntryLabel(entryName)}'", _logger, cancellationToken).ConfigureAwait(false))
            {
                IsRunning = true;
                _pickOnly = true;
                var savedLog = _log;
                var savedStatus = LastRunStatus;
                LastSingleRun = null;
                try
                {
                    lock (_appliedPicks) _appliedPicks.Clear();
                    var (ok, _) = await RunSingleEntryInternalAsync(entryName, cancellationToken).ConfigureAwait(false);
                    if (ok && !(Plugin.Instance?.Configuration?.DryRunMode ?? true)) SaveAppliedPicks();
                    return LastSingleRun;
                }
                finally
                {
                    LastSingleRun = null;   // the run's stats are not kept after it (see ReleaseRunState)
                    _pickOnly = false;
                    _log = savedLog;
                    LastRunStatus = savedStatus;
                    IsRunning = false;
                }
            }
        }

        // Set while a timed run (TimedRunsEntryPoint) runs a source: a whole Run Group, logged like Random pick.
        private bool _timedRun;

        /// <summary>
        /// Timed runs: a whole Run Group for one source (tags, collection, playlists, home rows,
        /// top-list), with the page's log and last-run status left as they are (one line in the
        /// plugin's log, written by the caller). Waits for a running sync; Ran is false when that
        /// sync updated the source in this period already (periodStart DateTime.MaxValue: never counted as
        /// done, new episodes for Recently Added TV). Marks the period done unless a dry run.
        /// </summary>
        internal async Task<(bool Ran, GroupRunStats? Stats, bool DryRun)> RunTimedAsync(string entryName, string groupKey, DateTime periodStart, CancellationToken cancellationToken)
        {
            using (await RunGate.EnterAsync($"Timed run '{entryName}'", _logger, cancellationToken).ConfigureAwait(false))
            {
                if (TimedRunState.Load().TryGetValue(groupKey, out var last) && last >= periodStart) return (false, null, false);
                var started = RunGate.ScheduleNow;
                // Saved while this waited: switched off, out of its schedule, renamed or without timed
                // runs now. Left alone (a Run Group would take an inactive source's tag and rows away;
                // that is the syncs' work, not a timed run's).
                var saved = Plugin.Instance?.Configuration;
                var current = saved?.Tags?.FirstOrDefault(t => string.Equals(GroupKey(t), groupKey, StringComparison.OrdinalIgnoreCase));
                if (current == null || !current.Active || !TimedRuns.On(current) || !IsScheduleActive(current.ActiveIntervals, started))
                    return (false, null, false);
                // Looked at every hour and after new episodes: nothing is run or written while the row stays the same.
                if (RecentTv.Is(current) && RecentTv.UpToDate(saved!, current, _libraryManager, _jsonSerializer, started)) return (false, null, false);
                bool dry = Plugin.Instance?.Configuration?.DryRunMode ?? true;
                IsRunning = true;
                _timedRun = true;
                var savedLog = _log;
                var savedStatus = LastRunStatus;
                LastSingleRun = null;
                try
                {
                    lock (_appliedPicks) _appliedPicks.Clear();
                    var (ok, _) = await RunSingleEntryInternalAsync(groupKey, cancellationToken).ConfigureAwait(false);
                    if (ok && !dry)
                    {
                        SaveAppliedPicks();   // the run made this period's Random pick too
                        TimedRunState.Save(new[] { groupKey }, started);
                    }
                    return (true, LastSingleRun, dry);
                }
                finally
                {
                    LastSingleRun = null;
                    _timedRun = false;
                    ReleaseRunState();
                    _log = savedLog;
                    LastRunStatus = savedStatus;
                    IsRunning = false;
                    RealPosterBadges.QueueRebuild();   // as after a Run Group
                }
            }
        }

        // A full sync or Run Group that updated these sources: their timed-run period is done (not in a dry run).
        // Only the ones the run really updated: active, with a tag, in their schedule when it started. A source
        // switched off (or out of its schedule) is not marked, so switching it on mid-period runs it at the next hour.
        private static void TimedRunsDone(PluginConfiguration config, IEnumerable<TagConfig> sources, DateTime started)
        {
            if (config.DryRunMode) return;
            TimedRuns.Done(sources.Where(t => t.Active && !string.IsNullOrWhiteSpace(t.Tag)
                && IsScheduleActive(t.ActiveIntervals, started)), started);
        }

        private async Task<(bool Success, string Message)> RunSingleEntryGatedAsync(string entryName, CancellationToken cancellationToken)
        {
            IsRunning = true;
            lock (ExecutionLog) ExecutionLog.Clear();
            LastStartedUtc = DateTime.UtcNow;
            LastRunStatus = "Running...";
            try
            {
            lock (_appliedPicks) _appliedPicks.Clear();
            var started = RunGate.ScheduleNow;
            var result = await RunSingleEntryInternalAsync(entryName, cancellationToken);
            if (result.Success && !(Plugin.Instance?.Configuration?.DryRunMode ?? true))
            {
                SaveAppliedPicks();
                // The source is fresh: its timed run waits for the next period.
                var runCfg = Plugin.Instance?.Configuration;
                var ran = FindEntry(runCfg?.Tags, entryName);
                if (runCfg != null && ran != null)
                    TimedRunsDone(runCfg, runCfg.Tags.Where(t => string.Equals(GroupKey(t), GroupKey(ran), StringComparison.OrdinalIgnoreCase)), started);
            }
            return result;
            }
            finally
            {
                ReleaseRunState();
                IsRunning = false;
                PersistLog();
                RealPosterBadges.QueueRebuild();   // ranked copies this run made get their film's badge
            }
        }

        /// <summary>
        /// Run Group on a top-list card: rebuilds just that list — its folder, tiles and badges
        /// (the same code the full sync uses), its home sections and its collection mirror. No
        /// source is fetched and no other list is touched. Manual movie lists are rebuilt from
        /// their current entries by <paramref name="rebuildManual"/> (the PrepareManualFolder code).
        /// </summary>
        public async Task<(bool Success, string Message)> RunSingleTopListAsync(
            string tagName, Func<TopListHomeSection, (bool Ok, string Message)> rebuildManual, CancellationToken cancellationToken)
        {
            // One run at a time (see RunGate): waits for a running sync / Run Group to finish.
            using (await RunGate.EnterAsync($"Run Group '{tagName}'", _logger, cancellationToken).ConfigureAwait(false))
                return await RunSingleTopListGatedAsync(tagName, rebuildManual, cancellationToken).ConfigureAwait(false);
        }

        private async Task<(bool Success, string Message)> RunSingleTopListGatedAsync(
            string tagName, Func<TopListHomeSection, (bool Ok, string Message)> rebuildManual, CancellationToken cancellationToken)
        {
            IsRunning = true;
            lock (ExecutionLog) ExecutionLog.Clear();
            LastStartedUtc = DateTime.UtcNow;
            LastRunStatus = "Running...";
            try
            {
                return await Task.Run(() => RunSingleTopListCore(tagName, rebuildManual, cancellationToken), cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                LastRunStatus = $"Failed: {ex.Message}";
                _log.Error($"Top-list '{tagName}' failed — {ex.Message}");
                return (false, ex.Message);
            }
            finally
            {
                IsRunning = false;
                PersistLog();
                RealPosterBadges.QueueRebuild();
            }
        }

        private (bool Success, string Message) RunSingleTopListCore(
            string tagName, Func<TopListHomeSection, (bool Ok, string Message)> rebuildManual, CancellationToken cancellationToken)
        {
            var config = Plugin.Instance?.Configuration;
            var startTime = DateTime.Now;
            _log = new RunLog(ExecutionLog, _logger, "", config?.ExtendedConsoleOutput ?? false, Progress);
            _log.Rule();
            _log.Info($"Home Screen Companion v{Plugin.Instance?.Version}  ·  {startTime:yyyy-MM-dd HH:mm}  ·  Single top-list: {tagName}");
            _log.Rule();
            if (config == null) { LastRunStatus = "Failed: no config"; _log.Error("Plugin configuration could not be loaded"); return (false, "Config not found"); }
            // Run on one top-list is a run like Run Group: a simulation in a dry run.
            bool dryRun = config.DryRunMode;
            if (dryRun) _log.Warn(DryRun.Header);

            var tl = (config.TopLists ?? new List<TopListHomeSection>())
                .FirstOrDefault(t => string.Equals(t.TagName, tagName, StringComparison.OrdinalIgnoreCase));
            if (tl == null)
            {
                LastRunStatus = "Failed: top-list not found";
                _log.Error($"Top-list '{tagName}' was not found in the saved settings — save your settings and try again");
                return (false, $"Top-list '{tagName}' not found in saved config");
            }

            bool isShow = ShowTopList.IsShows(tl);
            bool byTag = (config.Tags ?? new List<TagConfig>()).Any(t => string.Equals((t.Tag ?? "").Trim(), tl.TagName, StringComparison.OrdinalIgnoreCase));
            int warnings = 0, errors = 0;
            string listSummary;

            _log.Blank();
            _log.Info("» Top-list");
            if (byTag || isShow)
            {
                // Same rebuild as the full sync, limited to this list. A show list is rebuilt from
                // its tag or, when picked by hand, from the shows saved in its folder.
                SyncTopListFolders(config, dryRun, tl.TagName, cancellationToken);
                var tlFolder = Path.Combine(Plugin.Instance!.DataFolderPath, "toplists", SanitizeTopListFolderName(tl.TagName));
                var inFolder = isShow ? RunLog.Plural(ShowTopList.ReadManifest(tlFolder, _jsonSerializer).Count, "show")
                    : RunLog.Plural(TopListFiles.Strms(tlFolder).Length, "movie");
                // A dry run left the folder as it was: say what is in it, not that it was synced.
                listSummary = dryRun ? $"dry run — {inFolder} in its library folder, not changed" : $"{inFolder} synced to its library folder";
            }
            else if (dryRun)
            {
                _log.Skip($"Dry run — top-list '{tl.TagName}': its folder would be rebuilt from its saved movies");
                listSummary = "dry run";
            }
            else
            {
                UseTopListLibraryOptions(Path.Combine(Plugin.Instance!.DataFolderPath, "toplists", SanitizeTopListFolderName(tl.TagName)));
                var (ok, msg) = rebuildManual(tl);
                if (ok) _log.Ok($"Top-list '{tl.TagName}': {msg}");
                else { errors++; _log.Error($"Top-list '{tl.TagName}' failed — {msg}"); }
                RefreshTopListFolder(Path.Combine(Plugin.Instance!.DataFolderPath, "toplists", SanitizeTopListFolderName(tl.TagName)));
                listSummary = ok ? msg : "rebuild failed";
            }

            if (!isShow)
            {
                _log.Blank();
                _log.Info("» Home sections");
                TopListSyncTask.SyncAll(_libraryManager, _userViewManager, _userManager, _jsonSerializer, _logger, cancellationToken, _log, tl.TagName, dryRun);

                _log.Blank();
                _log.Info("» Collection mirror");
                var folder = Path.Combine(Plugin.Instance!.DataFolderPath, "toplists", SanitizeTopListFolderName(tl.TagName));
                var changes = TopListCollectionMirror.SyncFolder(folder, cancellationToken, dryRun).GetAwaiter().GetResult();
                if (TopListCollectionMirror.Enabled || changes > 0)
                    _log.Ok(dryRun ? $"Dry run: top-list '{tl.TagName}': {RunLog.Plural(changes, "collection membership")} would change"
                                   : $"Top-list '{tl.TagName}': {RunLog.Plural(changes, "collection membership")} changed");
                else
                    _log.Skip($"Top-list '{tl.TagName}': collection mirror is off — nothing to do");
            }

            string finalStatus = BuildFinalStatus(false, errors, errors == 0 && warnings > 0 ? 1 : 0);
            LastRunStatus = $"{finalStatus} ({DateTime.Now:HH:mm})";
            _log.Rule();
            _log.Info($"Top-list '{tl.TagName}': {listSummary}  ·  {RunLog.Elapsed(DateTime.Now - startTime)}");
            _log.Rule();
            return (errors == 0, $"Top-list '{tl.TagName}': {listSummary}");
        }

        // Set while PreviewEntryAsync runs: the single-entry run uses this unsaved source, changes
        // nothing and stops once the source's matches are known.
        private SourcePreview? _preview;

        /// <summary>
        /// What a source would tag right now, from its unsaved settings (any source type; group =
        /// every URL / collection / playlist of the card). Runs the real single-entry fetch and
        /// matching code with nothing written (no tags, no tag cache, no log, no AiLastRunDate).
        /// An AI source asks the provider once, ignoring the refresh interval.
        /// </summary>
        internal async Task<SourcePreview> PreviewEntryAsync(TagConfig source, CancellationToken cancellationToken, List<TagConfig>? group = null, string previewUserId = "")
        {
            var preview = new SourcePreview(source, group) { UserId = previewUserId ?? "" };
            // Previews share the run state below, so they take turns (a second preview waits for
            // the first instead of failing); a real sync still turns them away. The preview holds
            // RunGate while it runs, so a sync or Run Group started meanwhile waits for it.
            await _previewGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
            using var runGate = RunGate.TryEnter("Preview");
            if (runGate == null || IsRunning) { preview.Message = "A sync is running — try again when it has finished."; return preview; }
            IsRunning = true;
            var savedLog = _log;
            var savedWrittenTags = _writtenTags;
            var savedStatus = LastRunStatus;
            _preview = preview;
            try
            {
                var (success, message) = await RunSingleEntryInternalAsync(source.Name, cancellationToken);
                if (!preview.Done) preview.Message = success ? "This source has no preview." : message;
            }
            catch (Exception ex) { preview.Message = "Preview failed: " + ex.Message; }
            finally
            {
                ReleaseRunState();
                _preview = null;
                _log = savedLog;
                _writtenTags = savedWrittenTags;
                LastRunStatus = savedStatus;
                IsRunning = false;
            }
            return preview;
            }
            finally { _previewGate.Release(); }
        }

        private readonly SemaphoreSlim _previewGate = new SemaphoreSlim(1, 1);

        private async Task<(bool Success, string Message)> RunSingleEntryInternalAsync(string entryName, CancellationToken cancellationToken)
        {
            var config = Plugin.Instance?.Configuration;
            if (config == null) return (false, "Config not found");
            _writtenTags = BuildWrittenTags(config);
            _userStatus = UserStatus.Read(_userManager);

            var tagConfig = _preview?.Source ?? FindEntry(config.Tags, entryName);
            if (tagConfig == null) { LastRunStatus = $"Failed: entry not found"; _log.Error($"Group '{EntryLabel(entryName)}' was not found in the saved settings — save your settings and try again"); return (false, $"Entry '{EntryLabel(entryName)}' not found in saved config"); }
            if (string.IsNullOrWhiteSpace(tagConfig.Tag)) { LastRunStatus = "Failed: no tag name"; _log.Error($"Group '{EntryLabel(entryName)}' has no tag name"); return (false, "Entry has no tag name"); }
            NormalizeNextWatch(tagConfig);

            // A group with several URLs / local sources is stored as one flat TagConfig per source
            // (same Name + Tag). tagConfig owns the shared settings; groupEntries supplies the sources.
            var groupEntryKey = GroupKey(tagConfig);
            var groupEntries = _preview != null ? _preview.Group : config.Tags
                .Where(t => string.Equals(GroupKey(t), groupEntryKey, StringComparison.OrdinalIgnoreCase))
                .ToList();

            string _displayName = !string.IsNullOrWhiteSpace(tagConfig.Name) ? $"{tagConfig.Name} [{tagConfig.Tag.Trim()}]" : tagConfig.Tag.Trim();
            string _srcLabel = string.IsNullOrEmpty(tagConfig.SourceType) ? "External" : tagConfig.SourceType;

            // Detail lines are always made: the plugin's log file gets them all, the page shows them
            // only with Extended log on (RunLog). A preview has no log to write them to.
            bool debug = _preview == null;
            bool dryRun = config.DryRunMode || _preview != null;
            bool logMissing = config.LogMissingItems;
            var startTime = DateTime.Now;
            // A preview has no log; the Random pick task keeps the page's log and status as they are
            // (it logs one line per source itself).
            _log = _preview != null || _pickOnly || _timedRun ? new RunLog(new List<string>(), null, "", false) : new RunLog(ExecutionLog, _logger, "", config.ExtendedConsoleOutput, Progress);
            if (_preview == null && RotatingRow.Is(tagConfig))
            {
                _log.Rule();
                _log.Info($"Home Screen Companion v{Plugin.Instance?.Version}  ·  {startTime:yyyy-MM-dd HH:mm}  ·  Single group: {_displayName}");
                if (dryRun) _log.Skip("Dry run: the rotating row is not changed");
                else ManageHomeSections(config, cancellationToken, debug, null, tagConfig.Tag.Trim());
                _log.Rule();
                LastRunStatus = dryRun ? $"Dry run — completed ({DateTime.Now:HH:mm})" : $"Completed ({DateTime.Now:HH:mm})";
                return (true, dryRun ? "Dry run — the rotating row is not changed" : "Rotating row synced");
            }
            if (_preview == null && tagConfig.SourceType == "AI" && tagConfig.AiRefreshIntervalDays > 0 &&
                tagConfig.Active && IsScheduleActive(tagConfig.ActiveIntervals) &&
                tagConfig.AiLastRunDate > DateTime.MinValue &&
                (DateTime.UtcNow - tagConfig.AiLastRunDate).TotalDays < tagConfig.AiRefreshIntervalDays)
            {
                var _nextAiRun = tagConfig.AiLastRunDate.AddDays(tagConfig.AiRefreshIntervalDays);
                _log.Rule();
                _log.Info($"Home Screen Companion v{Plugin.Instance?.Version}  ·  {startTime:yyyy-MM-dd HH:mm}  ·  Single group: {_displayName}");
                _log.Skip($"Skipped: AI refresh not due until {_nextAiRun:yyyy-MM-dd}");
                _log.Rule();
                LastRunStatus = $"Skipped ({DateTime.Now:HH:mm})";
                return (true, $"Skipped — AI refresh not due until {_nextAiRun:yyyy-MM-dd}");
            }

            var allItems = _libraryManager.GetItemList(new InternalItemsQuery
            {
                IncludeItemTypes = BuildItemTypes(config),
                Recursive = true,
                IsVirtualItem = false
            }).ToList();
            StartPopularity(allItems);
            StartPlaybackHistory(config, new[] { tagConfig });

            int _movieCount = allItems.Count(i => i.GetType().Name.Contains("Movie"));
            int _seriesCount = allItems.Count(i => i.GetType().Name.Contains("Series"));
            _log.Rule();
            _log.Info($"Home Screen Companion v{Plugin.Instance?.Version}  ·  {startTime:yyyy-MM-dd HH:mm}  ·  Single group: {_displayName}");
            if (dryRun) _log.Warn("DRY RUN — nothing will be changed, the log shows what would happen");
            _log.Info($"  Library: {_movieCount:N0} movies, {_seriesCount:N0} series");
            if (_preview == null) GentleMode.Announce(_log);
            if (_preview == null) RefreshTitleRefs(groupEntries, dryRun);
            _log.Rule();

            var gs = new GroupRunStats
            {
                DisplayName = _displayName,
                GroupName = tagConfig.Name,
                SourceType = _srcLabel,
                SourceLabel = DescribeSource(tagConfig),
                EnableTag = tagConfig.EnableTag && !tagConfig.OnlyCollection,
                EnableCollection = tagConfig.EnableCollection,
                EnableHomeSection = SourceTopLists.PlainRow(tagConfig),
                EnablePlaylist = tagConfig.EnablePlaylist,
                PlaylistName = string.IsNullOrWhiteSpace(tagConfig.PlaylistName) ? tagConfig.Name : tagConfig.PlaylistName,
                PlaylistUsersTotal = tagConfig.PlaylistUserIds?.Count ?? 0,
                BoxSetHse = IsBoxSetHomeSectionEntry(tagConfig),
                TagName = tagConfig.Tag.Trim(),
                Tags = tagConfig.AllTags(),
                CollectionName = string.IsNullOrWhiteSpace(tagConfig.CollectionName) ? tagConfig.Tag.Trim() : tagConfig.CollectionName.Trim(),
                GroupIndex = 1,
                GroupTotal = 1
            };
            var groupTimer = System.Diagnostics.Stopwatch.StartNew();

            if (_preview == null && (!tagConfig.Active || !IsScheduleActive(tagConfig.ActiveIntervals)))
                return OffScheduleSingleRun(config, tagConfig, gs, startTime, dryRun, logMissing, debug, cancellationToken);

            var _topListsFolder = Path.Combine(Plugin.Instance!.DataFolderPath, "toplists") + Path.DirectorySeparatorChar;
            var imdbLookup = new Dictionary<string, List<BaseItem>>(StringComparer.OrdinalIgnoreCase);
            foreach (var item in allItems)
            {
                if (item.LocationType != LocationType.FileSystem) continue;
                if (!string.IsNullOrEmpty(item.Path) &&
                    (item.Path.StartsWith(_topListsFolder, StringComparison.OrdinalIgnoreCase) || RankedCollections.IsRankedPath(item.Path)))
                    continue;
                var imdb = item.GetProviderId("Imdb");
                if (!string.IsNullOrEmpty(imdb))
                {
                    if (!imdbLookup.ContainsKey(imdb)) imdbLookup[imdb] = new List<BaseItem>();
                    imdbLookup[imdb].Add(item);
                }
            }

            // See Execute: top-list copies never take part in local matching.
            var matchableItems = allItems.Where(i => string.IsNullOrEmpty(i.Path)
                || !(i.Path.StartsWith(_topListsFolder, StringComparison.OrdinalIgnoreCase) || RankedCollections.IsRankedPath(i.Path))).ToList();

            var seriesEpisodeCache = new Dictionary<long, BaseItem>();
            var personCache = new Dictionary<string, HashSet<long>>(StringComparer.OrdinalIgnoreCase);
            var collectionMembershipCache = new Dictionary<string, HashSet<long>>(StringComparer.OrdinalIgnoreCase);
            var mediaInfoCache = new Dictionary<long, CachedMediaInfo>();
            _otherVersions.Clear();
            _seriesInfo.Clear();
            _tmdb = new TmdbRatings(config.TmdbApiKey, _httpClient, _jsonSerializer);
            var userDataCache = new Dictionary<(Guid, long), (bool Played, DateTimeOffset? LastPlayedDate, int PlayCount)>();
            var seriesLastPlayedCache = new Dictionary<(Guid, long), DateTimeOffset?>();
            var preloadedUsers = _userManager.GetUserList(new UserQuery { IsDisabled = false });
            Dictionary<long, List<string>>? seriesEpisodeNamesCache = null;

            var needsMediaInfoEval = tagConfig.SourceType == "MediaInfo"
                || (tagConfig.MediaInfoFilters?.Count > 0 || tagConfig.MediaInfoConditions?.Count > 0);

            if (needsMediaInfoEval)
            {
                bool singleTagAnyEpisodePersonCriteria = TagConfigTargetsEpisodes(tagConfig)
                    && GetAllCriteria(tagConfig).Any(c => { var s = c.TrimStart('!'); return s.StartsWith("Actor:") || s.StartsWith("Director:") || s.StartsWith("Writer:"); });
                var allCriteria = (tagConfig.MediaInfoFilters ?? new List<MediaInfoFilter>())
                    .SelectMany(f => f.Criteria ?? new List<string>())
                    .Concat(tagConfig.MediaInfoConditions ?? new List<string>())
                    .Select(c => c.Length > 0 && c[0] == '!' ? c.Substring(1) : c)
                    .Distinct(StringComparer.OrdinalIgnoreCase);
                BaseItem[]? allPersonsTag = null;
                foreach (var c in allCriteria)
                {
                    var p = SplitTextCriterion(c);
                    if ((p.Length == 2 || (p.Length == 3 && (p[1] == "exact" || p[1] == "contains")))
                        && (p[0] == "Actor" || p[0] == "Director" || p[0] == "Writer")
                        && Enum.TryParse<MediaBrowser.Model.Entities.PersonType>(p[0], out var personTypeEnum))
                    {
                        string matchOp = p.Length == 3 ? p[1] : "exact";
                        string personNameRaw = p.Length == 3 ? p[2].Trim() : p[1].Trim();
                        var personTypes = singleTagAnyEpisodePersonCriteria && p[0] == "Actor"
                            ? new[] { personTypeEnum, MediaBrowser.Model.Entities.PersonType.GuestStar }
                            : new[] { personTypeEnum };
                        foreach (var singleName in personNameRaw.Split(new[] { ',', '\n', '\r' }, StringSplitOptions.RemoveEmptyEntries).Select(n => n.Trim()).Where(n => n.Length > 0))
                        {
                            if (matchOp == "contains")
                            {
                                string containsKey = $"{p[0]}:contains:{singleName}";
                                if (personCache.ContainsKey(containsKey)) continue;
                                allPersonsTag ??= _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Person" } }).ToArray();
                                var combinedIds = new HashSet<long>();
                                foreach (var matchingPerson in allPersonsTag.Where(person => person.Name?.IndexOf(singleName, StringComparison.OrdinalIgnoreCase) >= 0))
                                {
                                    foreach (var mi in _libraryManager.GetItemList(new InternalItemsQuery
                                    {
                                        PersonIds = new[] { matchingPerson.InternalId },
                                        PersonTypes = personTypes,
                                        IncludeItemTypes = singleTagAnyEpisodePersonCriteria ? new[] { "Movie", "Series", "Episode" } : new[] { "Movie", "Series" },
                                        Recursive = true,
                                        IsVirtualItem = false
                                    })) combinedIds.Add(mi.InternalId);
                                }
                                personCache[containsKey] = combinedIds;
                            }
                            else
                            {
                                string indivKey = p.Length == 3 ? $"{p[0]}:{p[1]}:{singleName}" : $"{p[0]}:{singleName}";
                                if (personCache.ContainsKey(indivKey)) continue;
                                var personItem = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Person" }, Name = singleName }).FirstOrDefault();
                                personCache[indivKey] = personItem == null ? new HashSet<long>() :
                                    _libraryManager.GetItemList(new InternalItemsQuery
                                    {
                                        PersonIds = new[] { personItem.InternalId },
                                        PersonTypes = personTypes,
                                        IncludeItemTypes = singleTagAnyEpisodePersonCriteria ? new[] { "Movie", "Series", "Episode" } : new[] { "Movie", "Series" },
                                        Recursive = true,
                                        IsVirtualItem = false
                                    }).Select(x => x.InternalId).ToHashSet();
                            }
                        }
                    }
                }
                if (NeedsMediaDetails(tagConfig))
                {
                    foreach (var item in allItems)
                    {
                        // A show's details come from all its episodes, made when a rule needs them (SeriesMediaInfo).
                        if (item.LocationType != LocationType.FileSystem || IsSeries(item)) continue;
                        mediaInfoCache[item.InternalId] = ExtractMediaInfo(item);
                    }
                }
                var singleTagCollPlCriteria = GetAllCriteria(tagConfig)
                    .Select(c => c.Length > 0 && c[0] == '!' ? c.Substring(1) : c)
                    .Where(c => c.StartsWith("Collection:", StringComparison.OrdinalIgnoreCase) || c.StartsWith("Playlist:", StringComparison.OrdinalIgnoreCase))
                    .Distinct(StringComparer.OrdinalIgnoreCase);
                Dictionary<string, List<long>>? versionIdsByKey = null;
                foreach (var crit in singleTagCollPlCriteria)
                {
                    var colonIdx = crit.IndexOf(':');
                    if (colonIdx < 1) continue;
                    var sourceKind = crit.Substring(0, colonIdx);
                    var sourceNamesRaw = crit.Substring(colonIdx + 1).Trim();
                    string[] folderTypes = sourceKind.Equals("Playlist", StringComparison.OrdinalIgnoreCase)
                        ? new[] { "Playlist" } : new[] { "BoxSet" };
                    foreach (var singleName in SplitCommaValues(sourceNamesRaw))
                    {
                        var indivKey = sourceKind + ":" + singleName;
                        if (collectionMembershipCache.ContainsKey(indivKey)) continue;
                        var folder = _libraryManager.GetItemList(new InternalItemsQuery
                        {
                            IncludeItemTypes = folderTypes,
                            Recursive = true
                        }).FirstOrDefault(i => string.Equals(i.Name, singleName, StringComparison.OrdinalIgnoreCase));
                        if (folder == null) { collectionMembershipCache[indivKey] = new HashSet<long>(); continue; }
                        var members = sourceKind.Equals("Playlist", StringComparison.OrdinalIgnoreCase)
                            ? _libraryManager.GetItemList(new InternalItemsQuery { ListIds = new[] { folder.InternalId } })
                            : _libraryManager.GetItemList(new InternalItemsQuery { CollectionIds = new[] { folder.InternalId }, IsVirtualItem = false });
                        collectionMembershipCache[indivKey] = MembershipIds(members, allItems, ref versionIdsByKey);
                    }
                }

                // Pre-populate userDataCache for all top-level items when IsPlayed/PlayCount/WatchedByCount/LastPlayed criteria exist
                bool needsItemUserData = GetAllCriteria(tagConfig).Any(c =>
                {
                    var _cp = c.TrimStart('!').Split(':');
                    return (_cp.Length == 4 && _cp[0] == "LastPlayed") || _cp[0] == "IsPlayed" || _cp[0] == "PlayCount" || _cp[0] == "WatchedByCount";
                });
                if (needsItemUserData && preloadedUsers?.Length > 0)
                {
                    foreach (var _user in preloadedUsers)
                    {
                        foreach (var _topItem in allItems)
                        {
                            var _k = (_user.Id, _topItem.InternalId);
                            if (userDataCache.ContainsKey(_k)) continue;
                            userDataCache[_k] = UserDataOf(_user, _topItem);
                        }
                    }
                }

                // Pre-fetch all episodes once if needed for LastPlayed or EpisodeTitle caches
                bool needsSeriesLastPlayed = GetAllCriteria(tagConfig).Any(c =>
                    c.TrimStart('!').Split(':') is var p && p.Length == 4 && p[0] == "LastPlayed");
                bool needsEpisodeTitleCache = GetAllCriteria(tagConfig).Any(c =>
                    c.TrimStart('!').StartsWith("EpisodeTitle:", StringComparison.OrdinalIgnoreCase));
                List<BaseItem>? allEpisodes = null;
                if (needsSeriesLastPlayed || needsEpisodeTitleCache)
                {
                    allEpisodes = _libraryManager.GetItemList(new InternalItemsQuery
                    {
                        IncludeItemTypes = new[] { "Episode" },
                        Recursive = true,
                        IsVirtualItem = false
                    }).ToList();
                }

                if (needsSeriesLastPlayed && preloadedUsers?.Length > 0 && allEpisodes != null)
                {
                    PreloadSeriesLastPlayed(preloadedUsers, allEpisodes, userDataCache, seriesLastPlayedCache);
                }

                if (needsEpisodeTitleCache && allEpisodes != null)
                {
                    seriesEpisodeNamesCache = new Dictionary<long, List<string>>();
                    foreach (var ep in allEpisodes)
                    {
                        if (string.IsNullOrEmpty(ep.Name)) continue;
                        BaseItem? seriesItem = null;
                        var parent = ep.Parent;
                        if (parent != null)
                        {
                            if (parent.GetType().Name.Contains("Series")) seriesItem = parent;
                            else if (parent.GetType().Name.Contains("Season") && parent.Parent?.GetType().Name.Contains("Series") == true)
                                seriesItem = parent.Parent;
                        }
                        if (seriesItem == null) continue;
                        if (!seriesEpisodeNamesCache.TryGetValue(seriesItem.InternalId, out var nameList))
                        {
                            nameList = new List<string>();
                            seriesEpisodeNamesCache[seriesItem.InternalId] = nameList;
                        }
                        nameList.Add(ep.Name);
                    }
                }
            }

            RecordImportedCollections(Plugin.Instance?.Configuration);
            string tagName = tagConfig.Tag.Trim();
            string cName = string.IsNullOrWhiteSpace(tagConfig.CollectionName) ? tagName : tagConfig.CollectionName.Trim();
            int effectiveLimit = FetchLimit(tagConfig);
            var blacklist = new HashSet<string>(tagConfig.Blacklist ?? new List<string>(), StringComparer.OrdinalIgnoreCase);
            var passesFilters = FilterConditionsCheck(tagConfig, seriesEpisodeCache, personCache, userDataCache, mediaInfoCache,
                preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache);
            // Remove this tag from the cache before repopulating so blacklisted items don't get
            // immediately re-tagged by the real-time event handler when UpdateItem is called.
            // (Full run clears the entire cache first; single run must do a targeted removal.)
            // Another group in schedule with the same tag: its titles keep the tag. When all those
            // groups are Manual Lists their titles are known (_keptByTag), so the tag still comes off
            // the titles this source no longer has and stays on theirs. Otherwise this run only adds
            // the tag; taking it off is left to the full sync, which knows every group's titles.
            // The same goes for each of the source's extra tags (outTags: the Tag and its extra tags).
            var outTags = tagConfig.AllTags();
            var _keptByTag = new Dictionary<string, HashSet<Guid>>(StringComparer.OrdinalIgnoreCase);
            var _sharedTags = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            if (_preview == null)
                foreach (var t in outTags.Where(t => TagUsedElsewhereInSchedule(config, tagConfig, t)))
                {
                    if (SharedManualTitles(config, tagConfig, t) is List<BaseItem> _kept) _keptByTag[t] = new HashSet<Guid>(_kept.Select(i => i.Id));
                    else _sharedTags.Add(t);
                }
            bool _tagShared = _sharedTags.Contains(tagName);
            if (_preview == null)
                foreach (var t in outTags.Where(t => !_sharedTags.Contains(t))) TagCacheManager.Instance.RemoveTagFromAllEntries(t);
            var matchedLocalItems = new List<BaseItem>();
            var _srcTitles = new Dictionary<TagConfig, int>();   // per URL / local source of the group
            var _perSrc = new List<(TagConfig Src, List<BaseItem> Items)>();   // each URL's / local source's titles, for Random pick
            int? _randomCounted = null;   // Random pick: the titles counted in its Max (pinned ones included)
            List<BaseItem> tagOutputItems = matchedLocalItems;
            List<BaseItem> collectionOutputItems = matchedLocalItems;
            int _listCount = 0;
            // List sources (URLs / the AI) that returned nothing: with "Preserve tags and collections
            // on empty result" the run leaves the group as it is, like the full sync.
            var _emptySources = new List<string>();
            var _failedSources = new List<string>();   // the empty sources that could not be read (see ListFetcher.IsFailure)

            _log.Blank();
            _log.Info("» Fetching sources");
            _log.Section($"[1/1] {_displayName}");
            _log.Step($"Fetching sources — {StepName(tagConfig.Name, tagConfig.Tag.Trim())}");
            _log.Debug("  " + DescribeSourceDetail(tagConfig, effectiveLimit) + (groupEntries.Count > 1 ? $"  ·  {groupEntries.Count} sources in group" : ""));

            // Saved without a URL / local source yet: nothing is changed (see Execute).
            if (groupEntries.All(HasNoSourceYet))
            {
                if (_preview != null) return (false, "Nothing to preview yet: " + NoSourceYetReason(tagConfig) + ".");
                gs.Skipped = true;
                gs.SkipReason = NoSourceYetReason(tagConfig);
                gs.ElapsedMs = groupTimer.ElapsedMilliseconds;
                WriteFetchLine(gs);
                WriteSingleRunFooter(gs, startTime, dryRun, logMissing);
                return (true, gs.SkipReason + " — skipped");
            }

            // Not for a Preview: it changes nothing.
            var missingRun = config.ShowMissingTitles && _preview == null ? new MissingTitles.Run() : null;
            try
            {
                _tmdb?.BeginSource();
                var fetcher = new ListFetcher(_httpClient, _jsonSerializer);

                if (string.IsNullOrEmpty(tagConfig.SourceType) || tagConfig.SourceType == "External")
                {
                    // One fetch per URL in the group; limit applies per URL (same as the full run)
                    foreach (var src in groupEntries)
                    {
                        if (string.IsNullOrWhiteSpace(src.Url)) continue;
                        int srcLimit = FetchLimit(src);
                        var fetchTimer = System.Diagnostics.Stopwatch.StartNew();
                        var items = await fetcher.FetchItems(src.Url, srcLimit, config.TraktClientId, config.MdblistApiKey, config.TmdbApiKey, cancellationToken,
                            CountsTowardLimit(imdbLookup, blacklist, passesFilters), LibraryImdb(imdbLookup));
                        fetchTimer.Stop();
                        // Entries of a JSON list left out, or a TMDb list cut at TMDb's page limit
                        // (see ListFetcher.LastNote): a warning, not a failure.
                        if (fetcher.LastNote != null) gs.Warnings.Add($"{src.Url.Trim()}: {fetcher.LastNote}");
                        // Empty with "Preserve…" on: the URL's last good entries stand in for it (see LastGoodLists).
                        if (items.Count > 0) { if (_preview == null && !dryRun) LastGoodLists.Save(src.Url, items, _jsonSerializer); }
                        else if (_preview == null && config.PreserveTagsOnEmptyResult && LastGoodLists.Load(src.Url, _jsonSerializer) is var _lastGood && _lastGood != null)
                        {
                            items = _lastGood.Value.Items;
                            (ListFetcher.IsFailure(fetcher.LastError) ? gs.Errors : gs.Warnings).Add(StandInMessage(src.Url, fetcher.LastError, _lastGood.Value.SavedUtc));
                        }
                        _listCount += items.Count;
                        missingRun?.Record(src, items, i => string.IsNullOrEmpty(i.Imdb) || !blacklist.Contains(i.Imdb));
                        // One URL of several that does not exist (404): left out, as in the full sync.
                        if (items.Count == 0 && groupEntries.Count > 1 && ListFetcher.IsGone(fetcher.LastError))
                        {
                            if (_preview == null)
                                gs.Errors.Add($"{src.Url.Trim()}: the list does not exist{Why(fetcher.LastError)} — it was left out and the group's other lists were used. Remove the URL from the source or fix it.");
                            continue;
                        }
                        if (items.Count == 0) _emptySources.Add(src.Url.Trim() + (fetcher.LastError != null ? $" ({fetcher.LastError})" : ""));
                        if (items.Count == 0 && ListFetcher.IsFailure(fetcher.LastError)) _failedSources.Add(_emptySources[_emptySources.Count - 1]);
                        int _srcMatched = 0, _srcBlacklisted = 0, _srcMissingBefore = gs.MissingItems.Count;
                        var _srcItems = new List<BaseItem>();
                        _perSrc.Add((src, _srcItems));
                        foreach (var extItem in items)
                        {
                            if (string.IsNullOrEmpty(extItem.Imdb)) continue;
                            if (blacklist.Contains(extItem.Imdb)) { _srcBlacklisted++; _log.Debug($"    Blacklisted: {extItem.Name} ({extItem.Imdb})"); continue; }
                            if (_preview == null && tagConfig.EnableTag && !tagConfig.OnlyCollection && CachesWholeList(tagConfig))
                                foreach (var t in outTags) TagCacheManager.Instance.AddToCache($"imdb_{extItem.Imdb}", t);
                            if (imdbLookup.TryGetValue(extItem.Imdb, out var localItems))
                            {
                                _srcMatched++;
                                foreach (var localItem in localItems)
                                {
                                    if (!matchedLocalItems.Contains(localItem)) matchedLocalItems.Add(localItem);
                                    if (!_srcItems.Contains(localItem)) _srcItems.Add(localItem);
                                }
                            }
                            else
                            {
                                gs.MissingItems.Add($"{extItem.Name}  {extItem.Imdb}");
                                _preview?.Missing.Add(new PreviewMissingTitle(extItem.Name, null, extItem.Imdb));
                            }
                        }
                        _srcTitles[src] = _srcMatched;
                        _log.Debug($"  {src.Url}  →  {items.Count} items in {fetchTimer.ElapsedMilliseconds} ms  ·  {_srcMatched} matched by IMDb id  ·  {gs.MissingItems.Count - _srcMissingBefore} not in library  ·  {_srcBlacklisted} blacklisted");
                    }
                }
                else if (tagConfig.SourceType == "LocalCollection" || tagConfig.SourceType == "LocalPlaylist")
                {
                    string[] folderTypes = tagConfig.SourceType == "LocalPlaylist" ? new[] { "Playlist" } : new[] { "BoxSet" };
                    var allFolders = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = folderTypes, Recursive = true });
                    var missingSources = new List<string>();

                    // One pass per local source in the group; limit applies per source (same as the full run)
                    foreach (var src in groupEntries)
                    {
                        if (string.IsNullOrEmpty(src.LocalSourceId)) continue;
                        int srcLimit = FetchLimit(src);
                        var localSourceFolder = allFolders.FirstOrDefault(i => string.Equals(i.Name, src.LocalSourceId, StringComparison.OrdinalIgnoreCase));
                        if (localSourceFolder == null)
                        {
                            missingSources.Add(src.LocalSourceId);
                            gs.Warnings.Add($"{DescribeSource(tagConfig)} '{src.LocalSourceId}' was not found in the library");
                            continue;
                        }
                        _log.Debug($"  Found source '{localSourceFolder.Name}'  ({localSourceFolder.GetType().Name})");

                        var children = tagConfig.SourceType == "LocalCollection"
                            ? _libraryManager.GetItemList(new InternalItemsQuery { CollectionIds = new[] { localSourceFolder.InternalId }, IsVirtualItem = false }).ToList()
                            : _libraryManager.GetItemList(new InternalItemsQuery { ListIds = new[] { localSourceFolder.InternalId } }).ToList();
                        _listCount += children.Count;
                        var srcMatched = new List<BaseItem>();
                        foreach (var child in children)
                        {
                            if (child == null) continue;
                            BaseItem itemToTag = child;
                            if (child.GetType().Name.Contains("PlaylistItem")) { try { var inner = ((dynamic)child).Item; if (inner != null) itemToTag = inner; } catch { } }
                            if (itemToTag.GetType().Name.Contains("Episode")) { try { var series = ((dynamic)itemToTag).Series; if (series != null) itemToTag = series; } catch { } }
                            if (!IsTaggableTopLevelItem(itemToTag)) continue;
                            // A top-list or ranked copy counts as its original (same as the full run).
                            foreach (var title in OriginalsOf(itemToTag, imdbLookup))
                            {
                                var imdb = title.GetProviderId("Imdb");
                                if (!string.IsNullOrEmpty(imdb) && blacklist.Contains(imdb)) continue;
                                if (passesFilters != null && !passesFilters(title)) continue;
                                if (!srcMatched.Contains(title)) srcMatched.Add(title);
                            }
                        }
                        if (srcLimit < NoLimit)
                            srcMatched = FirstTitles(srcMatched, srcLimit);
                        foreach (var m in srcMatched)
                            if (!matchedLocalItems.Contains(m)) matchedLocalItems.Add(m);
                        _perSrc.Add((src, srcMatched));
                        _srcTitles[src] = TitleCount(srcMatched);
                        _log.Debug($"  '{src.LocalSourceId}'  →  {children.Count} items, {srcMatched.Count} usable movies/series");
                    }

                    // Only fail outright if no source in the group could be resolved
                    if (missingSources.Count > 0 && matchedLocalItems.Count == 0 && _listCount == 0)
                    {
                        gs.ErrorMessage = $"Source '{string.Join("', '", missingSources)}' not found";
                        gs.Warnings.Clear();
                        gs.ElapsedMs = groupTimer.ElapsedMilliseconds;
                        WriteFetchLine(gs);
                        WriteSingleRunFooter(gs, startTime, dryRun, logMissing);
                        return (false, $"Source '{string.Join("', '", missingSources)}' not found");
                    }
                }
                else if (tagConfig.SourceType == "Manual")
                {
                    matchedLocalItems = ManualItems(tagConfig, blacklist, effectiveLimit, gs, passesFilters);
                    _listCount = tagConfig.ManualItemIds?.Count ?? 0;
                    _log.Debug($"  {matchedLocalItems.Count} of {_listCount} hand-picked items found");
                }
                else if (IsNextWatch(tagConfig))
                {
                    Func<BaseItem, bool>? _nwAllow = null;
                    if (tagConfig.MediaInfoFilters?.Count > 0 || tagConfig.MediaInfoConditions?.Count > 0)
                        _nwAllow = item => ItemMatchesMediaInfo(item, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache,
                            mediaInfoCache.TryGetValue(item.InternalId, out var _nwCi) ? _nwCi : (CachedMediaInfo?)null,
                            preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache);
                    if (_nwAllow != null) await PrefetchTmdbAsync(tagConfig, matchableItems, _nwAllow, cancellationToken).ConfigureAwait(false);
                    if (_preview != null)
                    {
                        // Preview: one user (picked in the dialog; else the first selected user).
                        var _pvUser = !string.IsNullOrEmpty(_preview.UserId) ? _preview.UserId : NextWatchUserIds(tagConfig).FirstOrDefault() ?? "";
                        if (string.IsNullOrEmpty(_pvUser)) return (false, "Pick a user to preview.");
                        var _pv = ComputeNextWatch(tagConfig, matchableItems, config, blacklist, _nwAllow, gs, new[] { _pvUser });
                        _tmdb?.ThrowIfFailed();
                        _pv.TryGetValue(_pvUser, out var _pvItems);
                        _preview.Complete(_pvItems ?? new List<BaseItem>(), gs.ListCount, null, gs.Warnings);
                        return (true, "");
                    }
                    _nextWatchPerUser = ComputeNextWatch(tagConfig, matchableItems, config, blacklist, _nwAllow, gs, NextWatchUserIds(tagConfig));
                    _tmdb?.ThrowIfFailed();
                    // The source's shared items (a tag or collection, when enabled): the titles picked
                    // for the most users — the same list the playlist art is drawn from.
                    matchedLocalItems = PlaylistArtItems(_nextWatchPerUser.Values);
                }
                else if (RecentTv.Is(tagConfig))
                {
                    var _recent = RecentTv.Entries(tagConfig, _libraryManager, _jsonSerializer);
                    matchedLocalItems = _recent.Select(e => e.Item).ToList();
                    if (_preview != null) foreach (var e in _recent) _preview.Recent[e.Item.InternalId] = e;
                    _listCount = matchedLocalItems.Count;
                    gs.RecentEntries = RecentTv.Describe(matchedLocalItems);
                }
                else if (tagConfig.SourceType == "MediaInfo")
                {
                    IList<BaseItem> _itemsToScan;
                    if (TagConfigTargetsEpisodes(tagConfig))
                    {
                        var _epQuery = new InternalItemsQuery { IncludeItemTypes = new[] { "Episode" }, Recursive = true, IsVirtualItem = false };
                        // Never a top-list copy's episodes (rule 2), as matchableItems.
                        _itemsToScan = _libraryManager.GetItemList(_epQuery).Where(TopListCollectionMirror.IsOriginal).ToList();
                    }
                    else
                    {
                        _itemsToScan = matchableItems;
                    }
                    _listCount = _itemsToScan.Count;
                    bool _stopsAtMax = PopularRuleDays(tagConfig) == null && effectiveLimit < NoLimit;
                    if (!_stopsAtMax)
                        await PrefetchTmdbAsync(tagConfig, _itemsToScan.Where(i => i.LocationType == LocationType.FileSystem && !blacklist.Contains(i.GetProviderId("Imdb") ?? "")),
                            i => ItemMatchesMediaInfo(i, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache, mediaInfoCache.TryGetValue(i.InternalId, out var pci) ? pci : (CachedMediaInfo?)null,
                                preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache), cancellationToken).ConfigureAwait(false);
                    foreach (var item in _itemsToScan)
                    {
                        if (item.LocationType != LocationType.FileSystem) continue;
                        var imdb = item.GetProviderId("Imdb");
                        if (!string.IsNullOrEmpty(imdb) && blacklist.Contains(imdb)) continue;
                        CachedMediaInfo? ci = mediaInfoCache.TryGetValue(item.InternalId, out var ciVal) ? ciVal : (CachedMediaInfo?)null;
                        if (ItemMatchesMediaInfo(item, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache, ci, preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache))
                        {
                            matchedLocalItems.Add(item);
                            if (_stopsAtMax && matchedLocalItems.Count >= effectiveLimit) break;
                        }
                    }
                    _tmdb?.ThrowIfFailed();
                    OrderByPopularity(tagConfig, matchedLocalItems, effectiveLimit);
                    if (RandomPick.Shapes(tagConfig))
                    {
                        var _rp = ApplyRandomPick(config, tagConfig, matchedLocalItems, !dryRun, TagConfigTargetsEpisodes(tagConfig));
                        matchedLocalItems.Clear();
                        matchedLocalItems.AddRange(_rp.Items);
                        _randomCounted = _rp.Counted;
                    }
                    if (_preview != null)
                    {
                        var _popDays = PopularRuleDays(tagConfig);
                        _preview.Complete(matchedLocalItems, _itemsToScan.Count,
                            _popDays.HasValue ? matchedLocalItems.ToDictionary(i => i.Id, i => ViewersOf(i, _popDays.Value)) : null);
                        return (true, "");
                    }
                    if (!dryRun)
                        RankWeekAgo(tagName, tagConfig, _itemsToScan.Where(i => i.LocationType == LocationType.FileSystem && !blacklist.Contains(i.GetProviderId("Imdb") ?? "")),
                            i => ItemMatchesMediaInfo(i, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache, mediaInfoCache.TryGetValue(i.InternalId, out var wci) ? wci : (CachedMediaInfo?)null,
                                preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache), effectiveLimit);
                    if (debug)
                    {
                        _log.Debug($"  Scanned {_itemsToScan.Count:N0} items in {groupTimer.ElapsedMilliseconds} ms  ·  {matchedLocalItems.Count} matched");
                        WriteMatchedItemsDebug(matchedLocalItems);
                    }
                    // Redirect matched items to the selected output level (tag and collection independently)
                    tagOutputItems = matchedLocalItems;
                    collectionOutputItems = matchedLocalItems;
                    {
                        bool scannedEpisodes = TagConfigTargetsEpisodes(tagConfig);
                        var (tEp, tSea, tSer) = EffectiveTagTargets(tagConfig);
                        var (cEp, cSea, cSer) = EffectiveCollectionTargets(tagConfig);

                        List<BaseItem> BuildOutputList(bool ep, bool sea, bool ser, bool anyNew)
                        {
                            if (!anyNew) return scannedEpisodes ? ResolveParentSeries(matchedLocalItems) : matchedLocalItems.ToList();
                            var list = new List<BaseItem>();
                            var seriesOnly = matchedLocalItems.Where(i => i.GetType().Name.Contains("Series")).ToList();
                            if (scannedEpisodes)
                            {
                                if (ep) list.AddRange(matchedLocalItems);
                                if (sea) list.AddRange(ResolveParentSeasons(matchedLocalItems));
                                if (ser) list.AddRange(ResolveParentSeries(matchedLocalItems));
                            }
                            else
                            {
                                var movies = matchedLocalItems.Where(i => !i.GetType().Name.Contains("Series")).ToList();
                                if (ser) list.AddRange(matchedLocalItems);
                                if (sea) { list.AddRange(ResolveChildSeasons(seriesOnly)); list.AddRange(movies); }
                                if (ep)  { list.AddRange(ResolveChildEpisodes(seriesOnly)); list.AddRange(movies); }
                            }
                            return list;
                        }

                        tagOutputItems        = BuildOutputList(tEp, tSea, tSer, tEp || tSea || tSer);
                        collectionOutputItems = BuildOutputList(cEp, cSea, cSer, cEp || cSea || cSer);
                    }
                }
                else if (tagConfig.SourceType == "AI")
                {
                    var recentlyWatchedContext = BuildRecentlyWatchedContext(tagConfig);
                    var fetchTimer = System.Diagnostics.Stopwatch.StartNew();
                    var aiItems = await fetcher.FetchAiList(
                        tagConfig.AiProvider,
                        tagConfig.AiPrompt,
                        config.OpenAiApiKey,
                        config.OpenAiModel,
                        config.GeminiApiKey,
                        config.GeminiModel,
                        config.ClaudeApiKey,
                        config.ClaudeModel,
                        config.OllamaBaseUrl,
                        config.OllamaModel,
                        config.AiConnections,
                        config.AiSystemPrompt,
                        recentlyWatchedContext,
                        AiAskCount(AiLimit(tagConfig), config),
                        cancellationToken);
                    fetchTimer.Stop();

                    _listCount = aiItems.Count;
                    if (aiItems.Count == 0) _emptySources.Add((string.IsNullOrWhiteSpace(tagConfig.AiProvider) ? "the AI" : AiConnection.Label(tagConfig.AiProvider)) + (fetcher.LastError != null ? $" ({fetcher.LastError})" : ""));
                    if (aiItems.Count == 0 && ListFetcher.IsFailure(fetcher.LastError)) _failedSources.Add(_emptySources[_emptySources.Count - 1]);
                    int _aiTitleMatched = 0, _aiBlacklisted = 0, _aiSeen = 0, _aiFiltered = 0;
                    // The filters are applied while the answer is read, so only titles that pass them
                    // fill the limit (as External's CountsTowardLimit; the same in the full sync).
                    bool _aiPasses(BaseItem item)
                    {
                        if (passesFilters == null || passesFilters(item)) return true;
                        _aiFiltered++;
                        return false;
                    }
                    if (passesFilters != null)
                        await PrefetchTmdbAsync(tagConfig, AiCandidates(aiItems, imdbLookup, blacklist), passesFilters, cancellationToken).ConfigureAwait(false);

                    foreach (var aiItem in aiItems)
                    {
                        // Asked for more than the limit (see AiAskCount): the first hits fill it.
                        if (effectiveLimit < NoLimit && TitleCount(matchedLocalItems) >= effectiveLimit) break;
                        _aiSeen++;
                        if (string.IsNullOrWhiteSpace(aiItem.title)) continue;
                        string _aiLabel = aiItem.year.HasValue ? $"{aiItem.title} ({aiItem.year})" : aiItem.title;

                        if (!string.IsNullOrEmpty(aiItem.imdb_id))
                        {
                            var imdbId = aiItem.imdb_id!.Trim();
                            if (blacklist.Contains(imdbId)) { _aiBlacklisted++; _log.Debug($"    Blacklisted: {_aiLabel} ({imdbId})"); continue; }
                            if (_preview == null && tagConfig.EnableTag && !tagConfig.OnlyCollection && CachesWholeList(tagConfig))
                                foreach (var t in outTags) TagCacheManager.Instance.AddToCache($"imdb_{imdbId}", t);
                            if (imdbLookup.TryGetValue(imdbId, out var localItems))
                            {
                                foreach (var localItem in localItems)
                                    if (!matchedLocalItems.Contains(localItem) && _aiPasses(localItem)) matchedLocalItems.Add(localItem);
                            }
                            else
                            {
                                // IMDB ID not found in library — fall back to title+year match
                                var titleMatches = FindByTitleAndYear(matchableItems, aiItem.title, aiItem.year);
                                if (titleMatches.Count > 0) { _aiTitleMatched++; _log.Debug($"    {imdbId} not in library — matched '{_aiLabel}' by title"); }
                                else { gs.MissingItems.Add($"{_aiLabel}  {imdbId}"); _preview?.Missing.Add(new PreviewMissingTitle(aiItem.title, aiItem.year, imdbId)); }
                                foreach (var localItem in titleMatches)
                                {
                                    var imdb = localItem.GetProviderId("Imdb");
                                    if (!string.IsNullOrEmpty(imdb) && blacklist.Contains(imdb)) continue;
                                    if (!matchedLocalItems.Contains(localItem) && _aiPasses(localItem)) matchedLocalItems.Add(localItem);
                                }
                            }
                        }
                        else
                        {
                            var titleMatches = FindByTitleAndYear(matchableItems, aiItem.title, aiItem.year);
                            if (titleMatches.Count > 0) _aiTitleMatched++;
                            else { gs.MissingItems.Add($"{_aiLabel}  (no IMDb id from AI)"); _preview?.Missing.Add(new PreviewMissingTitle(aiItem.title, aiItem.year, "")); }
                            foreach (var localItem in titleMatches)
                            {
                                var imdb = localItem.GetProviderId("Imdb");
                                if (!string.IsNullOrEmpty(imdb) && blacklist.Contains(imdb)) { _aiBlacklisted++; continue; }
                                if (!matchedLocalItems.Contains(localItem) && _aiPasses(localItem)) matchedLocalItems.Add(localItem);
                            }
                        }
                    }
                    missingRun?.Record(tagConfig, aiItems.Take(_aiSeen).Select(MissingTitles.FromAi),
                        i => string.IsNullOrEmpty(i.Imdb) || !blacklist.Contains(i.Imdb));
                    _log.Debug($"  AI ({AiConnection.Label(tagConfig.AiProvider)}) returned {_listCount} items in {fetchTimer.ElapsedMilliseconds} ms  ·  {matchedLocalItems.Count} matched ({_aiTitleMatched} by title only)  ·  {gs.MissingItems.Count} not in library  ·  {_aiBlacklisted} blacklisted"
                        + (passesFilters != null ? $"  ·  {_aiFiltered} left out by the filters" : ""));

                    if (_preview != null)
                        _preview.Note = $"Asked {(string.IsNullOrWhiteSpace(tagConfig.AiProvider) ? "the AI" : AiConnection.Label(tagConfig.AiProvider))} once; the result may differ next time.";
                    else if (tagConfig.AiRefreshIntervalDays > 0 && aiItems.Count > 0)
                    {
                        tagConfig.AiLastRunDate = DateTime.UtcNow;
                        Plugin.Instance!.SaveConfiguration();
                    }
                }
                // A TMDb Rating / Votes rule that could not be answered while the source was read
                // (filters on a list's or a local source's titles): the source is left as it is.
                _tmdb?.ThrowIfFailed();
            }
            catch (Exception ex)
            {
                gs.ErrorMessage = ex.Message;
                gs.ElapsedMs = groupTimer.ElapsedMilliseconds;
                WriteExceptionDebug(ex);
                WriteFetchLine(gs);
                WriteSingleRunFooter(gs, startTime, dryRun, logMissing);
                if (_preview == null) LastRunStatus = $"Failed: {ex.Message}";
                return (false, $"Error: {ex.Message}");
            }

            if (missingRun != null)
            {
                _log.Blank();
                _log.Info("» Missing titles");
                try
                {
                    await MissingTitles.SaveAsync(missingRun, config, _httpClient, _jsonSerializer, _log, cancellationToken).ConfigureAwait(false);
                    if (config.MissingExportToFile)
                    {
                        var folder = MissingTitlesExport.Write();
                        if (folder != null) _log.Debug($"  Missing titles written to {folder}");
                        else if (MissingTitlesExport.LastError != null) _log.Warn($"The missing titles could not be written to a file: {MissingTitlesExport.LastError}");
                    }
                }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex) { _log.Warn($"The missing titles could not be saved: {ex.Message}"); }
            }

            // Some of the group's URLs came back empty (and had no last good list to stand in), the
            // others gave titles: like the full sync, those are used and nothing the group has now is
            // removed (the empty URL's titles are not known).
            bool _keepExisting = _preview == null && _emptySources.Count > 0 && config.PreserveTagsOnEmptyResult && _listCount > 0;
            if (_preview == null && _emptySources.Count > 0 && config.PreserveTagsOnEmptyResult && !_keepExisting)
            {
                gs.ListCount = _listCount;
                (_failedSources.Count > 0 ? gs.Errors : gs.Warnings).Add((tagConfig.SourceType == "AI" ? "The AI returned 0 items" : $"{(_emptySources.Count == 1 ? "A list" : $"{_emptySources.Count} lists")} returned 0 items")
                    + $" ({string.Join(", ", _emptySources)}) — existing tags, collection, playlist and top-list were kept (\"Preserve tags and collections on empty result\" is on in Settings).");
                gs.ElapsedMs = groupTimer.ElapsedMilliseconds;
                WriteFetchLine(gs);
                WriteSingleRunFooter(gs, startTime, dryRun, logMissing);
                return (true, "The source returned 0 items — nothing was changed");
            }

            // MediaInfo post-filter for External lists. Local collections / playlists, Manual lists and
            // AI answers were already filtered while they were read (passesFilters).
            bool _filteredWhileRead = passesFilters != null
                && (tagConfig.SourceType == "LocalCollection" || tagConfig.SourceType == "LocalPlaylist" || tagConfig.SourceType == "Manual" || tagConfig.SourceType == "AI");
            if (tagConfig.SourceType != "MediaInfo" && !_filteredWhileRead && matchedLocalItems.Count > 0
                && (tagConfig.MediaInfoFilters?.Count > 0 || tagConfig.MediaInfoConditions?.Count > 0))
            {
                var beforeCount = matchedLocalItems.Count;
                bool _postFilter(BaseItem item)
                {
                    CachedMediaInfo? ci = mediaInfoCache.TryGetValue(item.InternalId, out var ciVal) ? ciVal : (CachedMediaInfo?)null;
                    return ItemMatchesMediaInfo(item, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache, ci, preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache);
                }
                await PrefetchTmdbAsync(tagConfig, matchedLocalItems, _postFilter, cancellationToken).ConfigureAwait(false);
                matchedLocalItems = matchedLocalItems.Where(_postFilter).ToList();
                _log.Debug($"  Filter conditions: {beforeCount} → {matchedLocalItems.Count} items");
            }
            // A TMDb Rating / Votes rule that could not be answered: the source is left as it is (as above).
            if (_tmdb?.Failure != null)
            {
                var _tmdbFail = new TmdbRatings.UnavailableException(_tmdb.Failure);
                gs.ErrorMessage = _tmdbFail.Message;
                gs.ElapsedMs = groupTimer.ElapsedMilliseconds;
                WriteFetchLine(gs);
                WriteSingleRunFooter(gs, startTime, dryRun, logMissing);
                if (_preview == null) LastRunStatus = $"Failed: {_tmdbFail.Message}";
                return (false, $"Error: {_tmdbFail.Message}");
            }

            // Pinned titles and Max (MediaInfo above): each URL / local source fills its own Max from
            // its titles that passed the blacklist and filters; the pinned titles come first and
            // are never dropped by them.
            if (tagConfig.SourceType != "MediaInfo" && RandomPick.Shapes(tagConfig))
            {
                var _passed = new HashSet<BaseItem>(matchedLocalItems);
                var _picked = new List<BaseItem>();
                foreach (var (src, items) in _perSrc.Count > 0 ? _perSrc : new List<(TagConfig, List<BaseItem>)> { (tagConfig, matchedLocalItems.ToList()) })
                {
                    var _rp = ApplyRandomPick(config, src, items.Where(_passed.Contains).ToList(), !dryRun);
                    foreach (var i in _rp.Items) if (!_picked.Contains(i)) _picked.Add(i);
                    _srcTitles[src] = _rp.Counted;
                }
                matchedLocalItems.Clear();
                matchedLocalItems.AddRange(_picked);
                _randomCounted = TitleCount(_picked);
            }

            // Preview of a list source: the matches in list order plus what is not in the library.
            if (_preview != null)
            {
                // Say why a list or the AI came back empty (a wrong key, an unreachable server …).
                foreach (var _empty in _emptySources)
                    gs.Warnings.Add(tagConfig.SourceType == "AI" ? $"The AI returned 0 items: {_empty}" : $"The list returned 0 items: {_empty}");
                _preview.Complete(matchedLocalItems, _listCount, null, gs.Warnings);
                return (true, "");
            }

            // Keep what the group has now (see _keepExisting): its tagged titles, its part of the top-list
            // and its collection members join the list, after it (top-list and ranked copies are not the
            // group's own titles). A tag another group in schedule also writes says nothing about which
            // titles are this group's: only the titles with a tag no one else writes count, and of a tag
            // shared only with plain Manual Lists the titles they do not have (_keptByTag). When none of
            // the group's tags tells (_ownUnknown), its playlist is left as it is, like the full sync does.
            bool _ownUnknown = false;
            if (_keepExisting)
            {
                var _keptTlFolder = Path.Combine(Plugin.Instance!.DataFolderPath, "toplists") + Path.DirectorySeparatorChar;
                bool Own(BaseItem i) => IsTaggableTopLevelItem(i) && !string.IsNullOrEmpty(i.Path)
                    && !i.Path.StartsWith(_keptTlFolder, StringComparison.OrdinalIgnoreCase) && !RankedCollections.IsRankedPath(i.Path);
                var _kept = new List<BaseItem>();
                if (tagConfig.EnableTag && !tagConfig.OnlyCollection)
                {
                    foreach (var t in outTags.Where(t => !_sharedTags.Contains(t)))
                    {
                        var othersHave = _keptByTag.TryGetValue(t, out var k) ? k : null;
                        _kept.AddRange(_libraryManager.GetItemList(new InternalItemsQuery { Tags = new[] { t }, IncludeItemTypes = new[] { "Movie", "Series" }, Recursive = true, IsVirtualItem = false })
                            .Where(i => othersHave == null || !othersHave.Contains(i.Id)));
                    }
                    _ownUnknown = outTags.All(t => _sharedTags.Contains(t));
                }
                if (SourceTopLists.IsOn(tagConfig))
                    _kept.AddRange(TopListMembers.LoadPart(tagName, GroupKey(tagConfig), _libraryManager, _jsonSerializer)
                        ?? (TopListMembers.GroupsOf(config, tagName).Count > 1 ? null : TopListMembers.Load(tagName, _libraryManager, _jsonSerializer))
                        ?? new List<BaseItem>());
                if (tagConfig.EnableCollection
                    && _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = cName, Recursive = true }).FirstOrDefault() is BaseItem _keptColl)
                    _kept.AddRange(_libraryManager.GetItemList(new InternalItemsQuery { CollectionIds = new[] { _keptColl.InternalId }, Recursive = true, IsVirtualItem = false }));
                // Random pick: the source's current pick stays as it is, no new pick on top of it (owner
                // 2026-11-17; else every period would add one more pick to the tag). Only its pinned
                // titles stay from the new list.
                if (RandomPick.On(tagConfig))
                {
                    var _pinnedIds = new HashSet<Guid>(PinnedFor(tagConfig).Select(i => i.Id));
                    matchedLocalItems.RemoveAll(i => !_pinnedIds.Contains(i.Id));
                    _randomCounted = null;
                    _srcTitles.Clear();   // the per-URL counts were for the new pick: not counted this time
                    _log.Info("  Random pick: the current pick is kept until all the source's lists return titles again");
                }
                // By id: the queries return other objects for the titles already in the list.
                var _inList = new HashSet<Guid>(matchedLocalItems.Select(i => i.Id));
                foreach (var i in _kept.Where(Own))
                    if (_inList.Add(i.Id)) matchedLocalItems.Add(i);
            }

            // For non-MediaInfo sources, apply output level selection (expand down from Series/Movie)
            if (tagConfig.SourceType != "MediaInfo")
            {
                var (tEp, tSea, tSer) = EffectiveTagTargets(tagConfig);
                var (cEp, cSea, cSer) = EffectiveCollectionTargets(tagConfig);

                List<BaseItem> BuildNonMiOutput(bool ep, bool sea, bool ser, bool any)
                {
                    if (!any) return matchedLocalItems.ToList();
                    var list = new List<BaseItem>();
                    var seriesOnly = matchedLocalItems.Where(i => i.GetType().Name.Contains("Series")).ToList();
                    var movies = matchedLocalItems.Where(i => !i.GetType().Name.Contains("Series")).ToList();
                    if (ser) list.AddRange(matchedLocalItems);
                    if (sea) { var s = ResolveChildSeasons(seriesOnly); list.AddRange(s); list.AddRange(movies); }
                    if (ep)  { var e = ResolveChildEpisodes(seriesOnly); list.AddRange(e); list.AddRange(movies); }
                    return list;
                }

                tagOutputItems        = BuildNonMiOutput(tEp, tSea, tSer, tEp || tSea || tSer);
                collectionOutputItems = BuildNonMiOutput(cEp, cSea, cSer, cEp || cSea || cSer);
            }

            if (!IsNextWatch(tagConfig)) gs.ListCount = _listCount;
            if ((string.IsNullOrEmpty(tagConfig.SourceType) || tagConfig.SourceType == "External" || tagConfig.SourceType == "AI") && _listCount == 0)
                (_failedSources.Count > 0 ? gs.Errors : gs.Warnings).Add(tagConfig.SourceType == "AI"
                    ? $"The AI returned 0 items{Why(_emptySources)} — the group's tags, collection and playlist are being cleared. Check the prompt and the API key in Settings."
                    : $"The list returned 0 items{Why(_emptySources)} — the group's tags, collection and playlist are being cleared. Check the list URL and the API key in Settings.");
            else
                // Some of the group's URLs came back empty, the others were used (same as the full sync).
                foreach (var _empty in _emptySources)
                    (_failedSources.Contains(_empty) ? gs.Errors : gs.Warnings).Add(_keepExisting
                        ? $"{_empty}: the list returned 0 items — the group's other lists were used and its current titles were kept (\"Preserve tags and collections on empty result\" is on)"
                        : $"{_empty}: the list returned 0 items — the group's other lists were used");
            {
                var _outIds = new HashSet<Guid>(tagOutputItems.Select(i => i.Id));
                foreach (var _id in collectionOutputItems.Select(i => i.Id)) _outIds.Add(_id);
                if (!IsNextWatch(tagConfig)) gs.MatchCount = tagConfig.SourceType == "MediaInfo" ? _outIds.Count : TitleCount(matchedLocalItems);
            }
            // Several URLs / local sources: each has its own Limit and count.
            if (_preview == null && !dryRun && !gs.BoxSetHse)
                RecordLastRun(groupEntries.Count > 1
                    ? groupEntries.Select(t => (t, _srcTitles.TryGetValue(t, out var n) ? n : -1))
                    : new[] { (tagConfig, _randomCounted ?? TitleCount(matchedLocalItems)) }, gs);
            if (gs.MissingItems.Count > 0 && debug)
            {
                _log.Debug($"  Not in library ({gs.MissingItems.Count}):");
                foreach (var _missing in gs.MissingItems) _log.Debug("    " + _missing);
            }
            gs.ElapsedMs = groupTimer.ElapsedMilliseconds;
            _log.Debug($"  Group done in {gs.ElapsedMs} ms");
            WriteFetchLine(gs);

            // Save rank file so top-list .strm files can be numbered in list order
            if (!dryRun)
            {
                WriteRankFile(tagName, matchedLocalItems
                    .Select(RankKey)
                    .Where(id => !string.IsNullOrEmpty(id))
                    .ToList());
                // Some URLs empty with "Preserve…" on: the group's saved titles stay too, as in the full sync.
                SaveTopListPart(config, tagConfig, tagName, matchedLocalItems, keepOld: _keepExisting);
            }

            // Apply tags (scoped to this entry's tag only)
            _log.Blank();
            _log.Info("» Applying tags");
            var phaseTimer = System.Diagnostics.Stopwatch.StartNew();
            // A tag row back in schedule loses [INACTIVE] before its titles get the tag (see the full sync).
            RestoreInactiveTitlesFirst(config, dryRun, cancellationToken, tagName);
            int tagsAdded = 0, tagsRemoved = 0;
            var _dbgTagAdded = debug ? new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase) : null;
            var _dbgTagRemoved = debug ? new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase) : null;
            var matchedIds = new HashSet<Guid>(tagOutputItems.Select(i => i.Id));
            var _isBoxSetHse = IsBoxSetHomeSectionEntry(tagConfig); // computed once, not per-item
            // A list source with filter conditions caches only the titles that passed them (see
            // HasFilterConditions) — before the tags are written, as the full run does.
            if (!dryRun && tagConfig.EnableTag && !tagConfig.OnlyCollection && !_isBoxSetHse && IsListSource(tagConfig) && !CachesWholeList(tagConfig))
                foreach (var _imdb in tagOutputItems.Select(i => i.GetProviderId("Imdb")).Where(id => !string.IsNullOrEmpty(id)))
                    foreach (var t in outTags) TagCacheManager.Instance.AddToCache($"imdb_{_imdb}", t);
            int updateCount = 0;
            // Which of outTags an item gains (shouldHave) or loses. A tag another group in schedule
            // also writes is only ever added (see _tagShared), or not taken off that group's titles
            // (_keptByTag).
            List<string> TagChanges(BaseItem it, bool shouldHave)
            {
                var existing = new HashSet<string>(it.Tags, StringComparer.OrdinalIgnoreCase);
                return outTags.Where(ot => existing.Contains(ot) != shouldHave && (shouldHave || (!_sharedTags.Contains(ot)
                    && !(_keptByTag.TryGetValue(ot, out var kept) && kept.Contains(it.Id))))).ToList();
            }
            void LogTagChanges(List<string> changes, bool added, string label)
            {
                var dbg = added ? _dbgTagAdded! : _dbgTagRemoved!;
                foreach (var ct in changes) { if (!dbg.ContainsKey(ct)) dbg[ct] = new List<string>(); dbg[ct].Add(label); }
            }
            void ApplyTagChanges(BaseItem it, List<string> changes, bool add)
            {
                foreach (var ct in changes) { if (add) it.AddTag(ct); else it.RemoveTag(ct); }
            }
            foreach (var item in allItems)
            {
                bool shouldHave = tagConfig.EnableTag && !tagConfig.OnlyCollection && !_isBoxSetHse && matchedIds.Contains(item.Id);
                var changes = TagChanges(item, shouldHave);
                if (changes.Count == 0) continue;
                if (debug)
                {
                    var _tagYr = item.ProductionYear.HasValue ? $" ({item.ProductionYear})" : "";
                    var _tagTp = item.GetType().Name.Contains("Series") ? "Series" : "Movie";
                    LogTagChanges(changes, shouldHave, $"{item.Name}{_tagYr}  [{_tagTp}]");
                }
                if (!dryRun)
                {
                    ApplyTagChanges(item, changes, shouldHave);
                    try { SaveTags(item); }
                    catch (Exception ex) { _log.Warn($"Could not save tags for '{item.Name}': {ex.Message}"); }
                    GentleMode.Wrote(cancellationToken);
                    if (++updateCount % 25 == 0) await Task.Yield();
                }
                if (shouldHave) tagsAdded += changes.Count; else tagsRemoved += changes.Count;
            }

            // Episode cleanup: remove stale tags from episodes; also tag matching episodes when episode-level targeting is active
            {
                var (tEpClean, _, _) = EffectiveTagTargets(tagConfig);
                bool targetsEpisodes = tagConfig.EnableTag && !tagConfig.OnlyCollection && !_isBoxSetHse && (tEpClean || RecentTv.Is(tagConfig)) &&
                    (tagConfig.SourceType != "MediaInfo" || TagConfigTargetsEpisodes(tagConfig));
                var matchedEpisodeIds = new HashSet<Guid>();
                var allEpisodeItemsMap = new Dictionary<Guid, BaseItem>();
                if (targetsEpisodes)
                {
                    if (tagConfig.SourceType == "MediaInfo" && TagConfigTargetsEpisodes(tagConfig))
                    {
                        foreach (var ep in _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Episode" }, Recursive = true, IsVirtualItem = false }))
                        {
                            if (ep.LocationType != LocationType.FileSystem) continue;
                            if (!TopListCollectionMirror.IsOriginal(ep)) continue;   // a copy's episode: never tagged (rule 2)
                            if (ItemMatchesMediaInfo(ep, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache, null, preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache))
                            {
                                matchedEpisodeIds.Add(ep.Id);
                                allEpisodeItemsMap.TryAdd(ep.Id, ep);
                            }
                        }
                    }
                    else
                    {
                        // Non-MediaInfo: episodes were already resolved into tagOutputItems
                        foreach (var ep in tagOutputItems.Where(i => i.GetType().Name.Contains("Episode")))
                        {
                            matchedEpisodeIds.Add(ep.Id);
                            allEpisodeItemsMap.TryAdd(ep.Id, ep);
                        }
                    }
                }
                foreach (var ot in outTags)
                    foreach (var ep in _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Episode" }, Tags = new[] { ot }, Recursive = true, IsVirtualItem = false }))
                        allEpisodeItemsMap.TryAdd(ep.Id, ep);
                foreach (var ep in allEpisodeItemsMap.Values)
                {
                    bool shouldHaveEp = tagConfig.EnableTag && !tagConfig.OnlyCollection && matchedEpisodeIds.Contains(ep.Id);
                    var changesEp = TagChanges(ep, shouldHaveEp);
                    if (changesEp.Count == 0) continue;
                    if (debug)
                    {
                        var _epYr = ep.ProductionYear.HasValue ? $" ({ep.ProductionYear})" : "";
                        LogTagChanges(changesEp, shouldHaveEp, $"{ep.Name}{_epYr}  [Episode]");
                    }
                    if (!dryRun)
                    {
                        ApplyTagChanges(ep, changesEp, shouldHaveEp);
                        try { SaveTags(ep); }
                        catch (Exception ex) { _log.Warn($"Could not save tags for episode '{ep.Name}': {ex.Message}"); }
                        GentleMode.Wrote(cancellationToken);
                        if (++updateCount % 25 == 0) await Task.Yield();
                    }
                    if (shouldHaveEp) tagsAdded += changesEp.Count; else tagsRemoved += changesEp.Count;
                }
            }

            // Season cleanup: remove stale tags from seasons; also tag matching seasons when season-level targeting is active
            {
                var (_, tSeaClean, _) = EffectiveTagTargets(tagConfig);
                bool targetsSeason = tagConfig.EnableTag && !tagConfig.OnlyCollection && !_isBoxSetHse &&
                    ((tagConfig.SourceType == "MediaInfo" && TagConfigTargetsSeason(tagConfig)) ||
                     (tagConfig.SourceType != "MediaInfo" && (tSeaClean || RecentTv.Is(tagConfig))));
                var matchedSeasonIds = new HashSet<Guid>();
                var allSeasonItemsMap = new Dictionary<Guid, BaseItem>();
                if (targetsSeason)
                {
                    if (tagConfig.SourceType == "MediaInfo")
                    {
                        var matchingEpisodes = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Episode" }, Recursive = true, IsVirtualItem = false })
                            .Where(ep => ep.LocationType == LocationType.FileSystem
                                      && TopListCollectionMirror.IsOriginal(ep)   // a copy's season: never tagged (rule 2)
                                      && ItemMatchesMediaInfo(ep, tagConfig, debug, seriesEpisodeCache, personCache, userDataCache, null, preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache))
                            .ToList();
                        foreach (var season in ResolveParentSeasons(matchingEpisodes))
                        {
                            matchedSeasonIds.Add(season.Id);
                            allSeasonItemsMap.TryAdd(season.Id, season);
                        }
                    }
                    else
                    {
                        // Non-MediaInfo: seasons were already resolved into tagOutputItems
                        foreach (var season in tagOutputItems.Where(i => i.GetType().Name.Contains("Season")))
                        {
                            matchedSeasonIds.Add(season.Id);
                            allSeasonItemsMap.TryAdd(season.Id, season);
                        }
                    }
                }
                foreach (var ot in outTags)
                    foreach (var s in _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Season" }, Tags = new[] { ot }, Recursive = true, IsVirtualItem = false }))
                        allSeasonItemsMap.TryAdd(s.Id, s);
                foreach (var season in allSeasonItemsMap.Values)
                {
                    bool shouldHaveSeason = tagConfig.EnableTag && !tagConfig.OnlyCollection && matchedSeasonIds.Contains(season.Id);
                    var changesSeason = TagChanges(season, shouldHaveSeason);
                    if (changesSeason.Count == 0) continue;
                    if (debug)
                    {
                        var _sYr = season.ProductionYear.HasValue ? $" ({season.ProductionYear})" : "";
                        LogTagChanges(changesSeason, shouldHaveSeason, $"{season.Name}{_sYr}  [Season]");
                    }
                    if (!dryRun)
                    {
                        ApplyTagChanges(season, changesSeason, shouldHaveSeason);
                        try { SaveTags(season); }
                        catch (Exception ex) { _log.Warn($"Could not save tags for season '{season.Name}': {ex.Message}"); }
                        GentleMode.Wrote(cancellationToken);
                        if (++updateCount % 25 == 0) await Task.Yield();
                    }
                    if (shouldHaveSeason) tagsAdded += changesSeason.Count; else tagsRemoved += changesSeason.Count;
                }
            }

            // Tags this plugin wrote earlier (history file) that no group uses any more — the old name
            // of a renamed tag, or a deleted group's tag. The full run removes these through the
            // history too; doing it here means Run Group cleans up a rename straight away.
            // Tags of other groups (active or not) are left to the full run.
            if (_preview == null && !_pickOnly)
            {
                var orphanTags = LoadFileHistory("homescreencompanion_history.txt")
                    .Where(t => !outTags.Contains(t, StringComparer.OrdinalIgnoreCase)
                        && !config.Tags.Any(c => !string.IsNullOrWhiteSpace(c.Tag) && (c.AllTags().Contains(t, StringComparer.OrdinalIgnoreCase)
                            || c.ActiveCollectionTags().Contains(t, StringComparer.OrdinalIgnoreCase) || c.ActivePlaylistTags().Contains(t, StringComparer.OrdinalIgnoreCase))))
                    .Distinct(StringComparer.OrdinalIgnoreCase)
                    .ToList();
                foreach (var orphan in orphanTags)
                {
                    // Drop it from the real-time cache first, or UpdateItem would re-add it.
                    if (!dryRun) TagCacheManager.Instance.RemoveTagFromAllEntries(orphan);
                    // BoxSets asked for separately: an old tag HSC put on a collection itself
                    // (ApplyTagToSourceBoxSet) must go too.
                    var orphanItems = _libraryManager.GetItemList(new InternalItemsQuery
                    {
                        Recursive = true,
                        IsVirtualItem = false,
                        Tags = new[] { orphan }
                    }).Concat(_libraryManager.GetItemList(new InternalItemsQuery
                    {
                        IncludeItemTypes = new[] { "BoxSet" },
                        Recursive = true,
                        Tags = new[] { orphan }
                    })).GroupBy(i => i.Id).Select(g => g.First()).ToList();
                    int orphanRemoved = 0;
                    foreach (var item in orphanItems)
                    {
                        if (debug)
                        {
                            var _tagYr = item.ProductionYear.HasValue ? $" ({item.ProductionYear})" : "";
                            string _itemLabel = $"{item.Name}{_tagYr}  [{item.GetType().Name}]";
                            if (!_dbgTagRemoved!.ContainsKey(orphan)) _dbgTagRemoved[orphan] = new List<string>();
                            _dbgTagRemoved[orphan].Add(_itemLabel);
                        }
                        if (!dryRun)
                        {
                            item.RemoveTag(orphan);
                            try { SaveTags(item); }
                            catch (Exception ex) { _log.Warn($"Could not save tags for '{item.Name}': {ex.Message}"); }
                            GentleMode.Wrote(cancellationToken);
                            if (++updateCount % 25 == 0) await Task.Yield();
                        }
                        orphanRemoved++;
                    }
                    if (orphanRemoved > 0)
                    {
                        tagsRemoved += orphanRemoved;
                        _log.Skip(dryRun
                            ? $"Old tag \"{orphan}\" would be removed from {orphanRemoved} item(s) (no group uses it any more)"
                            : $"Old tag \"{orphan}\" removed from {orphanRemoved} item(s) (no group uses it any more)");
                    }
                }
                if (orphanTags.Count > 0 && !dryRun)
                {
                    TagCacheManager.Instance.Save();
                    // Cleaned up once: drop them from the history so HSC leaves these tags alone from now on.
                    SaveFileHistory("homescreencompanion_history.txt", LoadFileHistory("homescreencompanion_history.txt")
                        .Where(t => !orphanTags.Contains(t, StringComparer.OrdinalIgnoreCase)).ToList());
                }
            }
            if (RecentTv.Is(tagConfig)) gs.DatesChanged = RecentTvDates.Sync(config, _libraryManager, _jsonSerializer, _log, dryRun, cancellationToken);

            WriteTagDiffDebug(_dbgTagAdded, _dbgTagRemoved);
            if (_tagShared && gs.EnableTag && !gs.BoxSetHse)
                _log.Skip($"Tag \"{tagName}\" is also used by another group in schedule — titles that left this source keep it until the next full sync");
            if (gs.EnableTag && !gs.BoxSetHse)
                _log.Info(tagsAdded == 0 && tagsRemoved == 0
                    ? $"    No tag changes needed  ·  {RunLog.Elapsed(phaseTimer.Elapsed)}"
                    : dryRun
                        ? $"    Would add {tagsAdded} and remove {tagsRemoved} tags"
                        : $"    +{tagsAdded} added, -{tagsRemoved} removed  ·  {RunLog.Elapsed(phaseTimer.Elapsed)}");
            else if (gs.BoxSetHse)
                _log.Skip("The tag is applied to the collection itself, not to its items (see results)");
            else
                _log.Skip("Tagging is not enabled for this group");
            if (!dryRun && !_pickOnly && tagConfig.EnableTag && !tagConfig.OnlyCollection && !_isBoxSetHse)
                ApplyTagArt(tagName, tagConfig, RecentTv.Is(tagConfig) ? PlaylistArtItems(new[] { matchedLocalItems }) : matchedLocalItems);

            // Apply collection (scoped to this entry's collection only)
            int collResult = 0;
            bool _collCreated = false;
            int _collItemsAdded = 0, _collItemsRemoved = 0;
            if (tagConfig.EnableCollection)
            {
                _log.Blank();
                _log.Info("» Collections");
                phaseTimer.Restart();
                if (dryRun) _log.Skip("Dry run — collections are not changed");
                else if (collectionOutputItems.Count == 0) _log.Skip($"Collection \"{cName}\" left unchanged — no items matched");
            }
            // Ranked collection (experimental): no longer wanted → its copies, folder and library go,
            // so the collection gets the real films back below.
            if (!dryRun && !RankedCollections.Wants(config, tagConfig))
                RankedCollections.Cleanup(new HashSet<string>(StringComparer.OrdinalIgnoreCase), RankedCollections.FolderName(tagConfig),
                    _libraryManager, _collectionManager, _userManager, _log);
            if (tagConfig.EnableCollection && collectionOutputItems.Count > 0 && !dryRun)
            {
                try
                {
                    var _extraVersions = ExtraVersionIds(collectionOutputItems);
                    var desiredIds = collectionOutputItems.Select(i => i.InternalId).Where(id => !_extraVersions.Contains(id)).ToHashSet();
                    var _notOwned = NotOwnedCollection(_libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = cName, Recursive = true }).FirstOrDefault(),
                        cName, RecordImportedCollections(config));
                    bool _ranked = false;
                    List<BaseItem>? _rankProbe = null;
                    if (RankedCollections.Wants(config, tagConfig) && _notOwned == null)
                    {
                        try
                        {
                            _log.Step($"Ranked collections — {cName}");
                            var _rankedIds = await RankedCollections.SyncAsync(tagConfig, cName, collectionOutputItems, _libraryManager, _providerManager,
                                _fileSystem, _userManager, _collectionManager, config, _log, cancellationToken);
                            if (_rankedIds != null)
                            {
                                desiredIds = _rankedIds.Value.Members.ToHashSet(); _rankProbe = _rankedIds.Value.ToProbe; _ranked = true;
                                // Before the members change: that queues a refresh of the collection, which
                                // would save the order it loaded over a later change.
                                RankedCollections.SetDisplayOrder(_libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = cName, Recursive = true }).FirstOrDefault(), _libraryManager);
                            }
                        }
                        catch (OperationCanceledException) { throw; }
                        catch (Exception ex) { _log.Warn($"Ranked collection '{cName}' failed, the real films are used: {ex.Message}"); }
                    }
                    var existingColl = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = cName, Recursive = true }).FirstOrDefault();
                    bool _collArtCheck = false;
                    if (_notOwned != null)
                    {
                        var (_nAdd, _nRemove, _nCount) = await SyncNotOwnedCollectionAsync(_notOwned, cName, desiredIds, false, cancellationToken);
                        collResult = _nAdd + _nRemove;
                        _collItemsAdded = _nAdd;
                        _collItemsRemoved = _nRemove;
                        if (debug) _log.Debug(collResult == 0 ? $"  {cName}  →  up to date ({_nCount} items)" : $"  {cName}  →  updated (+{_nAdd}, -{_nRemove})");
                    }
                    else if (existingColl == null)
                    {
                        var createdColl = await CreateCollectionGently(cName, desiredIds.ToList(), cancellationToken);
                        collResult = 1;
                        _collCreated = true;
                        _collItemsAdded = desiredIds.Count;
                        _log.Debug($"  {cName}  →  created ({desiredIds.Count} items)");
                        if (createdColl != null) ApplyCollectionSortName(createdColl, cName, tagConfig.CollectionSortName);
                        _collArtCheck = true;
                    }
                    else
                    {
                        // Top-list copies are managed by TopListCollectionMirror — never remove them here,
                        // except from a ranked collection: it holds only its own copies.
                        var currentMembers = _libraryManager.GetItemList(new InternalItemsQuery { CollectionIds = new[] { existingColl.InternalId }, Recursive = true, IsVirtualItem = false }).Where(i => _ranked || !TopListCollectionMirror.IsTopListItem(i)).Select(i => i.InternalId).ToHashSet();
                        var toAdd = desiredIds.Where(id => !currentMembers.Contains(id)).ToList();
                        var toRemove = currentMembers.Where(id => !desiredIds.Contains(id)).ToList();
                        if (toAdd.Count > 0) await AddToCollectionGently(existingColl.InternalId, toAdd, cancellationToken);
                        if (toRemove.Count > 0 && existingColl is BoxSet boxSet) await RemoveFromCollectionGently(boxSet, toRemove, cancellationToken);
                        ApplyCollectionSortName(existingColl, cName, tagConfig.CollectionSortName);
                        HealImportedMark(existingColl, cName, config);
                        collResult = toAdd.Count + toRemove.Count;
                        _collArtCheck = collResult > 0;
                        _collItemsAdded = toAdd.Count;
                        _collItemsRemoved = toRemove.Count;
                        if (debug)
                        {
                            _log.Debug(collResult == 0
                                ? $"  {cName}  →  up to date ({currentMembers.Count} items)"
                                : $"  {cName}  →  updated (+{toAdd.Count}, -{toRemove.Count})");
                            var _collMap = allItems.ToDictionary(i => i.InternalId, i => i.Name + (i.ProductionYear.HasValue ? $" ({i.ProductionYear})" : ""));
                            string CollLabel(long id) => _collMap.TryGetValue(id, out var _cn) ? _cn : id.ToString();
                            foreach (var id in toAdd) _log.Debug($"    + {CollLabel(id)}");
                            foreach (var id in toRemove) _log.Debug($"    - {CollLabel(id)}");
                        }
                    }
                    var _artColl = _notOwned != null ? null : _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = cName, Recursive = true }).FirstOrDefault();
                    if (_artColl != null)
                    {
                        // Same description handling as the full sync.
                        var _collDescs = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                        CollectCollectionMeta(tagConfig, cName, _collDescs);
                        if (_collDescs.Count > 0)
                            ApplyCollectionMeta(_artColl, cName, _collDescs, debug);
                        var _artItems = _ranked ? RankedArtItems(collectionOutputItems) : collectionOutputItems;
                        ApplyCollectionArt(_artColl, cName, tagConfig, _artItems);
                        if (_collArtCheck)
                            await ReapplyCollectionArtAsync(new List<(string, TagConfig, IList<BaseItem>)> { (cName, tagConfig, _artItems) }, cancellationToken);
                        if (_ranked) RankedCollections.SetDisplayOrder(_artColl, _libraryManager);
                    }
                    RankedCollections.Probe(_rankProbe, _providerManager, _fileSystem, cancellationToken);
                    gs.CollectionCreated = _collCreated;
                    gs.CollectionItemsAdded = _collItemsAdded;
                    gs.CollectionItemsRemoved = _collItemsRemoved;
                    _log.Info(_collCreated
                        ? $"    Collection \"{cName}\" created with {RunLog.Plural(_collItemsAdded, "item")}  ·  {RunLog.Elapsed(phaseTimer.Elapsed)}"
                        : collResult == 0
                            ? $"    Collection \"{cName}\" is up to date  ·  {RunLog.Elapsed(phaseTimer.Elapsed)}"
                            : $"    Collection \"{cName}\" updated (+{_collItemsAdded}, -{_collItemsRemoved})  ·  {RunLog.Elapsed(phaseTimer.Elapsed)}");
                }
                catch (Exception ex)
                {
                    _log.Error($"Collection \"{cName}\" could not be updated: {ex.Message}");
                    WriteExceptionDebug(ex);
                    gs.Warnings.Add($"Collection could not be updated: {ex.Message}");
                    gs.TagsAdded = tagsAdded; gs.TagsRemoved = tagsRemoved;
                    WriteSingleRunFooter(gs, startTime, dryRun, logMissing);
                    return (true, $"{matchedLocalItems.Count} matched, {tagsAdded}↑ {tagsRemoved}↓ tags — collection error: {ex.Message}");
                }
            }

            if (!dryRun && !RankedCollections.Wants(config, tagConfig))
                RankedCollections.RestoreDisplayOrders(config.Tags.Where(t => RankedCollections.Wants(config, t))
                    .Select(t => string.IsNullOrWhiteSpace(t.CollectionName) ? t.Tag.Trim() : t.CollectionName.Trim()), _libraryManager);

            // The Random pick task syncs the playlist too (owner 2026-11-17), so it shows the same pick
            // as the tag; home rows and top-lists are left to the syncs.
            if (tagConfig.EnablePlaylist)
            {
                _log.Blank();
                _log.Info("» Playlists");
                if (dryRun) _log.Skip("Dry run — playlists are not changed");
            }
            if (IsNextWatch(tagConfig))
            {
                // Each user's own picks; nothing is written for a user whose list could not be made.
                if (_nextWatchPerUser != null && _nextWatchPerUser.Count > 0)
                    await SyncPlaylistsForEntryAsync(tagConfig, new List<BaseItem>(), dryRun, gs, _nextWatchPerUser, cancellationToken);
                _nextWatchPerUser = null;
            }
            else if (_ownUnknown && tagConfig.EnablePlaylist)
            {
                // Which tagged titles are the group's is not known (see _ownUnknown): like the full sync,
                // the playlist is left as it is rather than lose the empty URL's titles.
                gs.Warnings.Add("Playlist left unchanged because the source failed or returned nothing");
                _log.Skip($"Playlist for '{gs.DisplayName}' left unchanged — source failed or returned nothing");
            }
            else
                await SyncPlaylistsForEntryAsync(tagConfig, collectionOutputItems, dryRun, gs, null, cancellationToken);

            if (!dryRun)
            {
                TagCacheManager.Instance.Save();
                // Add this tag to the history file so a future full run can clean it up
                // if the group is later deleted or disabled.
                if (outTags.Count > 0)
                {
                    var _hist = LoadFileHistory("homescreencompanion_history.txt");
                    var _newHist = outTags.Where(ot => !_hist.Any(t => string.Equals(t, ot, StringComparison.OrdinalIgnoreCase))).ToList();
                    if (_newHist.Count > 0)
                    {
                        _hist.AddRange(_newHist);
                        SaveFileHistory("homescreencompanion_history.txt", _hist);
                    }
                }
                // Same for the collection, so the full run removes it once the group is renamed or deleted.
                if (tagConfig.EnableCollection && !string.IsNullOrEmpty(cName))
                {
                    var _collHist = LoadFileHistory("homescreencompanion_collections.txt");
                    if (!_collHist.Any(c => string.Equals(c, cName, StringComparison.OrdinalIgnoreCase)))
                    {
                        _collHist.Add(cName);
                        SaveFileHistory("homescreencompanion_collections.txt", _collHist);
                    }
                }

                // Also after a Random pick: its playlist mappings and the card's last-run count.
                Plugin.Instance!.SaveConfiguration();
            }

            var _boxSetFound = ApplyTagToSourceBoxSet(tagConfig, tagName, dryRun, cancellationToken);

            // For BoxSet HSE groups, also tag the group's other flat entries (one per local source)
            // so the count matches the full-run behaviour.
            int _boxSetTaggedCount = _boxSetFound ? 1 : 0;
            if (_isBoxSetHse)
            {
                foreach (var sib in groupEntries.Where(t => t != tagConfig && IsBoxSetHomeSectionEntry(t)))
                    if (ApplyTagToSourceBoxSet(sib, tagName, dryRun, cancellationToken))
                        _boxSetTaggedCount++;
            }

            if (!_pickOnly) tagsRemoved += CleanupBoxSetTags(config, dryRun, cancellationToken);
            gs.BoxSetFound = _boxSetFound;
            gs.BoxSetTaggedCount = _boxSetTaggedCount;
            gs.TagsAdded = tagsAdded;
            gs.TagsRemoved = tagsRemoved;
            if (_isBoxSetHse && !_boxSetFound)
                gs.Warnings.Add($"Collection '{tagConfig.LocalSourceId}' was not found in the library");

            if (_pickOnly) { WriteSingleRunFooter(gs, startTime, dryRun, logMissing); return (true, ""); }
            // This group's top-list switched off: removed before its plain row comes back.
            if (!dryRun) SourceTopLists.RemoveQueued(config, _libraryManager, _userManager, _log, cancellationToken, tagName, tagConfig.Name);
            // Manage home sections for this entry
            // A source whose row is its top-list: ManageHomeSections removes a plain row it still
            // has (the top-list's own row is made below).
            bool _hsRows = tagConfig.EnableHomeSection;
            if (SourceTopLists.PlainRow(tagConfig))
            {
                _log.Blank();
                _log.Info("» Home sections");
                if (dryRun) _log.Skip("Dry run — home sections are not changed");
            }
            if (!dryRun && _hsRows)
                ManageHomeSections(config, cancellationToken, debug, new List<GroupRunStats> { gs }, tagName);
            else if (!dryRun)
                RemoveDeletedGroupLeftovers(config, cancellationToken);
            CleanupDisabledPlaylists(config, dryRun);
            SyncPlaylistTags(config, dryRun);
            // Only this group's own top-list (other lists are not fed by this tag).
            SyncTopListFolders(config, dryRun, tagName, cancellationToken);
            // Made with the group's Create as top-list: its rows too (the group has no other row).
            if (!dryRun && SourceTopLists.IsOn(tagConfig) && (config.TopLists ?? new List<TopListHomeSection>()).Any(t => t.FromSource && string.Equals(t.TagName, tagName, StringComparison.OrdinalIgnoreCase)))
            {
                _log.Blank();
                _log.Info("» Top-list");
                TopListSyncTask.SyncAll(_libraryManager, _userViewManager, _userManager, _jsonSerializer, _logger, cancellationToken, _log, tagName);
            }

            WriteSingleRunFooter(gs, startTime, dryRun, logMissing);

            List<string> parts;
            if (_isBoxSetHse)
            {
                parts = new List<string> { $"{_boxSetTaggedCount} collection{(_boxSetTaggedCount == 1 ? "" : "s")} tagged" };
            }
            else
            {
                parts = new List<string> { IsNextWatch(tagConfig) ? $"{gs.MatchCount} picks for {RunLog.Plural(gs.ListCount, "user")}" : $"{matchedLocalItems.Count} matched" };
                if (tagsAdded > 0 || tagsRemoved > 0) parts.Add($"{tagsAdded}↑ {tagsRemoved}↓ tags");
            }
            if (collResult > 0) parts.Add("collection updated");
            if (dryRun) parts.Add("(dry run)");
            var summary = string.Join(", ", parts);
            return (true, summary);
        }

        // A single-group run outside the group's schedule: nothing is fetched, and the group ends up
        // as a full run leaves it — its tag off the titles, its collection removed (unless imported),
        // its playlists removed and its home row marked inactive. A tag or collection that another
        // group in schedule also uses is left alone.
        private (bool Success, string Message) OffScheduleSingleRun(PluginConfiguration config, TagConfig tagConfig, GroupRunStats gs,
            DateTime startTime, bool dryRun, bool logMissing, bool debug, CancellationToken cancellationToken)
        {
            // Switched off (Active unticked) ends up the same as out of schedule, as in a full run.
            string why = tagConfig.Active ? "not in schedule" : "switched off";
            string tagName = tagConfig.Tag.Trim();
            string cName = string.IsNullOrWhiteSpace(tagConfig.CollectionName) ? tagName : tagConfig.CollectionName.Trim();
            var others = config.Tags.Where(t => t.Active && IsScheduleActive(t.ActiveIntervals)
                && !string.Equals(GroupKey(t), GroupKey(tagConfig), StringComparison.OrdinalIgnoreCase)).ToList();

            gs.Skipped = true;
            gs.SkipReason = why;
            _log.Blank();
            _log.Info("» Fetching sources");
            WriteFetchLine(gs);

            _log.Blank();
            _log.Info("» Applying tags");
            int tagsRemoved = 0;
            bool anyRemovable = false;
            // The Tag and each extra tag on their own: one another group in schedule uses is kept.
            foreach (var offTag in tagConfig.AllTags())
            {
                if (others.Any(t => t.AllTags().Contains(offTag, StringComparer.OrdinalIgnoreCase)))
                {
                    _log.Skip($"Tag \"{offTag}\" kept — another group in schedule uses it");
                    continue;
                }
                anyRemovable = true;
                if (!dryRun) { TagCacheManager.Instance.RemoveTagFromAllEntries(offTag); TagCacheManager.Instance.Save(); }
                foreach (var item in _libraryManager.GetItemList(new InternalItemsQuery
                {
                    IncludeItemTypes = new[] { "Movie", "Series", "Season", "Episode" },
                    Tags = new[] { offTag },
                    Recursive = true
                }))
                {
                    if (debug) _log.Debug($"    - {item.Name}{(item.ProductionYear.HasValue ? $" ({item.ProductionYear})" : "")}  [{item.GetType().Name}]");
                    if (!dryRun)
                    {
                        item.RemoveTag(offTag);
                        try { SaveTags(item); }
                        catch (Exception ex) { _log.Warn($"Could not save tags for '{item.Name}': {ex.Message}"); }
                        GentleMode.Wrote(cancellationToken);
                    }
                    tagsRemoved++;
                }
            }
            if (anyRemovable)
                _log.Info(tagsRemoved == 0 ? "    No tag changes needed"
                    : dryRun ? $"    Would remove {tagsRemoved} tags" : $"    -{tagsRemoved} removed ({why})");
            if (RecentTv.Is(tagConfig)) gs.DatesChanged = RecentTvDates.Sync(config, _libraryManager, _jsonSerializer, _log, dryRun, cancellationToken);
            // A collection that carried the tag itself (home row of collections) loses it too.
            tagsRemoved += CleanupBoxSetTags(config, dryRun, cancellationToken);
            gs.TagsRemoved = tagsRemoved;

            if (tagConfig.EnableCollection)
            {
                _log.Blank();
                _log.Info("» Collections");
                var coll = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = cName, Recursive = true }).FirstOrDefault();
                if (coll == null || TagAnchor.IsAnchor(coll, _jsonSerializer)) _log.Skip($"Collection \"{cName}\" does not exist");
                else if (RecordImportedCollections(config).Contains(cName) && !CollectionOwnership.IsCreated(coll, _libraryManager))
                    _log.Skip($"Collection \"{cName}\" kept (imported collection; HSC no longer changes it while the group is {why})");
                else if (others.Any(t => t.EnableCollection && string.Equals(
                    string.IsNullOrWhiteSpace(t.CollectionName) ? t.Tag?.Trim() : t.CollectionName.Trim(), cName, StringComparison.OrdinalIgnoreCase)))
                    _log.Skip($"Collection \"{cName}\" kept — another group in schedule uses it");
                else if (NotOwnedCollection(coll, cName, RecordImportedCollections(config)) is BoxSet _release)
                {
                    int _out = ReleaseNotOwnedCollection(_release, dryRun);
                    _log.Skip($"Collection \"{cName}\" kept (not made by HSC); {RunLog.Plural(_out, "title")} HSC added {(dryRun ? "would be " : "")}taken out ({why})");
                }
                else if (dryRun) _log.Skip($"Collection \"{cName}\" would be removed ({why})");
                else
                {
                    try
                    {
                        _libraryManager.DeleteItem(coll, new DeleteOptions { DeleteFileLocation = false });
                        _log.Skip($"Collection \"{cName}\" removed ({why})");
                    }
                    catch (Exception ex) { _log.Warn($"Collection \"{cName}\" could not be removed: {ex.Message}"); }
                }
            }

            if (tagConfig.EnablePlaylist || (tagConfig.PlaylistMappings?.Count ?? 0) > 0)
            {
                _log.Blank();
                _log.Info("» Playlists");
            }
            CleanupDisabledPlaylists(config, dryRun);
            SyncPlaylistTags(config, dryRun);

            // A top-list built from the tag loses this group's titles, as the tag does.
            if (!dryRun && TopListMembers.Wanted(config, tagName))
            {
                _log.Blank();
                _log.Info("» Top-list");
                SaveTopListPart(config, tagConfig, tagName, new List<BaseItem>());
                SyncTopListFolders(config, false, tagName, cancellationToken);
            }

            if (tagConfig.EnableHomeSection)
            {
                _log.Blank();
                _log.Info("» Home sections");
                if (dryRun) _log.Skip("Dry run — home sections are not changed");
                else ManageHomeSections(config, cancellationToken, debug, new List<GroupRunStats> { gs }, tagName);
            }
            else if (!dryRun)
                RemoveDeletedGroupLeftovers(config, cancellationToken);

            gs.ElapsedMs = (long)(DateTime.Now - startTime).TotalMilliseconds;
            WriteSingleRunFooter(gs, startTime, dryRun, logMissing);
            if (_preview == null) LastRunStatus = $"Skipped ({DateTime.Now:HH:mm})";
            var whyCap = char.ToUpper(why[0]) + why.Substring(1);
            return (true, tagsRemoved > 0 ? $"{whyCap} — {tagsRemoved}↓ tags" : $"{whyCap} — skipped");
        }

        // Identifies the UI group a flat TagConfig belongs to. The config page stores one flat entry
        // per URL / local source with the same Name + Tag, so several entries can share one key.
        // An External source without a URL, or a local collection / playlist source without one picked.
        // A MediaInfo source without a single rule would match (and tag) the whole library: it is
        // skipped like a source without a URL until it has rules.
        internal static bool HasNoSourceYet(TagConfig t) =>
            (string.IsNullOrEmpty(t.SourceType) || t.SourceType == "External") ? string.IsNullOrWhiteSpace(t.Url)
            : t.SourceType == "MediaInfo" ? !HasFilterConditions(t)
            : (t.SourceType == "LocalCollection" || t.SourceType == "LocalPlaylist") && string.IsNullOrWhiteSpace(t.LocalSourceId);

        private static string NoSourceYetReason(TagConfig t) =>
            (string.IsNullOrEmpty(t.SourceType) || t.SourceType == "External") ? "no URL yet"
            : t.SourceType == "MediaInfo" ? "no filter rules yet"
            : t.SourceType == "LocalPlaylist" ? "no playlist picked yet" : "no collection picked yet";

        internal static string GroupKey(TagConfig t) => GroupIssues.Key(t.Name, t.Tag);

        /// <summary>
        /// The source a run is asked for: by its GroupKey (name, unit separator, tag: what the page and
        /// the timers send), so a source whose name is another source's tag is never taken for it.
        /// A plain name (an older page): a source with that name, else a source without a name with
        /// that tag. Spaces around the name or tag do not count (the page saves the name as typed).
        /// </summary>
        internal static TagConfig? FindEntry(IEnumerable<TagConfig>? tags, string? entry)
        {
            if (tags == null || string.IsNullOrWhiteSpace(entry)) return null;
            if (entry!.IndexOf('\x1F') >= 0)
                return tags.FirstOrDefault(t => string.Equals(GroupKey(t), entry, StringComparison.OrdinalIgnoreCase));
            var e = entry.Trim();
            return tags.FirstOrDefault(t => string.Equals((t.Name ?? "").Trim(), e, StringComparison.OrdinalIgnoreCase))
                ?? tags.FirstOrDefault(t => string.IsNullOrWhiteSpace(t.Name) && string.Equals((t.Tag ?? "").Trim(), e, StringComparison.OrdinalIgnoreCase));
        }

        /// <summary>What a run's entry (a GroupKey or a name) is called in logs and messages: its name, else its tag.</summary>
        internal static string EntryLabel(string? entry)
        {
            var e = entry ?? "";
            int sep = e.IndexOf('\x1F');
            if (sep < 0) return e.Trim();
            var name = e.Substring(0, sep).Trim();
            return name.Length > 0 ? name : e.Substring(sep + 1).Trim();
        }

        /// The source's name for the live step under "Last run": "Name [tag]" only when the tag
        /// differs from the name, so a source whose tag is its name is not named twice.
        private static string StepName(string? name, string tag)
        {
            var n = (name ?? "").Trim();
            if (n.Length == 0) return tag;
            return string.Equals(n, tag, StringComparison.OrdinalIgnoreCase) ? n : $"{n} [{tag}]";
        }

        // Fallback id a home row is found by when its real section id is not known.
        private static string SectionMarker(TagConfig tc) =>
            "hsc__" + string.Concat((tc.Tag ?? tc.Name ?? "").Take(40)
                .Select(c => char.IsLetterOrDigit(c) || c == '-' || c == '_' ? c : '_'));

        private static readonly object _deletedGroupsLock = new object();
        private static string DeletedGroupsFile => Path.Combine(Plugin.Instance!.DataFolderPath, "deleted_groups.xml");

        private static DeletedGroupCleanup LoadDeletedGroups()
        {
            try
            {
                if (File.Exists(DeletedGroupsFile))
                    return Plugin.XmlSerializer.DeserializeFromFile(typeof(DeletedGroupCleanup), DeletedGroupsFile) as DeletedGroupCleanup ?? new DeletedGroupCleanup();
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return new DeletedGroupCleanup();
        }

        private static void SaveDeletedGroups(DeletedGroupCleanup c)
        {
            try
            {
                if (c.HomeRows.Count == 0 && c.Playlists.Count == 0) { if (File.Exists(DeletedGroupsFile)) File.Delete(DeletedGroupsFile); return; }
                Directory.CreateDirectory(Path.GetDirectoryName(DeletedGroupsFile)!);
                Plugin.XmlSerializer.SerializeToFile(c, DeletedGroupsFile);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        // tag_ranks/<tag>.json (WriteRankFile); SyncTopListFolders reads it by the top-list's folder name, the same name.
        private static string RankFilePath(string tagName)
            => Path.Combine(Plugin.Instance!.DataFolderPath, "tag_ranks", SanitizeTopListFolderName(tagName) + ".json");

        // Another group in schedule (not this one) writes the same tag (default: tc's Tag), as its
        // Tag or as one of its extra tags.
        private static bool TagUsedElsewhereInSchedule(PluginConfiguration config, TagConfig tc, string? tagName = null)
            => OtherTagWritersInSchedule(config, tc, tagName).Any();

        // The other groups in schedule (not tc's) that write tag (default: tc's Tag), as their Tag
        // or as one of their extra tags. Shared by TagUsedElsewhereInSchedule and SharedManualTitles
        // so the two always agree on who else writes a tag.
        private static IEnumerable<TagConfig> OtherTagWritersInSchedule(PluginConfiguration config, TagConfig tc, string? tagName = null)
        {
            var tag = (tagName ?? tc.Tag ?? "").Trim();
            if (tag.Length == 0) return Enumerable.Empty<TagConfig>();
            return (config.Tags ?? new List<TagConfig>()).Where(t => t.Active && t.EnableTag && !t.OnlyCollection
                && IsScheduleActive(t.ActiveIntervals, RunGate.ScheduleNow)
                && !string.Equals(GroupKey(t), GroupKey(tc), StringComparison.OrdinalIgnoreCase)
                && t.AllTags().Contains(tag, StringComparer.OrdinalIgnoreCase));
        }

        // Called when the settings page saves. A deleted group leaves nothing in the config, so
        // what it left behind is written down here for the next full run: its tag and collection
        // go into their history files (the run then takes the tag off its titles and removes the
        // collection, also when no run had recorded them), and its home rows and playlists are
        // queued for removal. Its rank file goes now. A renamed group keeps its tracked rows and
        // playlists, so only what no remaining group tracks is queued; a tag or collection name
        // another group still uses is left alone.
        internal static void RecordDeletedGroups(PluginConfiguration? oldConfig, PluginConfiguration? newConfig)
        {
            if (oldConfig?.Tags == null || newConfig?.Tags == null || Plugin.Instance == null) return;
            try
            {
                var newKeys = new HashSet<string>(newConfig.Tags.Select(GroupKey), StringComparer.OrdinalIgnoreCase);
                var deleted = oldConfig.Tags.Where(t => !newKeys.Contains(GroupKey(t))).ToList();
                if (deleted.Count == 0) return;
                RotatingRow.Forget(deleted);

                var newTags = new HashSet<string>(newConfig.Tags.Where(t => !string.IsNullOrWhiteSpace(t.Tag)).SelectMany(t => t.AllTags()), StringComparer.OrdinalIgnoreCase);
                var newCollections = new HashSet<string>(newConfig.Tags.Where(t => t.EnableCollection).Select(CollectionNameOf), StringComparer.OrdinalIgnoreCase);
                var stillTracked = new HashSet<string>(newConfig.Tags
                    .SelectMany(t => t.HomeSectionTracked ?? new List<HomeSectionTracking>())
                    .Select(r => r.UserId + "\x1F" + r.SectionId), StringComparer.OrdinalIgnoreCase);
                var stillMapped = new HashSet<string>(newConfig.Tags
                    .SelectMany(t => t.PlaylistMappings ?? new List<PlaylistMapping>())
                    .Select(m => m.PlaylistId), StringComparer.OrdinalIgnoreCase);

                lock (_deletedGroupsLock)
                {
                    var tagHist = LoadFileHistory("homescreencompanion_history.txt");
                    var collHist = LoadFileHistory("homescreencompanion_collections.txt");
                    var queue = LoadDeletedGroups();
                    bool tagHistChanged = false, collHistChanged = false, queueChanged = false;
                    foreach (var t in deleted)
                    {
                        var tag = (t.Tag ?? "").Trim();
                        var groupName = !string.IsNullOrWhiteSpace(t.Name) ? $"{t.Name} [{tag}]" : tag;

                        // Its extra tags go the same way as its Tag.
                        foreach (var gone in t.AllTags())
                            if (t.EnableTag && !newTags.Contains(gone)
                                && !tagHist.Any(h => string.Equals(h, gone, StringComparison.OrdinalIgnoreCase)))
                            {
                                tagHist.Add(gone);
                                tagHistChanged = true;
                            }
                        if (tag.Length > 0 && !newTags.Contains(tag))
                            try { var rf = RankFilePath(tag); if (File.Exists(rf)) File.Delete(rf); } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }

                        var coll = CollectionNameOf(t);
                        if (t.EnableCollection && coll.Length > 0 && !newCollections.Contains(coll)
                            && !collHist.Any(h => string.Equals(h, coll, StringComparison.OrdinalIgnoreCase)))
                        {
                            collHist.Add(coll);
                            collHistChanged = true;
                        }

                        foreach (var r in t.HomeSectionTracked ?? new List<HomeSectionTracking>())
                        {
                            if (string.IsNullOrEmpty(r.UserId) || string.IsNullOrEmpty(r.SectionId)) continue;
                            if (stillTracked.Contains(r.UserId + "\x1F" + r.SectionId)) continue;
                            if (queue.HomeRows.Any(x => string.Equals(x.UserId, r.UserId, StringComparison.OrdinalIgnoreCase) && x.SectionId == r.SectionId)) continue;
                            queue.HomeRows.Add(new RemovedHomeRow
                            {
                                GroupName = groupName,
                                UserId = r.UserId,
                                SectionId = r.SectionId,
                                SectionMarker = SectionMarker(t),
                                // A rotating row goes by its id only: a row of the user's own can have its title.
                                HomeSectionSettings = RotatingRow.Is(t) ? "{}" : t.HomeSectionSettings ?? "{}",
                                DefaultTitle = RotatingRow.Is(t) ? "" : DefaultRowTitle(t),
                                // What the row shows (found by that when its id is gone); a rotating row: by its id only.
                                SectionType = RotatingRow.Is(t) ? "" : (SourceTopLists.Json != null ? SectionTypeOf(t, SourceTopLists.Json) : DefaultSectionType(t)),
                                Tag = RotatingRow.Is(t) ? "" : (t.Tag ?? "").Trim(),
                                CollectionName = RotatingRow.Is(t) || !t.EnableCollection ? "" : t.CollectionName ?? "",
                                HomeSectionLibraryId = RotatingRow.Is(t) ? "" : t.HomeSectionLibraryId ?? "",
                                PlaylistId = RotatingRow.Is(t) ? "" : (t.PlaylistMappings ?? new List<PlaylistMapping>())
                                    .FirstOrDefault(m => string.Equals(m.UserId, r.UserId, StringComparison.OrdinalIgnoreCase))?.PlaylistId ?? ""
                            });
                            queueChanged = true;
                        }

                        foreach (var m in t.PlaylistMappings ?? new List<PlaylistMapping>())
                        {
                            if (string.IsNullOrEmpty(m.PlaylistId) || stillMapped.Contains(m.PlaylistId)) continue;
                            if (queue.Playlists.Any(x => string.Equals(x.PlaylistId, m.PlaylistId, StringComparison.OrdinalIgnoreCase))) continue;
                            queue.Playlists.Add(new RemovedPlaylist { GroupName = groupName, UserId = m.UserId, PlaylistId = m.PlaylistId });
                            queueChanged = true;
                        }
                    }
                    if (tagHistChanged) SaveFileHistory("homescreencompanion_history.txt", tagHist);
                    if (collHistChanged) SaveFileHistory("homescreencompanion_collections.txt", collHist);
                    if (queueChanged) SaveDeletedGroups(queue);
                }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        private static string CollectionNameOf(TagConfig t) =>
            (string.IsNullOrWhiteSpace(t.CollectionName) ? (t.Tag ?? "") : t.CollectionName).Trim();

        // Full run: removes the home rows and playlists of deleted groups (see RecordDeletedGroups).
        // Returns the number of groups whose home rows were removed. A row or playlist that a source
        // tracks again (deleted, then brought back by a restored backup) is that source's: it only
        // leaves the queue. Tracked by the run's settings or by those saved while it ran.
        private int _deletedGroupRowsRemoved;

        private int RemoveDeletedGroupLeftovers(PluginConfiguration config, CancellationToken cancellationToken)
        {
            DeletedGroupCleanup queue;
            lock (_deletedGroupsLock) queue = LoadDeletedGroups();
            if (queue.HomeRows.Count == 0 && queue.Playlists.Count == 0) return 0;

            var current = new[] { config, Plugin.Instance?.Configuration }.SelectMany(c => c?.Tags?.ToList() ?? new List<TagConfig>()).ToList();
            var trackedRows = new HashSet<string>(current.SelectMany(t => t.HomeSectionTracked?.ToList() ?? new List<HomeSectionTracking>())
                .Select(r => HomeSectionSyncTask.NormId(r.UserId) + "|" + r.SectionId), StringComparer.OrdinalIgnoreCase);
            var trackedPlaylists = new HashSet<string>(current.SelectMany(t => t.PlaylistMappings?.ToList() ?? new List<PlaylistMapping>())
                .Select(m => HomeSectionSyncTask.NormId(m.PlaylistId)), StringComparer.OrdinalIgnoreCase);

            var failedRows = new List<RemovedHomeRow>();
            var failedPlaylists = new List<RemovedPlaylist>();
            int groupsWithRows = 0;
            foreach (var byGroup in queue.HomeRows.Where(r => !trackedRows.Contains(HomeSectionSyncTask.NormId(r.UserId) + "|" + r.SectionId)).GroupBy(r => r.GroupName))
            {
                int n = 0;
                foreach (var r in byGroup)
                {
                    long uid;
                    // A user deleted since: nothing left to remove.
                    try { uid = _userManager.GetInternalId(r.UserId); }
                    catch { continue; }
                    try
                    {
                        if (DeleteSectionForUser(uid, r.UserId, r.SectionId, r.SectionMarker, r.HomeSectionSettings, cancellationToken, r.DefaultTitle,
                                SourceRowShows(_libraryManager, r.SectionType, r.Tag, r.CollectionName, r.HomeSectionLibraryId, r.PlaylistId), r.SectionType)) n++;
                    }
                    catch (Exception ex)
                    {
                        _log.Warn($"{byGroup.Key}: home section could not be removed: {ex.Message}");
                        failedRows.Add(r);
                    }
                }
                if (n > 0)
                {
                    groupsWithRows++;
                    _log.Skip($"{byGroup.Key}: home section removed for {RunLog.Plural(n, "user")} (group was deleted)");
                }
            }

            foreach (var byGroup in queue.Playlists.Where(p => !trackedPlaylists.Contains(HomeSectionSyncTask.NormId(p.PlaylistId))).GroupBy(p => p.GroupName))
            {
                int n = 0;
                foreach (var p in byGroup)
                {
                    if (!Guid.TryParse(p.PlaylistId, out var guid)) continue;
                    var pl = ItemLookup.ByGuid(_libraryManager, guid);
                    if (pl == null) continue; // already gone
                    try { DeletePlaylist(pl); n++; }
                    catch (Exception ex)
                    {
                        _log.Warn($"Playlist '{pl.Name}' could not be removed: {ex.Message}");
                        failedPlaylists.Add(p);
                    }
                }
                if (n > 0)
                    _log.Skip($"{byGroup.Key}: playlist removed for {RunLog.Plural(n, "user")} (group was deleted)");
            }

            lock (_deletedGroupsLock)
            {
                // Anything queued while this ran stays for the next run.
                var now = LoadDeletedGroups();
                now.HomeRows.RemoveAll(x => queue.HomeRows.Any(r => r.UserId == x.UserId && r.SectionId == x.SectionId)
                    && !failedRows.Any(f => f.UserId == x.UserId && f.SectionId == x.SectionId));
                now.Playlists.RemoveAll(x => queue.Playlists.Any(p => p.PlaylistId == x.PlaylistId)
                    && !failedPlaylists.Any(f => f.PlaylistId == x.PlaylistId));
                SaveDeletedGroups(now);
            }
            return groupsWithRows;
        }

        // Rank file entry: the IMDb id, or the item's own id for items without one (shows from
        // local sources often have none). Readers that only know IMDb ids skip the others.
        internal static string RankKey(BaseItem item)
        {
            var imdb = item.GetProviderId("Imdb");
            return !string.IsNullOrEmpty(imdb) ? imdb : item.Id.ToString("N");
        }

        // ── "Popular on this server" rule (criterion Popular:<days>:<op>:<viewers>) ───────────
        // Viewers = different users who watched a title in the last <days> days (0 = all time);
        // anyone who watched an episode counts for the show. Counted once per run per window
        // (PopularityCounter reads each user's watch data once).
        private PopularityCounter? _popularity;
        private List<BaseItem> _popularityScope = new List<BaseItem>();
        private readonly Dictionary<(int Days, int Ago), Dictionary<Guid, int>> _viewersByDays = new Dictionary<(int Days, int Ago), Dictionary<Guid, int>>();
        // Rank movement: while > 0, the Popular rule is worked out as if today were that many days
        // earlier. The week-ago ranking of each Popular source, by tag, is saved with the rank file.
        private int _popularityAgo;
        private readonly Dictionary<string, List<string>> _weekAgoByTag = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);

        // "Ignore titles only marked as watched" (Settings): the real plays in Emby's activity log,
        // read once per run when a source has a Last Played or Popular rule or asks the AI with the
        // user's recently watched titles. Null when off or not needed.
        private PlaybackHistory? _playHistory;

        private void StartPlaybackHistory(PluginConfiguration config, IEnumerable<TagConfig> sources)
        {
            _playHistory = null;
            if (!config.IgnoreMarkedAsWatched) return;
            int days = 0;
            foreach (var t in sources)
            {
                if (t.SourceType == "AI" && t.AiIncludeRecentlyWatched) days = Math.Max(days, 365);
                foreach (var c in GetAllCriteria(t))
                {
                    var p = c.TrimStart('!').Split(':');
                    if (p.Length == 4 && p[0] == "LastPlayed" && double.TryParse(p[3], System.Globalization.NumberStyles.Any, System.Globalization.CultureInfo.InvariantCulture, out var n))
                        days = Math.Max(days, (int)Math.Ceiling(n) + 1);
                    // A Popular window, plus the week back that rank movement looks at.
                    if (p.Length == 4 && p[0] == "Popular" && int.TryParse(p[1], out var d) && d > 0)
                        days = Math.Max(days, d + 8);
                }
            }
            if (days == 0) return;
            try
            {
                _playHistory = PlaybackHistory.Load(_activityManager, days);
                _log.Debug($"Real plays (activity log, last {days} days): {_playHistory.Plays} user/title pairs — titles only marked as watched are not counted as recently played");
            }
            catch (Exception ex)
            {
                _log.Warn($"The activity log could not be read, so titles marked as watched count as played: {ex.Message}");
            }
        }

        // The last-played date a rule sees: with "Ignore titles only marked as watched" only a real play counts.
        private DateTimeOffset? Played(User user, BaseItem item, DateTimeOffset? lastPlayed)
            => _playHistory == null ? lastPlayed : _playHistory.Effective(user.InternalId, item.InternalId, lastPlayed);

        // The members of a collection or playlist for the Collection: / Playlist: rules: each title
        // with its other versions, a show with all its episodes (one query for every show — one per
        // show made a big collection take minutes), and an episode in a playlist with its show (as
        // for a Local playlist source).
        private HashSet<long> MembershipIds(IEnumerable<BaseItem> members, List<BaseItem> allItems, ref Dictionary<string, List<long>>? versionIdsByKey)
        {
            var ids = new HashSet<long>();
            var seriesIds = new List<long>();
            foreach (var m in members)
            {
                ids.Add(m.InternalId);
                AddOtherVersions(ids, m, allItems, ref versionIdsByKey);
                if (m is MediaBrowser.Controller.Entities.TV.Series) seriesIds.Add(m.InternalId);
                else if (m is MediaBrowser.Controller.Entities.TV.Episode ep && ep.Series is BaseItem show) ids.Add(show.InternalId);
            }
            if (seriesIds.Count > 0)
                foreach (var ep in _libraryManager.GetItemList(new InternalItemsQuery
                {
                    // SeriesIds, not AncestorIds: with an item type that takes 5.3 s for 1,500 shows, this
                    // 0.14 s, for the same episodes (LAN 2026-12-27).
                    IncludeItemTypes = new[] { "Episode" },
                    SeriesIds = seriesIds.ToArray(),
                    Recursive = true,
                    IsVirtualItem = false
                }))
                    ids.Add(ep.InternalId);
            return ids;
        }

        // A user's played state of one title for the filter rules (IsPlayed, PlayCount, LastPlayed,
        // WatchedByCount). Emby keeps no played flag on a Series — it works it out from the episodes
        // (every episode watched = played), as its own apps show it — so a show asks Emby for that.
        private (bool Played, DateTimeOffset? LastPlayedDate, int PlayCount) UserDataOf(User user, BaseItem item)
        {
            var ud = RecordOf(user, item);
            bool played = item is MediaBrowser.Controller.Entities.TV.Series ? SeriesPlayed(user, item) : ud?.Played ?? false;
            return (played, ud?.LastPlayedDate, ud?.PlayCount ?? 0);
        }

        // A user's watch data for one title, null when there is none. During a run every record of the user
        // is read once (PopularityCounter.RecordsOf) and found by the title's key: GetUserData is one
        // database question per title and user (LAN 2026-12-27: 5.7 s for 9 users, this 0.1 s, same
        // answers for 1.7 million). Other types than these (music) are asked for one by one, as before.
        private UserItemData? RecordOf(User user, BaseItem item)
        {
            var records = _popularity;
            if (records != null && (item is MediaBrowser.Controller.Entities.Movies.Movie
                || item is MediaBrowser.Controller.Entities.TV.Series || item is MediaBrowser.Controller.Entities.TV.Episode))
            {
                var key = PopularityCounter.KeyOf(item);
                if (key.Length > 0) return records.RecordOf(user.InternalId, key);
            }
            return _userDataManager?.GetUserData(user, item);
        }

        // LastPlayed rules on shows: when each user last played an episode of each show (null = never),
        // for full sync and Run Group. An episode a user has no data for is not put in userDataCache;
        // a rule that asks for it finds that out with UserDataOf.
        private void PreloadSeriesLastPlayed(User[] users, IEnumerable<BaseItem> allEpisodes,
            Dictionary<(Guid, long), (bool Played, DateTimeOffset? LastPlayedDate, int PlayCount)> userDataCache,
            Dictionary<(Guid, long), DateTimeOffset?> seriesLastPlayedCache)
        {
            var bySeries = new Dictionary<long, List<BaseItem>>();
            foreach (var ep in allEpisodes)
            {
                BaseItem? series = null;
                var parent = ep.Parent;
                if (parent != null)
                {
                    if (IsSeries(parent)) series = parent;
                    else if (parent is MediaBrowser.Controller.Entities.TV.Season && parent.Parent is BaseItem above && IsSeries(above)) series = above;
                }
                if (series == null) continue;
                if (!bySeries.TryGetValue(series.InternalId, out var list)) bySeries[series.InternalId] = list = new List<BaseItem>();
                list.Add(ep);
            }
            foreach (var user in users)
                foreach (var show in bySeries)
                {
                    var showKey = (user.Id, show.Key);
                    if (seriesLastPlayedCache.ContainsKey(showKey)) continue;
                    DateTimeOffset? last = null;
                    foreach (var ep in show.Value)
                    {
                        var ud = RecordOf(user, ep);
                        if (ud == null) continue;
                        userDataCache[(user.Id, ep.InternalId)] = (ud.Played, ud.LastPlayedDate, ud.PlayCount);
                        if (Played(user, ep, ud.LastPlayedDate) is DateTimeOffset played && (last == null || played > last)) last = played;
                    }
                    seriesLastPlayedCache[showKey] = last;
                }
        }

        // The shows a user has watched to the end, one query per user and run (see UserDataOf).
        private readonly Dictionary<Guid, HashSet<long>> _playedSeries = new Dictionary<Guid, HashSet<long>>();
        private bool SeriesPlayed(User user, BaseItem series)
        {
            HashSet<long> set;
            lock (_playedSeries)
            {
                if (!_playedSeries.TryGetValue(user.Id, out set!))
                {
                    set = new HashSet<long>(_libraryManager.GetItemList(new InternalItemsQuery
                    {
                        User = user,
                        IncludeItemTypes = new[] { "Series" },
                        Recursive = true,
                        IsPlayed = true
                    }).Select(i => i.InternalId));
                    _playedSeries[user.Id] = set;
                }
            }
            return set.Contains(series.InternalId);
        }

        private void StartPopularity(List<BaseItem> scope)
        {
            lock (_playedSeries) _playedSeries.Clear();
            _popularity = new PopularityCounter(_libraryManager, _userManager, _userDataManager);
            _popularityScope = scope;
            _viewersByDays.Clear();
            _weekAgoByTag.Clear();
            _nextWatch = null;
        }

        // At the end of every run (full sync, Run Group, preview): lets go of what the run read
        // (the whole library list, everyone's watch data, the Next Watch index), which this
        // long-lived task would otherwise hold until the next run. Every run starts fresh with
        // StartPopularity / StartPlaybackHistory, so nothing is reused across runs.
        private void ReleaseRunState()
        {
            lock (_playedSeries) _playedSeries.Clear();
            _popularity = null;
            _popularityScope = new List<BaseItem>();
            _viewersByDays.Clear();
            _weekAgoByTag.Clear();
            _nextWatch = null;
            _nextWatchPerUser = null;
            _playHistory = null;
            _tmdb?.Save();
            _tmdb = null;
        }

        // TMDb Rating / TMDb Votes filter rules (TmdbRatings): made when a run starts, saved and dropped above.
        private TmdbRatings? _tmdb;

        // ── "Your Next Watch" (source type NextWatch) ─────────────────────────────────────────
        // Per-user picks from NextWatchRecommender, written to each Playlist-tab user's own playlist
        // (the standard per-user playlist of every source, but with each user's own items). A tag or
        // collection, when enabled, gets the titles picked for the most users (shared by everyone).
        private NextWatchRecommender? _nextWatch;
        private Dictionary<string, List<BaseItem>>? _nextWatchPerUser;

        internal static bool IsNextWatch(TagConfig t) => string.Equals(t?.SourceType, "NextWatch", StringComparison.OrdinalIgnoreCase);

        // One-time migration: older NextWatch configs kept their users on the Home Screen tab
        // (HomeSectionUserIds) and left PlaylistUserIds empty. The Playlist tab's users now decide
        // who gets a list, so an empty PlaylistUserIds (with Create Playlist on) takes the Home
        // Screen tab's users — once: NextWatchUsersMigrated is then set, so a Playlist user list
        // the user empties later stays empty. Returns true when the config was changed (the caller saves it).
        internal static bool NormalizeNextWatch(TagConfig t)
        {
            if (!IsNextWatch(t) || t.NextWatchUsersMigrated) return false;
            if (t.EnablePlaylist && (t.PlaylistUserIds?.Count ?? 0) == 0 && (t.HomeSectionUserIds?.Count ?? 0) > 0)
                t.PlaylistUserIds = t.HomeSectionUserIds.Distinct(StringComparer.OrdinalIgnoreCase).ToList();
            t.NextWatchUsersMigrated = true;
            return true;
        }

        // The users a NextWatch source makes lists (playlists) for: the Playlist tab's users.
        private static List<string> NextWatchUserIds(TagConfig t) =>
            (t.PlaylistUserIds ?? new List<string>()).Distinct(StringComparer.OrdinalIgnoreCase).ToList();

        // The InternalId (as a section's ParentId wants it) of a user's playlist from this source.
        // A user's own playlists with this exact name. Scoped to the user, so another user's
        // private playlist is never returned (playlists HSC makes are private to their user).
        private List<BaseItem> OwnPlaylistsNamed(User user, string name)
        {
            try
            {
                return _libraryManager.GetItemList(new InternalItemsQuery
                {
                    User = user,
                    IncludeItemTypes = new[] { "Playlist" },
                    Name = name,
                    Recursive = true
                }).Where(p => p.GetType().Name.Contains("Playlist")
                           && string.Equals(p.Name, name, StringComparison.OrdinalIgnoreCase)).ToList();
            }
            catch { return new List<BaseItem>(); }
        }

        // No playlist has this name but the user's own (existing) and the ones already spoken for: there
        // is none to adopt and no duplicate to remove, so OwnPlaylistsNamed is not needed. Every user's
        // playlists by name take under a millisecond; a query for one user 260 ms (LAN 2026-12-27).
        private bool OnlyPlaylistNamed(string name, BaseItem? existing, HashSet<Guid> claimedByOthers)
        {
            try
            {
                return _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Playlist" }, Name = name, Recursive = true })
                    .All(p => p.Id == existing?.Id || claimedByOthers.Contains(p.Id));
            }
            catch { return false; }
        }

        // A playlist is removed with its folder (userplaylists\<name> [playlist]\<name>.m3u): left
        // behind, Emby indexes the .m3u again as a new playlist that no user owns.
        private void DeletePlaylist(BaseItem playlist)
            => _libraryManager.DeleteItem(playlist, new DeleteOptions { DeleteFileLocation = true });

        // A playlist's entries in playlist order: (entry id, the item it stands for). An episode stands
        // for its season or show when the source lists that season / show instead (Emby expands both).
        // Gentle mode: one Emby call saves every item it adds to or removes from a collection, so
        // while someone is watching the members go in slices with a pause between them.
        private async Task<BoxSet> CreateCollectionGently(string name, List<long> ids, CancellationToken cancellationToken)
        {
            var first = ids.Take(GentleMode.BatchSize).ToArray();
            var created = await GentleMode.TimedAsync("collection members", () => _collectionManager.CreateCollection(new CollectionCreationOptions { Name = name, IsLocked = false, ItemIdList = first }));
            if (created != null) { CollectionOwnership.RecordCreated(created.InternalId, _libraryManager); ForgetImportedCollection(name); }
            await GentleMode.WroteAsync(cancellationToken, first.Length);
            if (created != null && first.Length < ids.Count)
                await AddToCollectionGently(created.InternalId, ids.Skip(first.Length).ToList(), cancellationToken);
            return created!;
        }

        // A collection with the source's name that HSC did not make and the user did not import
        // (e.g. one of Emby's TMDb collections): HSC adds its titles but does not own it (see
        // CollectionOwnership). Null for HSC's own collections, imported ones and the tag anchor.
        private BoxSet? NotOwnedCollection(BaseItem? coll, string cName, HashSet<string> imported)
            => coll is BoxSet box && !imported.Contains(cName) && !TagAnchor.IsAnchor(coll, _jsonSerializer)
               && !CollectionOwnership.IsCreated(coll, _libraryManager) ? box : null;

        // A collection HSC does not own: the missing titles go in; only titles HSC put in earlier and
        // no longer listed come out. Its other titles, images, description and sort title stay.
        private async Task<(int Added, int Removed, int Count)> SyncNotOwnedCollectionAsync(BoxSet coll, string cName, HashSet<long> desiredIds, bool dryRun, CancellationToken cancellationToken)
        {
            var current = _libraryManager.GetItemList(new InternalItemsQuery { CollectionIds = new[] { coll.InternalId }, Recursive = true, IsVirtualItem = false })
                .Where(i => !TopListCollectionMirror.IsTopListItem(i)).Select(i => i.InternalId).ToHashSet();
            var added = CollectionOwnership.Added(coll.InternalId);
            added.IntersectWith(current);   // taken out by hand: no longer HSC's to take out
            var toAdd = desiredIds.Where(id => !current.Contains(id)).ToList();
            var toRemove = added.Where(id => !desiredIds.Contains(id)).ToList();
            _log.Skip($"Collection \"{cName}\" was not made by HSC: only the titles HSC adds are changed, and it stays in Emby when the source goes");
            if (dryRun) return (toAdd.Count, toRemove.Count, current.Count);
            if (toAdd.Count > 0) await AddToCollectionGently(coll.InternalId, toAdd, cancellationToken);
            if (toRemove.Count > 0) await RemoveFromCollectionGently(coll, toRemove, cancellationToken);
            added.UnionWith(toAdd);
            added.ExceptWith(toRemove);
            CollectionOwnership.SetAdded(coll.InternalId, added);
            return (toAdd.Count, toRemove.Count, current.Count);
        }

        // The source of a collection HSC does not own is gone: the titles HSC put in come out, the
        // collection stays. Returns how many titles came out (or would).
        private int ReleaseNotOwnedCollection(BoxSet coll, bool dryRun)
        {
            var current = _libraryManager.GetItemList(new InternalItemsQuery { CollectionIds = new[] { coll.InternalId }, Recursive = true, IsVirtualItem = false })
                .Select(i => i.InternalId).ToHashSet();
            var ours = CollectionOwnership.Added(coll.InternalId).Where(current.Contains).ToList();
            if (dryRun) return ours.Count;
            foreach (var slice in GentleMode.Slices(ours))
                GentleMode.Timed("collection members", () => _collectionManager.RemoveFromCollection(coll, slice));
            CollectionOwnership.SetAdded(coll.InternalId, Array.Empty<long>());
            return ours.Count;
        }

        private async Task AddToCollectionGently(long collectionId, List<long> ids, CancellationToken cancellationToken)
        {
            foreach (var slice in GentleMode.Slices(ids))
            {
                await GentleMode.TimedAsync("collection members", () => _collectionManager.AddToCollection(collectionId, slice));
                await GentleMode.WroteAsync(cancellationToken, slice.Length);
            }
        }

        private async Task RemoveFromCollectionGently(BoxSet boxSet, List<long> ids, CancellationToken cancellationToken)
        {
            foreach (var slice in GentleMode.Slices(ids))
            {
                GentleMode.Timed("collection members", () => _collectionManager.RemoveFromCollection(boxSet, slice));
                await GentleMode.WroteAsync(cancellationToken, slice.Length);
            }
        }

        // The entries that can stay where they are when a playlist is put in target order: the
        // longest run of entries whose current order already matches the target order (every other
        // entry is moved once, which is the fewest moves possible).
        internal static HashSet<long> InOrderAlready(List<long> current, List<long> target)
        {
            var rank = new Dictionary<long, int>();
            for (int i = 0; i < target.Count; i++) rank[target[i]] = i;
            var seq = current.Where(rank.ContainsKey).ToList();
            // Longest increasing subsequence of the target ranks (patience sorting, O(n log n)).
            var tails = new List<int>();          // index into seq of the smallest tail per length
            var prev = new int[seq.Count];
            for (int i = 0; i < seq.Count; i++)
            {
                int r = rank[seq[i]];
                int lo = 0, hi = tails.Count;
                while (lo < hi) { int mid = (lo + hi) / 2; if (rank[seq[tails[mid]]] < r) lo = mid + 1; else hi = mid; }
                prev[i] = lo > 0 ? tails[lo - 1] : -1;
                if (lo == tails.Count) tails.Add(i); else tails[lo] = i;
            }
            var keep = new HashSet<long>();
            for (int k = tails.Count > 0 ? tails[tails.Count - 1] : -1; k >= 0; k = prev[k]) keep.Add(seq[k]);
            return keep;
        }

        private static List<(long Entry, long Id)> PlaylistEntries(IEnumerable<BaseItem> playlistItems, HashSet<long> desired)
        {
            var list = new List<(long Entry, long Id)>();
            foreach (var pItem in playlistItems)
            {
                long entryId = 0;
                try { entryId = pItem.ListItemEntryId; } catch { }
                if (entryId == 0) entryId = pItem.InternalId;

                BaseItem inner = pItem;
                if (pItem.GetType().Name.Contains("PlaylistItem"))
                {
                    try { var temp = ((dynamic)pItem).Item; if (temp != null) inner = (BaseItem)temp; } catch { }
                }
                long id = inner.InternalId;
                if (!desired.Contains(id) && inner is MediaBrowser.Controller.Entities.TV.Episode ep)
                {
                    var season = ep.Season;
                    var series = ep.Series;
                    if (season != null && desired.Contains(season.InternalId)) id = season.InternalId;
                    else if (series != null && desired.Contains(series.InternalId)) id = series.InternalId;
                }
                list.Add((entryId, id));
            }
            return list;
        }

        private int PlaylistEntryCount(BaseItem playlist)
        {
            try { return _libraryManager.GetItemList(new InternalItemsQuery { ListIds = new[] { playlist.InternalId } }).Length; }
            catch { return 0; }
        }

        private List<long> PlaylistEntryIds(BaseItem playlist)
        {
            try { return _libraryManager.GetItemList(new InternalItemsQuery { ListIds = new[] { playlist.InternalId } }).Select(i => i.InternalId).ToList(); }
            catch { return new List<long> { -1 }; }   // unreadable: never treated as ours
        }

        private string? PlaylistInternalIdFor(TagConfig t, string userId)
        {
            var mapping = t.PlaylistMappings?.FirstOrDefault(m => string.Equals(m.UserId, userId, StringComparison.OrdinalIgnoreCase));
            if (mapping == null || !Guid.TryParse(mapping.PlaylistId, out var g)) return null;
            var pl = ItemLookup.ByGuid(_libraryManager, g);
            return pl != null && pl.GetType().Name.Contains("Playlist") ? pl.InternalId.ToString() : null;
        }

        // The look of every playlist a source makes (any type; Your Next Watch too), the same for
        // all its users: TagConfig.Playlist* — a generated or uploaded poster (Primary) and
        // background (Backdrop), and PlaylistDescription as the Overview (Your Next Watch: empty =
        // DefaultNextWatchDescription). Only what differs is written, so a sync over many
        // playlists rewrites nothing when the look is unchanged; generated art is drawn once per
        // source and run (RenderCollectionArt caches it by titles + style). A saved Primary that
        // is a file outside the playlist's own metadata folder is never replaced by Emby's collage
        // (BaseCollageImageProvider.HasChanged), so nothing needs locking.
        internal const string DefaultNextWatchDescription = "Picked just for you from what you've been watching — fresh recommendations every day.";

        private static bool HasPlaylistLook(TagConfig tc) =>
            CollectionArtRenderer.IsStyle(tc.PlaylistPosterStyle) || CollectionArtRenderer.IsStyle(tc.PlaylistBackgroundStyle)
            || !string.IsNullOrWhiteSpace(tc.PlaylistPosterPath) || !string.IsNullOrWhiteSpace(tc.PlaylistBackgroundPath)
            || !string.IsNullOrWhiteSpace(PlaylistDescriptionOf(tc));

        private static string PlaylistDescriptionOf(TagConfig tc) =>
            !string.IsNullOrWhiteSpace(tc.PlaylistDescription) ? tc.PlaylistDescription.Trim()
            : IsNextWatch(tc) ? DefaultNextWatchDescription : "";

        // Titles for generated playlist art (shows instead of their episodes or seasons). One list:
        // in list order. Several (Your Next Watch, one per user): the titles most users got first,
        // so the art is the same for everyone.
        private static List<BaseItem> PlaylistArtItems(IEnumerable<List<BaseItem>> lists)
        {
            var stats = new Dictionary<Guid, (BaseItem Item, int Users, int BestRank)>();
            foreach (var list in lists)
            {
                int rank = 0;
                foreach (var raw in list)
                {
                    var item = raw is MediaBrowser.Controller.Entities.TV.Episode ep ? ep.Series
                             : raw is MediaBrowser.Controller.Entities.TV.Season se ? se.Series : raw;
                    rank++;
                    if (item == null) continue;
                    stats[item.Id] = stats.TryGetValue(item.Id, out var s)
                        ? (s.Item, s.Users + 1, Math.Min(s.BestRank, rank))
                        : (item, 1, rank);
                }
            }
            return stats.Values.OrderByDescending(s => s.Users).ThenBy(s => s.BestRank).ThenBy(s => s.Item.Id)
                .Select(s => s.Item).ToList();
        }

        private void ApplyPlaylistLook(TagConfig tc, string plName, string userName, PlaylistMapping mapping, List<BaseItem> artItems)
        {
            try
            {
                if (!Guid.TryParse(mapping.PlaylistId, out var g)) return;
                var pl = ItemLookup.ByGuid(_libraryManager, g);
                if (pl == null || !pl.GetType().Name.Contains("Playlist")) return;
                // Art lives in playlist_art/<source>; the text on it is the playlist name.
                if (SetGeneratedArt(pl, plName, "playlist_art", tc.PlaylistPosterStyle, tc.PlaylistBackgroundStyle,
                        tc.PlaylistArtTitle, tc.PlaylistBackgroundPath, artItems, true, tc.PlaylistPosterPath, artKey: tc.Name + " - " + tc.Tag,
                        posterOptions: tc.PlaylistPosterOptions, backgroundOptions: tc.PlaylistBackgroundOptions))
                {
                    _libraryManager.UpdateItem(pl, pl.GetParent(), ItemUpdateType.ImageUpdate, null);
                    _log.Debug($"  {userName}: playlist poster / background updated");
                }
                var desc = PlaylistDescriptionOf(tc);
                // An empty description leaves the Overview alone.
                if (desc.Length > 0 && !string.Equals(pl.Overview ?? "", desc, StringComparison.Ordinal))
                {
                    pl.Overview = desc;
                    _libraryManager.UpdateItem(pl, pl.GetParent(), ItemUpdateType.MetadataEdit, null);
                    _log.Debug($"  {userName}: playlist description updated");
                }
            }
            catch (Exception ex)
            {
                _log.Warn($"Playlist \"{plName}\": look for {userName} could not be applied: {ex.Message}");
            }
        }

        // "Hide row title" (HomeSectionSettings "_hideTitle" = "true"): the row is written with a
        // title of one space, which Emby's web app shows as an empty title (sectionscontroller.js:
        // `" " === section.Name ? "&nbsp;"`). An empty title would get Emby's default name instead.
        internal const string HideTitleKey = "_hideTitle";
        internal const string HiddenTitle = " ";

        internal static bool IsTitleHidden(IDictionary<string, string>? settings)
            => settings != null && settings.TryGetValue(HideTitleKey, out var v) && string.Equals(v, "true", StringComparison.OrdinalIgnoreCase);

        // An empty Custom Title is the pre-filled one: the group's name, else its tag. A hidden
        // title wins over both.
        internal static void FillDefaultCustomName(Dictionary<string, string> settings, TagConfig tc)
        {
            if (IsTitleHidden(settings)) { settings["CustomName"] = HiddenTitle; return; }
            if (settings.TryGetValue("CustomName", out var cn) && !string.IsNullOrWhiteSpace(cn)) return;
            var name = DefaultRowTitle(tc);
            if (name.Length > 0) settings["CustomName"] = name;
        }

        internal static string DefaultRowTitle(TagConfig tc)
            => (!string.IsNullOrWhiteSpace(tc.Name) ? tc.Name : tc.Tag ?? "").Trim();

        // A "playlist" home row (SectionType "playlist", any source with Create Playlist) shows the
        // user's own playlist from the source: the playlist's items (no item-type or library filter;
        // ParentId is set per user). The row keeps the source's own Sort By / Sort Order like any other row:
        // empty (the default) = playlist order, best pick first; Random = Emby shuffles the row on
        // every home-screen load (the web client sends a new RandomSeed). Image type Primary (the default here;
        // only an explicit Thumb is kept) makes Emby's home screen draw a show's first episode with
        // the show's poster (hometab: ImageType "Primary" → preferSeriesImage; imagehelper then uses
        // SeriesPrimaryImageTag, 2:3), so shows look like the movies next to them. The episode's own
        // image is not touched.
        internal static void NormalizePlaylistSectionSettings(Dictionary<string, string> settings)
        {
            if (!settings.TryGetValue("SectionType", out var st) || st != "playlist") return;
            if (!settings.TryGetValue("ImageType", out var imageType) || !string.Equals(imageType, "Thumb", StringComparison.OrdinalIgnoreCase))
                settings["ImageType"] = "Primary";
            settings["ItemTypes"] = "[]";
            settings["ExcludedFolders"] = "[]";
            if (!settings.ContainsKey("SortBy")) settings["SortBy"] = "";
            if (!settings.ContainsKey("SortOrder")) settings["SortOrder"] = "";
            foreach (var k in settings.Keys.Where(k => k.StartsWith("_query", StringComparison.OrdinalIgnoreCase)).ToList())
                settings.Remove(k);
        }

        private Dictionary<string, List<BaseItem>> ComputeNextWatch(TagConfig tagConfig, List<BaseItem> matchableItems, PluginConfiguration config,
            HashSet<string> blacklist, Func<BaseItem, bool>? allow, GroupRunStats gs, IEnumerable<string> userIds)
        {
            var perUser = new Dictionary<string, List<BaseItem>>(StringComparer.OrdinalIgnoreCase);
            var ids = userIds.ToList();
            gs.ListCount = ids.Count;
            if (ids.Count == 0)
            {
                gs.Warnings.Add("No users selected — tick users on the Playlist tab (each gets their own playlist)");
                return perUser;
            }
            int limit = tagConfig.Limit > 0 ? tagConfig.Limit : NextWatchRecommender.DefaultLimit;
            var total = System.Diagnostics.Stopwatch.StartNew();
            if (_nextWatch == null)
            {
                var ignoredTags = (config.Tags ?? new List<TagConfig>()).SelectMany(t => t.AllTags())
                    .Concat((config.TopLists ?? new List<TopListHomeSection>()).Select(t => (t.TagName ?? "").Trim()))
                    .Where(t => t.Length > 0);
                _popularity ??= new PopularityCounter(_libraryManager, _userManager, _userDataManager);
                var titles = matchableItems.Where(i => i.LocationType == LocationType.FileSystem).ToList();
                // Hide Live TV recordings (Settings > Features): recordings are neither picked nor read as taste.
                if (config.HideLiveTvRecordings)
                {
                    var recordings = LiveTvRecordings.Load(_libraryManager, Plugin.AppPaths, m => _log.Debug("  " + m));
                    int before = titles.Count;
                    titles.RemoveAll(recordings.Contains);
                    _log.Debug($"  Next Watch: {before - titles.Count} Live TV recording(s) left out  ·  folders: {string.Join(", ", recordings.Folders)}");
                }
                _nextWatch = new NextWatchRecommender(_libraryManager, _userManager, _popularity,
                    titles, ignoredTags, m => _log.Debug("  " + m));
            }
            var prepTimer = System.Diagnostics.Stopwatch.StartNew();
            _nextWatch.EnsurePrepared();
            long prepMs = prepTimer.ElapsedMilliseconds;
            int picks = 0;
            foreach (var userId in ids)
            {
                if (!Guid.TryParse(userId, out var guid)) continue;
                var user = _userManager.GetUserById(guid);
                if (user == null) { _log.Debug($"  User {userId} no longer exists — skipped"); continue; }
                if (_preview == null && SkipDisabled(userId)) { _log.Debug($"    Next Watch for {user.Name}: skipped — disabled in Emby (their playlist is kept)"); continue; }
                try
                {
                    var r = _nextWatch.Recommend(user, limit, allow, blacklist, tagConfig.NextWatchSeedDays, tagConfig.NextWatchUseTaste);
                    // Preview lists the picks; a playlist gets a show's first episode (see FirstEpisode).
                    perUser[userId] = _preview != null ? r.Picks.Select(p => p.Item).ToList()
                        : r.Picks.Select(p => p.Item is MediaBrowser.Controller.Entities.TV.Series ? _nextWatch.FirstEpisode(p.Item) : p.Item)
                            .Where(i => i != null).Select(i => i!).ToList();
                    picks += r.Picks.Count;
                    _log.Info($"    Next Watch for {user.Name}: {r.Picks.Count} picks in {r.ElapsedMs} ms  ·  seed {r.SeedCount}{(r.ColdStart ? " (cold start: popular titles)" : "")}  ·  {r.Candidates:N0} candidates");
                    if (_preview != null)
                    {
                        _preview.Note = $"{user.Name}: {r.SeedSummary}";
                        foreach (var p in r.Picks) _preview.Reasons[p.Item.Id] = p.Reason;
                    }
                    else if (r.Picks.Count > 0)
                        _log.Debug("      " + string.Join(", ", r.Picks.Take(10).Select((p, n) => $"{n + 1}. {p.Item.Name}")));
                }
                catch (Exception ex)
                {
                    gs.Warnings.Add($"Next Watch for {user.Name} failed: {ex.Message}");
                    WriteExceptionDebug(ex);
                }
            }
            gs.MatchCount = picks;
            _log.Info($"    Next Watch: {perUser.Count} user(s), {picks} picks  ·  index {prepMs} ms, total {total.ElapsedMilliseconds} ms");
            return perUser;
        }

        // The settings page does not send LastRunCount / LastRunLimit (runs write them): a save
        // keeps each source's values (same group, URL and local source).
        internal static void KeepLastRunCounts(PluginConfiguration? old, PluginConfiguration? saved)
        {
            if (old?.Tags == null || saved?.Tags == null) return;
            string Key(TagConfig t) => GroupKey(t) + "\x1F" + (t.Url ?? "").Trim() + "\x1F" + (t.LocalSourceId ?? "").Trim();
            var last = new Dictionary<string, TagConfig>(StringComparer.OrdinalIgnoreCase);
            foreach (var t in old.Tags) if (t.LastRunLimit > 0) last[Key(t)] = t;
            foreach (var t in saved.Tags)
                if (t.LastRunLimit == 0 && last.TryGetValue(Key(t), out var o)) { t.LastRunCount = o.LastRunCount; t.LastRunLimit = o.LastRunLimit; }
        }

        // Titles in a source's result: a film's versions count once.
        private int TitleCount(List<BaseItem> items) =>
            items.Select(PopularityCounter.FilmKeys(items)).Distinct(StringComparer.OrdinalIgnoreCase).Count();

        /// <summary>
        /// The titles an item from a collection or playlist stands for: itself, or for a top-list or
        /// ranked copy the originals with its IMDb id (all versions; imdbLookup holds no copies).
        /// None when the copy has no IMDb id or its original is gone: a copy is never a title.
        /// </summary>
        private static IEnumerable<BaseItem> OriginalsOf(BaseItem item, Dictionary<string, List<BaseItem>> imdbLookup)
        {
            if (TopListCollectionMirror.IsOriginal(item)) return new[] { item };
            var imdb = item.GetProviderId("Imdb");
            return !string.IsNullOrEmpty(imdb) && imdbLookup.TryGetValue(imdb, out var originals)
                ? originals.Where(o => o.GetType() == item.GetType() && TopListCollectionMirror.IsOriginal(o))
                : Enumerable.Empty<BaseItem>();
        }

        /// <summary>
        /// The first max titles of items, in their order: a film's versions together count as one
        /// (all of them are kept), so a source's Max counts titles, as TitleCount does. filmOf: the
        /// film keys to use (Random pick passes keys worked out with its pinned titles).
        /// </summary>
        internal static List<BaseItem> FirstTitles(List<BaseItem> items, int max, Func<BaseItem, string>? filmOf = null)
        {
            filmOf = filmOf ?? PopularityCounter.FilmKeys(items);
            var taken = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var result = new List<BaseItem>();
            foreach (var i in items)
            {
                var k = filmOf(i);
                if (!taken.Contains(k)) { if (taken.Count >= max) continue; taken.Add(k); }
                result.Add(i);
            }
            return result;
        }

        // Stores each source's titles against its Limit (the "9 of 10" chip on the group's card;
        // saved with the run's config save). A source without a Limit, or not counted (-1), is
        // recorded as having none. Your Next Watch is skipped: its Limit is per user; so is Recently Added
        // TV: a library with fewer additions than the row holds is not short of anything.
        private static void RecordLastRun(IEnumerable<(TagConfig Source, int Titles)> sources, GroupRunStats gs)
        {
            int found = 0, limit = 0;
            foreach (var (t, n) in sources)
            {
                bool counted = t.Limit > 0 && n >= 0 && !IsNextWatch(t) && !RecentTv.Is(t);
                t.LastRunLimit = counted ? t.Limit : 0;
                t.LastRunCount = counted ? n : 0;
                if (counted) { found += n; limit += t.Limit; }
            }
            if (found < limit) gs.LimitShort = $"{found} of {limit}";
        }

        private int ViewersOf(BaseItem item, int days)
        {
            if (!_viewersByDays.TryGetValue((days, _popularityAgo), out var counts))
            {
                _popularity ??= new PopularityCounter(_libraryManager, _userManager, _userDataManager);
                _viewersByDays[(days, _popularityAgo)] = counts = _popularity.CountViewers(_popularityScope, days, m => _log.Debug("  " + m), _popularityAgo,
                    _playHistory == null ? null : new Func<long, long, DateTimeOffset?, DateTimeOffset?>(_playHistory.Effective));
            }
            return counts.TryGetValue(item.Id, out var n) ? n : 0;
        }

        // The time window of the source's first (not negated) Popular rule, or null without one.
        private static int? PopularRuleDays(TagConfig tagConfig)
        {
            foreach (var c in GetAllCriteria(tagConfig))
            {
                var p = c.Split(':');
                if (p.Length == 4 && p[0] == "Popular")
                    return int.TryParse(p[1], out var d) && d > 0 ? d : 0;
            }
            return null;
        }

        // A source with a Popular rule lists its matches most viewed first, so Max items keeps the
        // most popular and a top-list built from the tag follows that order. Sorting in place keeps
        // tagOutputItems/collectionOutputItems (same list) in step. Max items counts films: a film's
        // versions (separate items, same viewers) share one place and stay together.
        private void OrderByPopularity(TagConfig tagConfig, List<BaseItem> matched, int limit)
        {
            var days = PopularRuleDays(tagConfig);
            if (days == null) return;
            var films = matched
                .OrderByDescending(i => ViewersOf(i, days.Value))
                .ThenByDescending(i => i.CommunityRating ?? 0)
                .ThenBy(i => i.SortName, StringComparer.OrdinalIgnoreCase)
                .GroupBy(PopularityCounter.FilmKeys(_popularityScope))
                .ToList();
            if (limit < NoLimit && films.Count > limit) films = films.Take(limit).ToList();
            matched.Clear();
            matched.AddRange(films.SelectMany(f => f));
            _log.Info($"  Most viewed first ({(days.Value > 0 ? $"last {days.Value} days" : "all time")}): {films.Count} kept"
                + (films.Count > 0 ? " — " + string.Join(", ", films.Take(10).Select((f, n) => $"{n + 1}. {f.First().Name} ({ViewersOf(f.First(), days.Value)})")) : ""));
        }

        // Rank movement for a source with a Popular rule: the same rule worked out as if today were
        // 7 days earlier — window moved back a week, most viewed first, cut to Max items, the other
        // rules as they are now. Kept by tag and saved with the rank file for TopListHistory.
        private void RankWeekAgo(string tagName, TagConfig tagConfig, IEnumerable<BaseItem> candidates, Func<BaseItem, bool> matches, int limit)
        {
            var days = PopularRuleDays(tagConfig);
            if (days == null) return;
            var sw = System.Diagnostics.Stopwatch.StartNew();
            _popularityAgo = 7;
            try
            {
                // Same as OrderByPopularity: Max items counts films (a film's versions share one place).
                var films = candidates.Where(matches)
                    .OrderByDescending(i => ViewersOf(i, days.Value))
                    .ThenByDescending(i => i.CommunityRating ?? 0)
                    .ThenBy(i => i.SortName, StringComparer.OrdinalIgnoreCase)
                    .GroupBy(PopularityCounter.FilmKeys(_popularityScope))
                    .ToList();
                if (limit < NoLimit && films.Count > limit) films = films.Take(limit).ToList();
                var keys = films.SelectMany(f => f).Select(RankKey).Where(k => !string.IsNullOrEmpty(k)).Distinct(StringComparer.OrdinalIgnoreCase).ToList();
                if (!_weekAgoByTag.TryGetValue(tagName, out var list)) _weekAgoByTag[tagName] = keys;
                else list.AddRange(keys.Where(k => !list.Contains(k, StringComparer.OrdinalIgnoreCase)));
                _log.Info($"  Rank movement vs 7 days ago: {films.Count} ranked then"
                    + (films.Count > 0 ? " — " + string.Join(", ", films.Take(10).Select((f, n) => $"{n + 1}. {f.First().Name} ({ViewersOf(f.First(), days.Value)})")) : "")
                    + $"  ·  {sw.ElapsedMilliseconds} ms");
            }
            finally { _popularityAgo = 0; }
        }

        // Writes tag_ranks/<tag>.json — the IMDb ids of a tag's matched items in source order,
        // used by SyncTopListFolders to number .strm files.
        private void WriteRankFile(string tagName, List<string> imdbIds)
        {
            try
            {
                var rankFile = RankFilePath(tagName);
                Directory.CreateDirectory(Path.GetDirectoryName(rankFile)!);
                _jsonSerializer.SerializeToFile(imdbIds, rankFile);
                TopListHistory.SaveWeekAgo(tagName ?? "", _weekAgoByTag.TryGetValue(tagName ?? "", out var weekAgo) ? weekAgo : null, _jsonSerializer);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        // Full sync: the titles of each source top-list, one part per group that writes its tag
        // (TopListMembers). A group that ran writes its titles (with the old ones kept when one of its
        // sources failed with "Preserve…" on); a group that failed altogether keeps its part; a group
        // switched off or out of its schedule gets an empty one, as its tag is taken off the titles.
        private void SaveTopListMembers(PluginConfiguration config, Dictionary<string, Dictionary<string, List<BaseItem>>> memberItemsByGroup, HashSet<string> failedGroups)
        {
            foreach (var tag in (config.TopLists ?? new List<TopListHomeSection>())
                .Where(t => t.FromSource && !string.IsNullOrWhiteSpace(t.TagName)).Select(t => t.TagName.Trim())
                .Distinct(StringComparer.OrdinalIgnoreCase))
            {
                var groups = TopListMembers.GroupsOf(config, tag);
                memberItemsByGroup.TryGetValue(tag, out var ran);
                bool saved = true;
                foreach (var g in groups)
                {
                    if (ran != null && ran.TryGetValue(g, out var items))
                        saved &= TopListMembers.SavePart(tag, g, items, _jsonSerializer, keepOld: failedGroups.Contains(g));
                    else if (!failedGroups.Contains(g) && (config.Tags ?? new List<TagConfig>())
                        .Where(t => string.Equals(GroupKey(t), g, StringComparison.OrdinalIgnoreCase))
                        .All(t => !t.Active || !IsScheduleActive(t.ActiveIntervals)))
                        saved &= TopListMembers.SavePart(tag, g, new List<BaseItem>(), _jsonSerializer);
                }
                // A part that could not be written: the list keeps its last titles.
                if (!saved || !TopListMembers.Combine(tag, groups, _jsonSerializer))
                    _log.Warn($"Top-list '{tag}': its titles could not be saved — it keeps its last titles (see the plugin log)");
            }
        }

        // Run Group: this group's part of each source top-list built from its tag (the other groups'
        // parts stay as the last run left them). empty: the group is switched off or out of schedule.
        private void SaveTopListPart(PluginConfiguration config, TagConfig tagConfig, string tagName, IEnumerable<BaseItem> items, bool keepOld = false)
        {
            if (!TopListMembers.Wanted(config, tagName)) return;
            if (!TopListMembers.SavePart(tagName, GroupKey(tagConfig), items, _jsonSerializer, keepOld)
                || !TopListMembers.Combine(tagName, TopListMembers.GroupsOf(config, tagName), _jsonSerializer))
                _log.Warn($"Top-list '{tagName}': its titles could not be saved — it keeps its last titles (see the plugin log)");
        }

        // Playlist sync for a single group — one individual playlist per user in PlaylistUserIds.
        // Shared by both the full sync (Execute) and the single-group run (RunSingleEntryInternalAsync)
        // so both paths create/update playlists identically. collectionOutputItems must be the union
        // of all sources in the group, since the sync removes anything not in the list.
        // perUser (NextWatch): each user's own list instead of collectionOutputItems; only the users
        // in it are synced.
        private async Task SyncPlaylistsForEntryAsync(TagConfig tagConfig, List<BaseItem> collectionOutputItems, bool dryRun, GroupRunStats? gs = null,
            Dictionary<string, List<BaseItem>>? perUser = null, CancellationToken cancellationToken = default)
        {
            // Playlist sync — one individual playlist per user in PlaylistUserIds
            if (tagConfig.EnablePlaylist && !dryRun && !StillWanted(tagConfig))
                _log.Skip($"Playlist \"{(string.IsNullOrWhiteSpace(tagConfig.PlaylistName) ? tagConfig.Name : tagConfig.PlaylistName)}\": not synced — the group was deleted or switched off while this run was busy");
            else if (tagConfig.EnablePlaylist && !dryRun)
            {
                string _plLogName = string.IsNullOrWhiteSpace(tagConfig.PlaylistName) ? tagConfig.Name : tagConfig.PlaylistName;
                _log.Section($"Playlist \"{_plLogName}\"");
                try
                {
                    // Deduplicate — pick one physical version per logical movie (IMDb > TMDb > InternalId):
                    // the first listed, or with "Prioritize high quality" the best movie copy (BestCopy),
                    // at the first one's place. Keep an ordered list mirroring the source order plus a
                    // set for fast membership checks.
                    bool bestCopy = BestCopy.Enabled;
                    (List<long> List, HashSet<long> Set) Desired(List<BaseItem> items)
                    {
                        // A hand-picked or pinned film's versions are that film, whatever their ids (TitleRefs.FilmOf).
                        string KeyOf(BaseItem item)
                        {
                            var film = TitleRefs.FilmOf(item);
                            return film.GetProviderId("Imdb") ?? film.GetProviderId("Tmdb") ?? film.InternalId.ToString();
                        }
                        Dictionary<string, List<BaseItem>>? copies = null;
                        if (bestCopy)
                        {
                            copies = new Dictionary<string, List<BaseItem>>(StringComparer.OrdinalIgnoreCase);
                            foreach (var item in items)
                            {
                                var k = KeyOf(item);
                                if (!copies.TryGetValue(k, out var cl)) copies[k] = cl = new List<BaseItem>();
                                if (!cl.Any(c => c.InternalId == item.InternalId)) cl.Add(item);
                            }
                        }
                        var seenPlKeys = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                        var list = new List<long>();   // ordered, mirrors source
                        var set = new HashSet<long>();  // fast Contains
                        foreach (var item in items)
                        {
                            var key = KeyOf(item);
                            if (!seenPlKeys.Add(key)) continue;
                            var chosen = copies != null && copies[key].Count > 1 && copies[key].All(c => c is MediaBrowser.Controller.Entities.Movies.Movie)
                                ? BestCopy.Pick(copies[key], true) : item;
                            list.Add(chosen.InternalId); set.Add(chosen.InternalId);
                        }
                        return (list, set);
                    }
                    var shared = Desired(collectionOutputItems);
                    var plName0 = string.IsNullOrWhiteSpace(tagConfig.PlaylistName) ? tagConfig.Name : tagConfig.PlaylistName;
                    var plUserIds = perUser == null ? tagConfig.PlaylistUserIds : tagConfig.PlaylistUserIds.Where(perUser.ContainsKey).ToList();
                    if (perUser == null) _log.Debug($"  {shared.List.Count} unique items for {tagConfig.PlaylistUserIds.Count} users");
                    var lookItems = perUser == null ? PlaylistArtItems(new[] { collectionOutputItems }) : PlaylistArtItems(perUser.Values);
                    var createdPlaylists = new List<(string UserName, PlaylistMapping Mapping)>();
                    bool plMappingChanged = false;
                    int _plUserIdx = 0;
                    foreach (var userId in plUserIds)
                    {
                        _log.Count($"Playlists — {plName0}:", ++_plUserIdx, plUserIds.Count, "users");
                        var (desiredPlIdList, desiredPlIdSet) = perUser == null ? shared : Desired(perUser[userId]);
                        if (!Guid.TryParse(userId, out var userGuid)) continue;
                        var plUser = _userManager.GetUserById(userGuid);
                        if (plUser == null) { _log.Debug($"  User {userId} no longer exists — skipped"); continue; }
                        if (SkipDisabled(userId)) { _log.Debug($"  {plUser.Name}: skipped — disabled in Emby (their playlist is kept)"); continue; }

                        var plName =string.IsNullOrWhiteSpace(tagConfig.PlaylistName) ? tagConfig.Name : tagConfig.PlaylistName;

                        // 1. Try to find playlist by stored ID (most reliable)
                        var mapping = tagConfig.PlaylistMappings?.FirstOrDefault(m =>
                            string.Equals(m.UserId, userId, StringComparison.OrdinalIgnoreCase));

                        BaseItem? existingPlaylist = null;
                        if (mapping != null && Guid.TryParse(mapping.PlaylistId, out var storedGuid))
                        {
                            var candidate = ItemLookup.ByGuid(_libraryManager, storedGuid);
                            if (candidate != null && candidate.GetType().Name.Contains("Playlist"))
                                existingPlaylist = candidate;
                        }

                        // Playlists already mapped to other users of this source, or to any user of
                        // another source (which may use the same playlist name) — never claimed here.
                        var claimedByOthers = (tagConfig.PlaylistMappings ?? new List<PlaylistMapping>())
                            .Where(m => !string.Equals(m.UserId, userId, StringComparison.OrdinalIgnoreCase))
                            .Concat((Plugin.Instance?.Configuration?.Tags ?? new List<TagConfig>())
                                .Where(t => !ReferenceEquals(t, tagConfig)
                                         && !string.Equals(GroupKey(t), GroupKey(tagConfig), StringComparison.OrdinalIgnoreCase))
                                .SelectMany(t => t.PlaylistMappings ?? new List<PlaylistMapping>()))
                            .Select(m => Guid.TryParse(m.PlaylistId, out var g) ? g : Guid.Empty)
                            .Where(g => g != Guid.Empty)
                            .ToHashSet();

                        // 2. This user's own playlists with this name (a user-scoped query only sees
                        // the user's private playlists, never another user's). Adopts one made by an
                        // earlier run whose id was not confirmed, and removes duplicates of it.
                        var ownSameName = OnlyPlaylistNamed(plName, existingPlaylist, claimedByOthers) ? new List<BaseItem>()
                            : OwnPlaylistsNamed(plUser, plName)
                                .Where(p => !claimedByOthers.Contains(p.Id))
                                .ToList();
                        if (existingPlaylist == null && ownSameName.Count > 0)
                        {
                            existingPlaylist = ownSameName
                                .OrderByDescending(p => PlaylistEntryCount(p))
                                .ThenByDescending(p => p.DateCreated)
                                .First();
                            if (mapping == null)
                            {
                                mapping = new PlaylistMapping { UserId = userId };
                                tagConfig.PlaylistMappings ??= new List<PlaylistMapping>();
                                tagConfig.PlaylistMappings.Add(mapping);
                            }
                            mapping.PlaylistId = existingPlaylist.Id.ToString();
                            plMappingChanged = true;
                            _log.Info($"  Playlist \"{plName}\": {plUser.Name}'s existing playlist linked (id {existingPlaylist.Id})");
                        }
                        if (existingPlaylist != null)
                        {
                            // Only a duplicate holding nothing but titles this source puts there is
                            // one of ours; a playlist the user made by hand with the same name stays.
                            var ourIds = new HashSet<long>(desiredPlIdSet);
                            if (mapping?.LastSyncedItemIds != null) ourIds.UnionWith(mapping.LastSyncedItemIds);
                            foreach (var dup in ownSameName.Where(p => p.Id != existingPlaylist.Id))
                            {
                                if (!PlaylistEntryIds(dup).All(ourIds.Contains))
                                {
                                    _log.Debug($"  Playlist \"{plName}\": {plUser.Name} has another playlist with this name (id {dup.Id}) with other titles — left alone");
                                    continue;
                                }
                                try
                                {
                                    DeletePlaylist(dup);
                                    _log.Info($"  Playlist \"{plName}\": removed duplicate playlist of {plUser.Name} (id {dup.Id})");
                                }
                                catch (Exception ex) { _log.Warn($"Playlist \"{plName}\": duplicate of {plUser.Name} could not be removed: {ex.Message}"); }
                            }
                        }

                        if (existingPlaylist == null)
                        {
                            // 3. Create new playlist
                            var created = await _playlistManager.CreatePlaylist(new PlaylistCreationRequest
                            {
                                Name = plName,
                                ItemIdList = desiredPlIdList.ToArray(),
                                User = plUser
                            });

                            if (mapping == null)
                            {
                                mapping = new PlaylistMapping { UserId = userId };
                                tagConfig.PlaylistMappings ??= new List<PlaylistMapping>();
                                tagConfig.PlaylistMappings.Add(mapping);
                            }

                            // The id Emby returns (a Guid or an InternalId depending on the Emby
                            // version); else this user's own newest playlist with the name, retried
                            // briefly (a search right after creating can miss it under load).
                            BaseItem? newPl = null;
                            var createdId = created?.Id;
                            if (!string.IsNullOrEmpty(createdId))
                            {
                                if (Guid.TryParse(createdId, out var cg)) newPl = _libraryManager.GetItemById(cg);
                                else if (long.TryParse(createdId, out var cl)) newPl = _libraryManager.GetItemById(cl);
                                if (newPl != null && !newPl.GetType().Name.Contains("Playlist")) newPl = null;
                            }
                            for (int attempt = 0; newPl == null && attempt < 5; attempt++)
                            {
                                if (attempt > 0) await Task.Delay(1000);
                                newPl = OwnPlaylistsNamed(plUser, plName)
                                    .Where(p => !claimedByOthers.Contains(p.Id))
                                    .OrderByDescending(p => p.DateCreated)
                                    .FirstOrDefault();
                            }

                            if (newPl != null)
                            {
                                mapping.PlaylistId = newPl.Id.ToString();
                                plMappingChanged = true;

                                // Transfer ownership so the playlist belongs to the target user, not admin.
                                try
                                {
                                    dynamic dynPl = newPl;
                                    bool ownerSet = false;
                                    try { dynPl.OwnerUserId = plUser.Id; ownerSet = true; } catch { }
                                    if (!ownerSet) try { dynPl.UserId = plUser.Id; ownerSet = true; } catch { }
                                    if (ownerSet)
                                        _libraryManager.UpdateItem(newPl, newPl.Parent, ItemUpdateType.MetadataEdit, null);
                                    if (gs != null) gs.PlaylistUsersCreated++;
                                    _log.Ok($"Playlist \"{plName}\": created for {plUser.Name} ({RunLog.Plural(desiredPlIdList.Count, "item")})");
                                    _log.Debug($"  {plUser.Name}: playlist id {newPl.Id}, owner {(ownerSet ? "set" : "not set")}");
                                }
                                catch (Exception ex)
                                {
                                    if (gs != null) gs.PlaylistUsersCreated++;
                                    _log.Warn($"Playlist \"{plName}\": created for {plUser.Name} but the owner could not be set: {ex.Message}");
                                }
                            }
                            else
                            {
                                if (gs != null) gs.PlaylistUsersFailed++;
                                _log.Warn($"Playlist \"{plName}\": created for {plUser.Name} but its id could not be confirmed — will retry on next sync");
                            }
                        }
                        else
                        {
                            // Emby puts a show (or season) into a playlist as all its episodes: an episode
                            // counts as the show / season this source lists, so the episodes are not taken
                            // out and the show added again on every sync.
                            var playlistItems = _libraryManager.GetItemList(
                                new InternalItemsQuery { ListIds = new[] { existingPlaylist.InternalId }, OrderBy = new[] { ("ListItemOrder", SortOrder.Ascending) } });
                            var currentEntries = PlaylistEntries(playlistItems, desiredPlIdSet);
                            var presentIds = new HashSet<long>(currentEntries.Select(e => e.Id));

                            var entryIdsToRemove = currentEntries
                                .Where(e => !desiredPlIdSet.Contains(e.Id))
                                .Select(e => e.Entry)
                                .ToList();

                            var toAdd = desiredPlIdList.Where(id => !presentIds.Contains(id)).ToArray();

                            if (entryIdsToRemove.Count > 0)
                            {
                                try {
                                    await GentleMode.TimedAsync("playlist", () => _playlistManager.RemoveFromPlaylist(existingPlaylist.InternalId, entryIdsToRemove.ToArray()));
                                } catch (Exception ex) {
                                    _log.Warn($"Playlist \"{plName}\": could not remove {entryIdsToRemove.Count} items for {plUser.Name}: {ex.Message}");
                                }
                                GentleMode.Unpaced();
                            }

                            if (toAdd.Length > 0)
                            {
                                GentleMode.Timed("playlist", () => _playlistManager.AddToPlaylist(existingPlaylist.InternalId, toAdd, plUser));
                                GentleMode.Unpaced();
                            }

                            // Reorder the playlist so it mirrors the source order. AddToPlaylist appends new
                            // items at the end, so re-read the actual contents (to pick up entry IDs of the
                            // items just added); a show's episodes move together, in their own order. Each
                            // move saves the playlist, so the entries already in the right order among
                            // themselves (the longest such run) stay and only the others move.
                            var afterEntries = PlaylistEntries(_libraryManager.GetItemList(
                                new InternalItemsQuery { ListIds = new[] { existingPlaylist.InternalId }, OrderBy = new[] { ("ListItemOrder", SortOrder.Ascending) } }),
                                desiredPlIdSet);
                            var targetOrder = desiredPlIdList
                                .SelectMany(id => afterEntries.Where(e => e.Id == id).Select(e => e.Entry))
                                .Concat(afterEntries.Where(e => !desiredPlIdSet.Contains(e.Id)).Select(e => e.Entry))
                                .ToList();
                            var currentOrder = afterEntries.Select(e => e.Entry).ToList();

                            bool reordered = false;
                            if (!currentOrder.SequenceEqual(targetOrder) && currentOrder.Count == targetOrder.Count)
                            {
                                var stay = InOrderAlready(currentOrder, targetOrder);
                                for (int targetIndex = 0; targetIndex < targetOrder.Count; targetIndex++)
                                {
                                    long wanted = targetOrder[targetIndex];
                                    if (stay.Contains(wanted)) continue;
                                    // Right after the entry that comes before it in the list's order.
                                    currentOrder.Remove(wanted);
                                    int at = targetIndex == 0 ? 0 : currentOrder.IndexOf(targetOrder[targetIndex - 1]) + 1;
                                    try
                                    {
                                        await GentleMode.TimedAsync("playlist", () => _playlistManager.MoveItem(existingPlaylist.InternalId, wanted, at));
                                        currentOrder.Insert(at, wanted);
                                        reordered = true;
                                    }
                                    catch (Exception ex)
                                    {
                                        _log.Warn($"Playlist \"{plName}\": could not reorder for {plUser.Name}: {ex.Message}");
                                        break;
                                    }
                                    GentleMode.Unpaced();
                                }
                            }
                            // Gentle mode: one playlist is changed in one go (a pause between the
                            // moves showed it half in order); the pause comes now.
                            await GentleMode.UnitDoneAsync(cancellationToken);

                            if (entryIdsToRemove.Count > 0 || toAdd.Length > 0 || reordered)
                            {
                                plMappingChanged = true;
                                if (gs != null) gs.PlaylistUsersUpdated++;
                                var _plParts = new List<string>();
                                if (toAdd.Length > 0) _plParts.Add($"+{toAdd.Length}");
                                if (entryIdsToRemove.Count > 0) _plParts.Add($"-{entryIdsToRemove.Count}");
                                if (reordered) _plParts.Add("reordered");
                                _log.Ok($"Playlist \"{plName}\": updated for {plUser.Name} ({string.Join(", ", _plParts)})");
                            }
                            else
                            {
                                _log.Debug($"  {plUser.Name}: up to date ({currentOrder.Count} items)");
                            }
                        }
                        if (mapping != null)
                        {
                            ApplyPlaylistLook(tagConfig, plName, plUser.Name, mapping, lookItems);
                            if (existingPlaylist == null) createdPlaylists.Add((plUser.Name, mapping));
                        }
                    }
                    // A new playlist gets a metadata refresh from Emby right after it is made, which
                    // saves its own copy of the item and so drops the look set above. Put it back
                    // once that refresh is done.
                    if (createdPlaylists.Count > 0 && HasPlaylistLook(tagConfig))
                    {
                        await Task.Delay(3000);
                        foreach (var (userName, m) in createdPlaylists)
                            ApplyPlaylistLook(tagConfig, plName0, userName, m, lookItems);
                    }
                    if (plMappingChanged)
                        Plugin.Instance?.SaveConfiguration();
                }
                catch (Exception ex)
                {
                    if (gs != null) { gs.PlaylistUsersFailed++; gs.Warnings.Add($"Playlist sync failed: {ex.Message}"); }
                    _log.Error($"Playlist \"{_plLogName}\" could not be synced: {ex.Message}");
                    WriteExceptionDebug(ex);
                }
            }
        }

        private void ManageHomeSections(PluginConfiguration config, CancellationToken cancellationToken, bool debug = false, List<GroupRunStats>? statsList = null, string? filterTagName = null)
        {
            bool configChanged = false;
            var processedHsKeys = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            // Also on a single-group run: a deleted group's row whose tag is gone would show every title.
            _deletedGroupRowsRemoved = RemoveDeletedGroupLeftovers(config, cancellationToken);
            // The tags of the tag rows (see TagAnchor): kept on the anchor so they always exist.
            var anchoredTags = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            // A source's row is never looked up among the top-lists' rows (see the title fallback below).
            var topListLibraries = TopListSyncTask.TopListLibraryIds(config, _libraryManager);
            // Ranked-collection libraries are in every row's excluded folders (TopListLibraryVisibility.Apply).
            var rankedLibIds = RankedCollections.LibraryIds(_libraryManager);
            var allLibIds = TopListLibraryVisibility.AllLibraryIds(_libraryManager);

            foreach (var tc in config.Tags)
            {
                // When running single-entry, only process the specific tag
                if (filterTagName != null && !string.Equals(tc.Tag?.Trim(), filterTagName, StringComparison.OrdinalIgnoreCase))
                    continue;

                if (RotatingRow.Is(tc))
                {
                    if (processedHsKeys.Add(GroupKey(tc)) && SyncRotatingRow(tc, config, statsList, cancellationToken)) configChanged = true;
                    continue;
                }

                bool isActive = tc.Active && IsScheduleActive(tc.ActiveIntervals);
                if (NormalizeNextWatch(tc)) configChanged = true;
                _log.Step($"Home sections — {(string.IsNullOrWhiteSpace(tc.Name) ? tc.Tag : tc.Name)}");

                if (tc.HomeSectionTracked == null)
                    tc.HomeSectionTracked = new List<HomeSectionTracking>();

                var sectionMarker = SectionMarker(tc);

                string _hsTagName = (tc.Tag ?? "").Trim();
                string _hsDisplayName = !string.IsNullOrWhiteSpace(tc.Name) ? $"{tc.Name} [{_hsTagName}]" : _hsTagName;

                // Deduplicate flat entries that share the same group (Name + Tag).
                // Must happen before the inactive check so that duplicate flat entries
                // for an inactive group don't each log a separate "home section removed".
                var hsKey = GroupKey(tc);
                bool isFirstForGroup = processedHsKeys.Add(hsKey);

                // A tag row exists also outside its schedule (and before the schedule has ever
                // started): the tag is off its titles, so the row is empty and Emby hides it, but it
                // can be moved in the home screen settings. Its title gets InactivePrefix, and every
                // sync puts its settings back (e.g. the tag Emby's own editor may have dropped).
                // Not when another group in schedule writes the same tag: the row would show that
                // group's titles, so it is removed like a collection row (and comes back in place).
                bool plainRow = SourceTopLists.PlainRow(tc);
                bool scheduledOffTagRow = plainRow && tc.Active && !isActive && IsTagRow(tc, _jsonSerializer)
                    && !TagUsedElsewhereInSchedule(config, tc);
                if (scheduledOffTagRow && isFirstForGroup) anchoredTags.Add(_hsTagName);
                else if (plainRow && isActive && isFirstForGroup && IsTagRow(tc, _jsonSerializer)) anchoredTags.Add(_hsTagName);

                if (!plainRow || (!isActive && !scheduledOffTagRow))
                {
                    if (tc.HomeSectionTracked.Count > 0)
                    {
                        if (isFirstForGroup)
                        {
                            // First flat entry for this group — do the actual removal and log it.
                            int _removedHs = 0;
                            foreach (var tracking in tc.HomeSectionTracked)
                            {
                                try
                                {
                                    var uid = _userManager.GetInternalId(tracking.UserId);
                                    // Switched off by its schedule (or made inactive): remember where the row
                                    // was, so it comes back at the same place when it switches on again.
                                    if (plainRow) RememberRowPosition(hsKey, tracking.UserId, uid, tracking.SectionId, cancellationToken);
                                    var _delType = SectionTypeOf(tc, _jsonSerializer);
                                    if (DeleteSectionForUser(uid, tracking.UserId, tracking.SectionId, sectionMarker, tc.HomeSectionSettings, cancellationToken, DefaultRowTitle(tc),
                                            SourceRowShows(_libraryManager, tc, _delType, tracking.UserId), _delType)) _removedHs++;
                                }
                                catch (Exception ex)
                                {
                                    _log.Warn($"{_hsDisplayName}: home section could not be removed: {ex.Message}");
                                }
                            }
                            if (_removedHs > 0)
                            {
                                var _gsR = statsList?.FirstOrDefault(s => s.TagName != null && string.Equals(s.TagName, _hsTagName, StringComparison.OrdinalIgnoreCase));
                                if (_gsR != null) _gsR.HomeSectionRemoved = true;
                                _log.Skip($"{_hsDisplayName}: home section removed for {RunLog.Plural(_removedHs, "user")} (group is {(plainRow ? "inactive or not in schedule" : SourceTopLists.IsOn(tc) ? "now shown as its top-list" : "no longer set to show a home section")})");
                            }
                        }
                        // Always clear tracking (including duplicate flat entries) so this
                        // doesn't repeat on subsequent runs.
                        tc.HomeSectionTracked.Clear();
                        configChanged = true;
                    }
                    continue;
                }

                if (!isFirstForGroup)
                {
                    if (tc.HomeSectionTracked.Count > 0) { tc.HomeSectionTracked.Clear(); configChanged = true; }
                    continue;
                }

                // Deleted or switched off on the settings page while this run was busy (it works on
                // the settings it started with): no row is made or updated for it. The next run
                // removes what is left, from the saved settings.
                if (!StillWanted(tc))
                {
                    _log.Skip($"{_hsDisplayName}: home section not synced — the group was deleted or switched off while this run was busy");
                    continue;
                }

                Dictionary<string, string> settingsDict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                try
                {
                    if (!string.IsNullOrEmpty(tc.HomeSectionSettings) && tc.HomeSectionSettings != "{}")
                        settingsDict = _jsonSerializer.DeserializeFromString<Dictionary<string, string>>(tc.HomeSectionSettings) ?? settingsDict;
                }
                catch (Exception swallowed) { /* ignore malformed settings */ PluginLog.Swallowed(swallowed); }

                if (!settingsDict.ContainsKey("SectionType"))
                    settingsDict["SectionType"] = DefaultSectionType(tc);

                FillDefaultCustomName(settingsDict, tc);
                // Schedule status "Keep": the row keeps its title, and a row marked before loses
                // the prefix here (the copies below likewise).
                bool markInactive = scheduledOffTagRow && MarksInactive(config);
                if (markInactive) MarkInactive(settingsDict);
                NormalizePlaylistSectionSettings(settingsDict);

                settingsDict.TryGetValue("SectionType", out var sectionType);

                if (sectionType == "items") AddTopListExclusions(settingsDict, config);

                // Never saved: only the row gets the ranked-collection libraries.
                TopListLibraryVisibility.AddRankedExclusions(settingsDict, tc.HomeSectionLibraryId, rankedLibIds, allLibIds, _jsonSerializer);

                string? resolvedLibraryId = null;
                if (sectionType == "boxset")
                {
                    if (tc.HomeSectionLibraryId == "auto")
                    {
                        if (tc.EnableCollection && !string.IsNullOrEmpty(tc.CollectionName))
                        {
                            var coll = _libraryManager.GetItemList(new InternalItemsQuery
                            {
                                IncludeItemTypes = new[] { "BoxSet" },
                                Name = tc.CollectionName,
                                Recursive = true
                            }).FirstOrDefault();
                            if (coll != null)
                                resolvedLibraryId = coll.InternalId.ToString();
                            else
                                HsWarn(statsList, _hsTagName, _hsDisplayName, $"collection '{tc.CollectionName}' was not found, so the home section could not be created");
                        }
                    }
                    else if (!string.IsNullOrEmpty(tc.HomeSectionLibraryId))
                    {
                        resolvedLibraryId = tc.HomeSectionLibraryId;
                    }

                    if (string.IsNullOrEmpty(resolvedLibraryId))
                    {
                        HsWarn(statsList, _hsTagName, _hsDisplayName, "home section skipped — no collection to show");
                        continue;
                    }
                }

                if (sectionType == "items" && !string.IsNullOrEmpty(tc.Tag))
                {
                    // The anchor keeps the tag (and its id) also when no title has it.
                    if (tc.EnableTag) TagAnchor.Ensure(_libraryManager, _collectionManager, _jsonSerializer, _hsTagName, m => _log.Warn(m));
                    var tagItem = _libraryManager.GetItemList(new InternalItemsQuery
                    {
                        IncludeItemTypes = new[] { "Tag" },
                        Name = _hsTagName,
                        Recursive = true
                    }).FirstOrDefault();
                    // A tag row without its tag would show every title: no row until the tag exists
                    // (also for a source that does not write the tag itself).
                    if (tagItem == null)
                    {
                        HsWarn(statsList, _hsTagName, _hsDisplayName, $"tag '{_hsTagName}' does not exist in the library yet, so the home section was not created or updated");
                        continue;
                    }
                    settingsDict["_queryTagId"] = tagItem.InternalId.ToString();
                }

                var removedUsers = tc.HomeSectionTracked.Where(t => !tc.HomeSectionUserIds.Contains(t.UserId)).ToList();
                foreach (var t in removedUsers)
                {
                    try
                    {
                        var uid = _userManager.GetInternalId(t.UserId);
                        DeleteSectionForUser(uid, t.UserId, t.SectionId, sectionMarker, tc.HomeSectionSettings, cancellationToken, DefaultRowTitle(tc),
                            SourceRowShows(_libraryManager, tc, sectionType ?? "", t.UserId), sectionType);
                    }
                    catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                    tc.HomeSectionTracked.Remove(t);
                    configChanged = true;
                }

                int _hsSynced = 0;
                // Position changed since it was last put into effect: the rows already there move too.
                var _posNow = settingsDict.TryGetValue("_position", out var _posSaved) ? _posSaved ?? "" : "";
                var _posKey = RowPlacement.SourceKey(tc);
                bool _posMove = RowPlacement.ShouldMove(_posKey, _posNow, false);
                int _posMoved = 0;
                if (tc.HomeSectionUserIds.Count > 0)
                    _log.Section($"Home section: {_hsDisplayName}");
                foreach (var userId in tc.HomeSectionUserIds)
                {
                    // Disabled in Emby: their row (and its tracking) stays as it is.
                    if (SkipDisabled(userId)) { _log.Debug($"  {UserName(userId)}: skipped — disabled in Emby (the row is kept)"); continue; }
                    string _hsAction = "created";
                    // A playlist row shows this user's own playlist from the source.
                    string? userLibraryId = resolvedLibraryId;
                    if (sectionType == "playlist")
                    {
                        userLibraryId = PlaylistInternalIdFor(tc, userId);
                        if (userLibraryId == null)
                        {
                            string _nwName = Guid.TryParse(userId, out var _nwG) ? (_userManager.GetUserById(_nwG)?.Name ?? userId) : userId;
                            HsWarn(statsList, _hsTagName, _hsDisplayName, $"no home row for {_nwName}: they have no playlist from this source (tick them on the Playlist tab; or it was not made yet — see the playlist lines above)");
                            continue;
                        }
                    }
                    try
                    {
                        var userInternalId = _userManager.GetInternalId(userId);

                        var tracked = tc.HomeSectionTracked.FirstOrDefault(t => t.UserId == userId);

                        string trackId = sectionMarker;

                        // Hämta alla sektioner en gång — återanvänds för både ID-sökning och markör-fallback
                        var currentSections = _userManager.GetHomeSections(userInternalId, cancellationToken);
                        var allCurrentSections = currentSections?.Sections ?? Array.Empty<ContentSection>();

                        // Our row: 1) by its tracked id, 2) the id is gone (e.g. Copy & Sync made the
                        // user's rows again): the row that shows what this one shows (ShowsSame), 3) none
                        // does: by its title, a row that shows only what is gone (e.g. its collection was
                        // made again with a new id).
                        ContentSection? ownedSection = null;
                        if (tracked != null && !string.IsNullOrEmpty(tracked.SectionId) && !tracked.SectionId.StartsWith("hsc__"))
                            ownedSection = allCurrentSections.FirstOrDefault(s => s.Id == tracked.SectionId);
                        // The fallbacks never take a row another group or top-list owns: two sources
                        // with the same tag or Custom Title for one user would otherwise share (and keep
                        // overwriting) one row. Nor any row on a top-list's library, tracked or not: it
                        // would turn the top-list's row into this source's row.
                        bool _hsMayTake(ContentSection s) => !SectionOwnedElsewhere(config, hsKey, userId, s.Id)
                            && !TopListSyncTask.IsTopListRow(s, topListLibraries);
                        var _hsShows = RowShows(BuildContentSection(_jsonSerializer, settingsDict, userLibraryId));
                        string _hsSaved = string.IsNullOrEmpty(tracked?.SectionId) ? "none" : tracked!.SectionId;
                        if (ownedSection == null && _hsShows.Count > 0)
                        {
                            ownedSection = allCurrentSections.FirstOrDefault(s => ShowsSame(s, sectionType, _hsShows) && _hsMayTake(s));
                            if (ownedSection != null)
                                _log.Debug($"  {UserName(userId)}: row {ownedSection.Id} that shows the same taken over (the saved id {_hsSaved} was gone)");
                        }
                        // 3) Last: by its title, only a row that shows nothing that still exists (ShowsOnlyGone).
                        if (ownedSection == null && settingsDict.TryGetValue("CustomName", out var _hsFallbackName) && !string.IsNullOrWhiteSpace(_hsFallbackName))
                        {
                            ownedSection = allCurrentSections.FirstOrDefault(s => SameTitle(s.CustomName, _hsFallbackName) && _hsMayTake(s)
                                && ShowsOnlyGone(s, _libraryManager));
                            if (ownedSection != null)
                                _log.Debug($"  {UserName(userId)}: row {ownedSection.Id} with the same title that showed what is gone taken over (the saved id {_hsSaved} was gone)");
                        }

                        if (ownedSection != null)
                        {
                            try
                            {
                                // Hämta befintlig sektion som bas — plugin-inställningar appliceras ovanpå utan att nollställa Emby-egna värden
                                var _hsBefore = SectionKey(_jsonSerializer, ownedSection);
                                var updateSection = BuildContentSection(_jsonSerializer, settingsDict, userLibraryId, ownedSection);
                                typeof(ContentSection).GetProperty("Id")?.SetValue(updateSection, ownedSection.Id);
                                if (SectionKey(_jsonSerializer, updateSection) != _hsBefore)
                                {
                                    GentleMode.Unpaced();
                                    _userManager.UpdateHomeSection(userInternalId, updateSection, cancellationToken);
                                    _hsAction = "updated";
                                }
                                else _hsAction = "unchanged";
                                trackId = ownedSection.Id ?? sectionMarker;
                                if (_posMove && MoveToPosition(_userManager, userInternalId, ownedSection.Id ?? "", _posNow, cancellationToken,
                                        tc.HomeSectionUserIds.Where(u => u != userId), settingsDict.TryGetValue("CustomName", out var _movedName) ? _movedName : null))
                                {
                                    _posMoved++;
                                    _hsAction += ", moved to its new position";
                                }
                                goto _hsSectionDone;
                            }
                            catch (Exception ex)
                            {
                                // The row is there: never add a second one. It is tried again on the next sync.
                                string _hsUserName0 = Guid.TryParse(userId, out var _hsGuid0) ? (_userManager.GetUserById(_hsGuid0)?.Name ?? userId) : userId;
                                HsWarn(statsList, _hsTagName, _hsDisplayName, $"home section could not be updated for {_hsUserName0}: {ex.Message}");
                                if (tracked != null) tracked.SectionId = ownedSection.Id ?? sectionMarker;
                                else tc.HomeSectionTracked.Add(new HomeSectionTracking { UserId = userId, SectionId = ownedSection.Id ?? sectionMarker });
                                configChanged = true;
                                continue;
                            }
                        }

                        // Sektion finns inte — skapa ny
                        {
                            var beforeIds = new HashSet<string>(
                                allCurrentSections.Where(s => !string.IsNullOrEmpty(s.Id)).Select(s => s.Id));
                            GentleMode.Unpaced();
                            _userManager.AddHomeSection(userInternalId, BuildContentSection(_jsonSerializer, settingsDict, userLibraryId), cancellationToken);
                            var afterSections = _userManager.GetHomeSections(userInternalId, cancellationToken);
                            var newId = (afterSections?.Sections ?? Array.Empty<ContentSection>())
                                .Where(s => !string.IsNullOrEmpty(s.Id) && !beforeIds.Contains(s.Id))
                                .Select(s => s.Id).FirstOrDefault() ?? "";
                            trackId = !string.IsNullOrEmpty(newId) ? newId : sectionMarker;
                            // Back where it was when it was removed, else at the row's chosen position.
                            if (!string.IsNullOrEmpty(newId) && !RestoreRowPosition(hsKey, userId, userInternalId, newId, cancellationToken))
                                PlaceNewRow(_userManager, userInternalId, newId, settingsDict.TryGetValue("_position", out var _pos) ? _pos : "", cancellationToken,
                                    tc.HomeSectionUserIds.Where(u => u != userId), settingsDict.TryGetValue("CustomName", out var _ownName) ? _ownName : null);
                        }

                        _hsSectionDone:

                        if (tracked != null)
                            tracked.SectionId = trackId;
                        else
                            tc.HomeSectionTracked.Add(new HomeSectionTracking { UserId = userId, SectionId = trackId });

                        configChanged = true;
                        _hsSynced++;
                        if (debug)
                        {
                            string _hsUserName = Guid.TryParse(userId, out var _hsGuid)
                                ? (_userManager.GetUserById(_hsGuid)?.Name ?? userId)
                                : userId;
                            _log.Debug($"  {_hsUserName}: {_hsAction} (section id {trackId})");
                        }
                    }
                    catch (Exception ex)
                    {
                        string _hsUserName2 = Guid.TryParse(userId, out var _hsGuid2)
                            ? (_userManager.GetUserById(_hsGuid2)?.Name ?? userId)
                            : userId;
                        HsWarn(statsList, _hsTagName, _hsDisplayName, $"home section failed for {_hsUserName2}: {ex.Message}");
                    }
                }
                // Copy & Sync copies of this tag row for users who are not on the source: their title
                // follows the source's ([INACTIVE] outside the schedule, the plain title in it), as
                // the rows above. Only the copies Copy & Sync recorded by id (KnownTagRows).
                if (sectionType == "items" && (scheduledOffTagRow || IsTagRow(tc, _jsonSerializer))
                    && settingsDict.TryGetValue("_queryTagId", out var _copyTagId) && !string.IsNullOrEmpty(_copyTagId))
                {
                    int _copies = SetInactiveTitles(config, tc, _copyTagId, markInactive, true, false, cancellationToken);
                    if (_copies > 0) _log.Ok($"{_hsDisplayName}: {(markInactive ? "[INACTIVE] put on" : "[INACTIVE] taken off")} {RunLog.Plural(_copies, "Copy & Sync copy", "Copy & Sync copies")}");
                }

                if (_posMove)
                {
                    RowPlacement.MarkApplied(_posKey, _posNow);
                    if (_posMoved > 0) _log.Ok($"{_hsDisplayName}: row moved to its new position ({PositionLabel(_posNow)}) for {RunLog.Plural(_posMoved, "user")}");
                }
                if (_hsSynced > 0)
                {
                    var _gsS = statsList?.FirstOrDefault(s => s.TagName != null && string.Equals(s.TagName, _hsTagName, StringComparison.OrdinalIgnoreCase));
                    if (_gsS != null) { _gsS.HomeSectionSynced = true; _gsS.HomeSectionUserCount = _hsSynced; }
                    _log.Ok($"{_hsDisplayName}: home section synced for {RunLog.Plural(_hsSynced, "user")}");
                }
                else if (tc.HomeSectionUserIds.Count == 0)
                {
                    HsWarn(statsList, _hsTagName, _hsDisplayName, "home section enabled but no users are selected");
                }
                // Gentle mode: this source's rows for every user are written; the pause comes now.
                GentleMode.UnitDone(cancellationToken);
            }
            GentleMode.UnitDone(cancellationToken);

            // A full run knows every tag row: tags the anchor holds for rows that are gone come off it.
            if (filterTagName == null)
                TagAnchor.Prune(_libraryManager, _jsonSerializer, anchoredTags, m => _log.Warn(m));

            if (configChanged)
            {
                RotatingRow.CarryTracking(config);
                Plugin.Instance.SaveConfiguration();
            }
        }

        // For items-type sections: every top-list library is excluded.
        internal static void AddTopListExclusions(Dictionary<string, string> settings, PluginConfiguration config)
        {
            var topListLibIds = (config.TopLists ?? new System.Collections.Generic.List<TopListHomeSection>())
                .Where(t => !string.IsNullOrEmpty(t.HomeSectionLibraryId) && t.HomeSectionLibraryId != "auto")
                .Select(t => t.HomeSectionLibraryId)
                .ToList();
            if (topListLibIds.Count == 0) return;
            var current = (settings.TryGetValue("_queryExcludeViewIds", out var ev) ? ev : "")
                .Split(new[] { ',' }, StringSplitOptions.RemoveEmptyEntries)
                .Select(s => s.Trim())
                .ToList();
            bool excChanged = false;
            foreach (var id in topListLibIds)
                if (!current.Contains(id, StringComparer.OrdinalIgnoreCase))
                { current.Add(id); excChanged = true; }
            if (excChanged)
            {
                var excStr = string.Join(",", current);
                settings["_queryExcludeViewIds"] = excStr;
                settings["ExcludedFolders"] = excStr;
            }
        }

        // A rotating source's row for each of its users (see RotatingRow): updated in place with what
        // that user may see from the turn on; no row while there is nothing, back at the same place
        // after. Only rows tracked for the source are touched. True when the tracking changed.
        private bool SyncRotatingRow(TagConfig tc, PluginConfiguration config, List<GroupRunStats>? statsList, CancellationToken cancellationToken)
        {
            bool changed = false;
            tc.HomeSectionTracked ??= new List<HomeSectionTracking>();
            tc.HomeSectionUserIds ??= new List<string>();
            var hsKey = GroupKey(tc);
            string tagName = (tc.Tag ?? "").Trim();
            string display = !string.IsNullOrWhiteSpace(tc.Name) ? tc.Name.Trim() : tagName;
            _log.Step($"Home sections — {display}");

            // Removes the user's row. remember: it comes back at the same place.
            bool RemoveRow(HomeSectionTracking t, bool remember)
            {
                var uid = _userManager.GetInternalId(t.UserId);
                var row = RotatingRow.FindRow(_userManager.GetHomeSections(uid, cancellationToken)?.Sections ?? Array.Empty<ContentSection>(), t);
                if (row == null) return false;
                if (remember) RememberRowPosition(hsKey, t.UserId, uid, row.Id, cancellationToken);
                _userManager.DeleteHomeSections(uid, new[] { row.Id }, cancellationToken);
                return true;
            }

            bool inSchedule = tc.Active && IsScheduleActive(tc.ActiveIntervals);
            var items = RotatingRow.Items(tc);
            if (!inSchedule || !tc.EnableHomeSection || items.Count == 0)
            {
                int removed = 0;
                foreach (var t in tc.HomeSectionTracked.ToList())
                {
                    if (SkipDisabled(t.UserId)) continue;
                    try { if (RemoveRow(t, tc.EnableHomeSection)) removed++; }
                    catch (Exception ex) { _log.Warn($"{display}: home section could not be removed: {ex.Message}"); continue; }
                    tc.HomeSectionTracked.Remove(t);
                    changed = true;
                }
                if (removed > 0) _log.Skip($"{display}: home section removed for {RunLog.Plural(removed, "user")} ({(items.Count == 0 ? "no items in its list" : tc.EnableHomeSection ? "inactive or not in schedule" : "no longer set to show a home section")})");
                else if (items.Count == 0 && inSchedule && tc.EnableHomeSection) _log.Skip($"{display}: skipped — no items in its list yet");
                return changed;
            }
            if (!StillWanted(tc))
            {
                _log.Skip($"{display}: home section not synced — the group was deleted or switched off while this run was busy");
                return changed;
            }

            // Users taken off the source.
            foreach (var t in tc.HomeSectionTracked.Where(t => !tc.HomeSectionUserIds.Any(u => HomeSectionSyncTask.NormId(u) == HomeSectionSyncTask.NormId(t.UserId))).ToList())
            {
                try { RemoveRow(t, false); }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                tc.HomeSectionTracked.Remove(t);
                changed = true;
            }

            if (tc.HomeSectionUserIds.Count == 0)
            {
                HsWarn(statsList, tagName, display, "home section enabled but no users are selected");
                return changed;
            }

            var sequence = RotatingRow.Turn(tc, _userManager, _libraryManager, _jsonSerializer);
            var settingsNow = RowPlacement.PositionIn(tc.HomeSectionSettings);
            var posKey = RowPlacement.SourceKey(tc);
            bool posMove = RowPlacement.ShouldMove(posKey, settingsNow, false);
            int synced = 0, hidden = 0;
            var shown = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            _log.Section($"Home section: {display}");
            foreach (var userId in tc.HomeSectionUserIds)
            {
                if (SkipDisabled(userId)) { _log.Debug($"  {UserName(userId)}: skipped — disabled in Emby (the row is kept)"); continue; }
                try
                {
                    var uid = _userManager.GetInternalId(userId);
                    var tracked = tc.HomeSectionTracked.FirstOrDefault(t => HomeSectionSyncTask.NormId(t.UserId) == HomeSectionSyncTask.NormId(userId));
                    var pick = RotatingRow.PickFor(tc, userId, sequence, _userManager, _libraryManager, _jsonSerializer);
                    if (pick == null)
                    {
                        if (tracked != null)
                        {
                            RemoveRow(tracked, true);
                            tc.HomeSectionTracked.Remove(tracked);
                            changed = true;
                        }
                        hidden++;
                        _log.Debug($"  {UserName(userId)}: no row — nothing in the list they may see");
                        continue;
                    }
                    var sections = _userManager.GetHomeSections(uid, cancellationToken)?.Sections ?? Array.Empty<ContentSection>();
                    var owned = RotatingRow.FindRow(sections, tracked);
                    if (owned != null && SectionOwnedElsewhere(config, hsKey, userId, owned.Id)) owned = null;
                    ContentSection written;
                    string sectionId;
                    if (owned != null)
                    {
                        var before = SectionKey(_jsonSerializer, owned);
                        written = RotatingRow.Build(tc, pick, config, _libraryManager, _jsonSerializer, owned);
                        typeof(ContentSection).GetProperty("Id")?.SetValue(written, owned.Id);
                        if (SectionKey(_jsonSerializer, written) != before)
                        {
                            GentleMode.Unpaced();
                            _userManager.UpdateHomeSection(uid, written, cancellationToken);
                        }
                        sectionId = owned.Id;
                        if (posMove) MoveToPosition(_userManager, uid, sectionId, settingsNow, cancellationToken, tc.HomeSectionUserIds.Where(u => u != userId), written.CustomName);
                    }
                    else
                    {
                        written = RotatingRow.Build(tc, pick, config, _libraryManager, _jsonSerializer, null);
                        GentleMode.Unpaced();
                        _userManager.AddHomeSection(uid, written, cancellationToken);
                        sectionId = (_userManager.GetHomeSections(uid, cancellationToken)?.Sections ?? Array.Empty<ContentSection>())
                            .Where(s => !string.IsNullOrEmpty(s.Id) && !sections.Any(b => b.Id == s.Id)).Select(s => s.Id).FirstOrDefault() ?? "";
                        if (sectionId.Length > 0 && !RestoreRowPosition(hsKey, userId, uid, sectionId, cancellationToken))
                            PlaceNewRow(_userManager, uid, sectionId, settingsNow, cancellationToken, tc.HomeSectionUserIds.Where(u => u != userId), written.CustomName);
                    }
                    if (sectionId.Length > 0)
                    {
                        RotatingRow.Track(tc, userId, sectionId, written);
                        changed = true;
                    }
                    synced++;
                    shown[pick.Name] = shown.TryGetValue(pick.Name, out var n) ? n + 1 : 1;
                    _log.Debug($"  {UserName(userId)}: '{written.CustomName}' (section id {sectionId})");
                }
                catch (Exception ex)
                {
                    HsWarn(statsList, tagName, display, $"home section failed for {UserName(userId)}: {ex.Message}");
                }
            }
            if (posMove) RowPlacement.MarkApplied(posKey, settingsNow);
            if (synced > 0)
            {
                var gs = statsList?.FirstOrDefault(s => s.TagName != null && string.Equals(s.TagName, tagName, StringComparison.OrdinalIgnoreCase));
                if (gs != null) { gs.HomeSectionSynced = true; gs.HomeSectionUserCount = synced; }
                _log.Ok($"{display}: home section synced for {RunLog.Plural(synced, "user")}  ·  now showing {string.Join(", ", shown.Select(kv => shown.Count > 1 ? $"{kv.Key} ({kv.Value})" : kv.Key))}");
            }
            if (hidden > 0) _log.Skip($"{display}: no row for {RunLog.Plural(hidden, "user")} — nothing in the list they may see");
            return changed;
        }

        // Is the group still in the saved settings, switched on? A run works on the settings object it
        // started with; a Save on the settings page meanwhile replaces Plugin.Instance.Configuration.
        private static bool StillWanted(TagConfig tc)
        {
            var live = Plugin.Instance?.Configuration;
            if (live?.Tags == null || live.Tags.Contains(tc)) return true;
            var key = GroupKey(tc);
            return live.Tags.Any(t => t.Active && string.Equals(GroupKey(t), key, StringComparison.OrdinalIgnoreCase));
        }

        internal static bool SectionOwnedElsewhere(PluginConfiguration config, TagConfig tc, string userId, string? sectionId)
            => SectionOwnedElsewhere(config, GroupKey(tc), userId, sectionId);

        // A user's home row that another group (not groupKey) or a top-list tracks as its own.
        private static bool SectionOwnedElsewhere(PluginConfiguration config, string groupKey, string userId, string? sectionId)
        {
            if (string.IsNullOrEmpty(sectionId)) return false;
            bool Tracks(List<HomeSectionTracking>? tracked) =>
                tracked?.Any(t => t.SectionId == sectionId && string.Equals(t.UserId, userId, StringComparison.OrdinalIgnoreCase)) == true;
            return (config.Tags ?? new List<TagConfig>()).Any(o => !string.Equals(GroupKey(o), groupKey, StringComparison.OrdinalIgnoreCase) && Tracks(o.HomeSectionTracked))
                || (config.TopLists ?? new List<TopListHomeSection>()).Any(tl => Tracks(tl.HomeSectionTracked));
        }

        // Where a home row was when it was removed (its group made inactive, or a collection /
        // playlist row outside its schedule), per group and user, so it comes back at that place
        // instead of at the bottom: right below the row that was above it (its section id), else
        // at the same index. Plugin data files; the index file predates the anchor file.
        private static readonly object _rowPositionsLock = new object();
        private static Dictionary<string, int>? _rowPositions;
        private static Dictionary<string, string>? _rowAnchors;
        private static string RowPositionsFile => Path.Combine(Plugin.Instance!.DataFolderPath, "home_row_positions.json");
        private static string RowAnchorsFile => Path.Combine(Plugin.Instance!.DataFolderPath, "home_row_anchors.json");
        private const string TopAnchor = "^";

        private static Dictionary<string, int> RowPositions(IJsonSerializer json)
        {
            if (_rowPositions != null) return _rowPositions;
            try
            {
                if (File.Exists(RowPositionsFile))
                    _rowPositions = json.DeserializeFromFile<Dictionary<string, int>>(RowPositionsFile);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return _rowPositions ??= new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        }

        private static Dictionary<string, string> RowAnchors(IJsonSerializer json)
        {
            if (_rowAnchors != null) return _rowAnchors;
            try
            {
                if (File.Exists(RowAnchorsFile))
                    _rowAnchors = json.DeserializeFromFile<Dictionary<string, string>>(RowAnchorsFile);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return _rowAnchors ??= new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        }

        private static void SaveRowPositions(IJsonSerializer json)
        {
            try { json.SerializeToFile(RowPositions(json), RowPositionsFile); } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            try { json.SerializeToFile(RowAnchors(json), RowAnchorsFile); } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        private void RememberRowPosition(string groupKey, string userId, long userInternalId, string sectionId, CancellationToken cancellationToken)
            => RememberRowPosition(_userManager, _jsonSerializer, groupKey, userId, userInternalId, sectionId, cancellationToken);

        private bool RestoreRowPosition(string groupKey, string userId, long userInternalId, string sectionId, CancellationToken cancellationToken)
            => RestoreRowPosition(_userManager, _jsonSerializer, groupKey, userId, userInternalId, sectionId, cancellationToken);

        internal static void RememberRowPosition(IUserManager userManager, IJsonSerializer json, string groupKey, string userId, long userInternalId, string sectionId, CancellationToken cancellationToken)
        {
            try
            {
                if (string.IsNullOrEmpty(sectionId) || sectionId.StartsWith("hsc__")) return;
                var sections = userManager.GetHomeSections(userInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>();
                int index = Array.FindIndex(sections, s => s.Id == sectionId);
                if (index < 0) return;
                var key = groupKey + "\u001F" + userId;
                lock (_rowPositionsLock)
                {
                    RowPositions(json)[key] = index;
                    RowAnchors(json)[key] = index == 0 ? TopAnchor : sections[index - 1].Id ?? "";
                    SaveRowPositions(json);
                }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        /// <summary>Puts a re-created row back where it was; false when no place was remembered.</summary>
        internal static bool RestoreRowPosition(IUserManager userManager, IJsonSerializer json, string groupKey, string userId, long userInternalId, string sectionId, CancellationToken cancellationToken)
        {
            var key = groupKey + "\u001F" + userId;
            int index;
            string? anchor;
            lock (_rowPositionsLock)
            {
                if (!RowPositions(json).TryGetValue(key, out index)) return false;
                RowAnchors(json).TryGetValue(key, out anchor);
            }
            try
            {
                var sections = userManager.GetHomeSections(userInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>();
                var others = sections.Where(s => s.Id != sectionId).ToList();
                // Below the row that was above it, when that row is still there; else the old index.
                int target = anchor == TopAnchor ? 0 : index;
                if (!string.IsNullOrEmpty(anchor) && anchor != TopAnchor)
                {
                    int above = others.FindIndex(s => s.Id == anchor);
                    if (above >= 0) target = above + 1;
                }
                MoveRow(userManager, userInternalId, sectionId, target, sections.Length, cancellationToken);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            lock (_rowPositionsLock)
            {
                RowPositions(json).Remove(key);
                RowAnchors(json).Remove(key);
                SaveRowPositions(json);
            }
            return true;
        }

        // A home row's identity across users (section ids differ per user): its custom title, else
        // its type and library. The settings page offers "After <row>" with the same key.
        // An inactive row keeps its key: the title counts without InactivePrefix.
        // A hidden title (HiddenTitle) counts as no title; such a row is told apart by the tags it
        // shows ("|tag:<ids>"), so two tag rows with hidden titles are two rows (in Copy & Sync and
        // in Position). The page's copy: hseSectionKey in configPage.js.
        internal static string SectionKey(ContentSection s)
        {
            var title = StripInactive(s.CustomName).Trim();
            if (title.Length > 0) return "name:" + title.ToLowerInvariant();
            var tags = string.Join(",", (s.Query?.TagIds ?? Array.Empty<string>()).Where(t => !string.IsNullOrWhiteSpace(t))
                .Select(t => t.Trim()).OrderBy(t => t, StringComparer.Ordinal));
            return "type:" + (s.SectionType ?? "").ToLowerInvariant() + "|" + (s.ParentId ?? "") + (tags.Length > 0 ? "|tag:" + tags : "");
        }

        // The key a Position knows this user's rows by: a rotating source's row by its source (see
        // RotatingRow.PositionKeys), any other row by its SectionKey.
        internal static Func<ContentSection, string> PositionKeysOf(IUserManager userManager, long userInternalId, IEnumerable<ContentSection> sections)
        {
            var rotating = RotatingRow.PositionKeys(userManager, userInternalId, sections);
            return s => !string.IsNullOrEmpty(s.Id) && rotating.TryGetValue(s.Id, out var key) ? key : SectionKey(s);
        }

        // Where a new row goes (HomeSectionSettings "_position"): "" or "bottom" = where Emby puts it
        // (the bottom), "top", "before:<key>" = right above that row, or "after:<key>" = right below
        // it (key: see PositionKeysOf). When this user's home screen does not have that row: next to the nearest
        // row around it (in the order of another of the users who has it) that this user does have —
        // below the nearest one above it for "after" (else at the top), above the nearest one below it
        // for "before" (else at the bottom); at the bottom when none of them has the row.
        internal static void PlaceNewRow(IUserManager userManager, long userInternalId, string sectionId, string position, CancellationToken cancellationToken,
            IEnumerable<string>? referenceUserIds = null, string? ownTitle = null)
        {
            if (string.IsNullOrEmpty(position) || position == "bottom") return;
            try
            {
                var sections = userManager.GetHomeSections(userInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>();
                var target = TargetIndex(userManager, userInternalId, sections, sectionId, position, referenceUserIds, ownTitle, cancellationToken);
                if (target.HasValue) MoveRow(userManager, userInternalId, sectionId, target.Value, sections.Length, cancellationToken);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        /// <summary>Moves a row that is already there to the position (the setting was changed): also
        /// to the bottom for "". A row whose anchor nobody has stays where it is. True when it moved.</summary>
        internal static bool MoveToPosition(IUserManager userManager, long userInternalId, string sectionId, string position, CancellationToken cancellationToken,
            IEnumerable<string>? referenceUserIds = null, string? ownTitle = null)
        {
            try
            {
                var sections = userManager.GetHomeSections(userInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>();
                int current = Array.FindIndex(sections, s => s.Id == sectionId);
                if (current < 0) return false;
                int? target = string.IsNullOrEmpty(position) || position == "bottom" ? sections.Length - 1
                    : TargetIndex(userManager, userInternalId, sections, sectionId, position, referenceUserIds, ownTitle, cancellationToken);
                if (!target.HasValue || target.Value == current) return false;
                userManager.MoveHomeSections(userInternalId, new[] { sectionId }, target.Value, cancellationToken);
                return true;
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return false; }
        }

        // A Position for the log: "bottom", "top", "after 'Continue Watching'".
        internal static string PositionLabel(string? position)
        {
            if (string.IsNullOrEmpty(position) || position == "bottom") return "bottom";
            if (position == "top") return "top";
            bool before = position!.StartsWith("before:", StringComparison.Ordinal);
            if (!before && !position.StartsWith("after:", StringComparison.Ordinal)) return position;
            var key = position.Substring(before ? "before:".Length : "after:".Length);
            var row = key.StartsWith("name:", StringComparison.Ordinal) ? "'" + key.Substring(5) + "'"
                : key.StartsWith("type:", StringComparison.Ordinal) ? key.Substring(5).Split('|')[0] + " row"
                : key.StartsWith(HomeSectionSyncTask.SrcPrefix, StringComparison.Ordinal) ? "rotating source '" + RotatingSourceName(key) + "'" : key;
            return (before ? "before " : "after ") + row;
        }

        // The name in a rotating source's key ("src:<name>/<tag>", each URI-escaped).
        private static string RotatingSourceName(string key)
        {
            var parts = key.Substring(HomeSectionSyncTask.SrcPrefix.Length).Split('/');
            return Uri.UnescapeDataString(parts[0].Length > 0 || parts.Length < 2 ? parts[0] : parts[1]);
        }

        // The index the row gets among the other rows (its final index); null: leave it where it is.
        private static int? TargetIndex(IUserManager userManager, long userInternalId, ContentSection[] sections, string sectionId, string position,
            IEnumerable<string>? referenceUserIds, string? ownTitle, CancellationToken cancellationToken)
        {
            if (position == "top") return 0;
            bool before = position.StartsWith("before:", StringComparison.Ordinal);
            if (!before && !position.StartsWith("after:", StringComparison.Ordinal)) return null;
            var anchor = position.Substring(before ? "before:".Length : "after:".Length);
            var others = sections.Where(s => s.Id != sectionId).ToList();
            var keyOf = PositionKeysOf(userManager, userInternalId, sections);
            int at = others.FindIndex(s => keyOf(s) == anchor);
            if (at >= 0) return before ? at : at + 1;
            var near = RowKeysNear(userManager, anchor, before, referenceUserIds, ownTitle, cancellationToken);
            if (near == null) return null;
            foreach (var key in near)
            {
                int found = others.FindIndex(s => keyOf(s) == key);
                if (found >= 0) return before ? found : found + 1;
            }
            // None of the rows around it: "after" goes to the top, "before" to the bottom.
            return before ? (int?)null : 0;
        }

        // The keys of the rows next to the anchor row, nearest first — those above it for "after",
        // those below it for "before" — on the home screen of the first reference user who has that
        // row (the row being placed left out); null when none has it.
        private static List<string>? RowKeysNear(IUserManager userManager, string anchor, bool below, IEnumerable<string>? referenceUserIds, string? ownTitle, CancellationToken cancellationToken)
        {
            if (referenceUserIds == null) return null;
            string? ownKey = string.IsNullOrWhiteSpace(ownTitle) ? null : "name:" + StripInactive(ownTitle).Trim().ToLowerInvariant();
            foreach (var userId in referenceUserIds)
            {
                try
                {
                    var uid = userManager.GetInternalId(userId);
                    var sections = userManager.GetHomeSections(uid, cancellationToken)?.Sections ?? Array.Empty<ContentSection>();
                    var keys = sections.Select(PositionKeysOf(userManager, uid, sections)).Where(k => k != ownKey).ToList();
                    int at = keys.IndexOf(anchor);
                    if (at < 0) continue;
                    if (below) return keys.Skip(at + 1).ToList();
                    var above = keys.Take(at).ToList();
                    above.Reverse();
                    return above;
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
            return null;
        }

        private static void MoveRow(IUserManager userManager, long userInternalId, string sectionId, int target, int count, CancellationToken cancellationToken)
        {
            // A new row is already last: nothing to move when the target is the end.
            if (count > 0 && target < count - 1)
                userManager.MoveHomeSections(userInternalId, new[] { sectionId }, target, cancellationToken);
        }

        // The row type a source's home section uses when none is saved.
        internal static string DefaultSectionType(TagConfig tc)
            => (tc.EnableCollection && !string.IsNullOrEmpty(tc.CollectionName)) ? "boxset"
                : !tc.EnableTag && tc.EnablePlaylist ? "playlist" : "items";

        // A home row that shows the source's tag (Dynamic Media), not its collection or playlist.
        internal static bool IsTagRow(TagConfig tc, IJsonSerializer json)
        {
            var st = "";
            try
            {
                var s = json.DeserializeFromString<Dictionary<string, string>>(string.IsNullOrEmpty(tc.HomeSectionSettings) ? "{}" : tc.HomeSectionSettings);
                if (s != null) s.TryGetValue("SectionType", out st);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            if (string.IsNullOrEmpty(st)) st = DefaultSectionType(tc);
            return st == "items" && tc.EnableTag && !string.IsNullOrWhiteSpace(tc.Tag);
        }

        // The title of a tag row outside its schedule starts with this, so it stands out in the home
        // screen settings (the row itself is empty and hidden).
        internal const string InactivePrefix = "[INACTIVE] ";

        internal static string StripInactive(string? title)
            => title != null && title.StartsWith(InactivePrefix, StringComparison.OrdinalIgnoreCase) ? title.Substring(InactivePrefix.Length) : title ?? "";

        // Settings > Home screen > Schedule status: does a tag row outside its schedule get
        // InactivePrefix? Only "Keep" says no (the title never changes, owner 2026-12-21).
        internal static bool MarksInactive(PluginConfiguration? config)
            => !string.Equals((config?.InactiveRowTitle ?? "").Trim(), "Keep", StringComparison.OrdinalIgnoreCase);

        // The title a group's row is written with: the pre-filled one when empty, with InactivePrefix
        // for a tag row outside its schedule (as the sync sets it, see MarksInactive). Not while titles
        // still have the tag: a Save that moves a source out of its schedule only writes the row, the next
        // run (Schedule Switch, within 15 minutes) takes the tags off and then marks it. "[INACTIVE]" never
        // shows with titles (owner 2026-11-14, this way in closed 2026-12-28).
        internal static void ApplyRowTitle(Dictionary<string, string> settings, TagConfig tc, IJsonSerializer json, PluginConfiguration? config, ILibraryManager libraryManager)
        {
            FillDefaultCustomName(settings, tc);
            if (MarksInactive(config) && tc.Active && !IsScheduleActive(tc.ActiveIntervals, RunGate.ScheduleNow) && IsTagRow(tc, json)
                && !TagHasTitles(libraryManager, json, tc.Tag))
                MarkInactive(settings);
        }

        // Whether anything in the library has the tag, except the collection that keeps it alive (TagAnchor).
        private static bool TagHasTitles(ILibraryManager libraryManager, IJsonSerializer json, string? tag)
        {
            var tagItem = libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Tag" }, Name = (tag ?? "").Trim(), Recursive = true }).FirstOrDefault();
            if (tagItem == null) return false;
            return libraryManager.GetItemList(new InternalItemsQuery
            {
                Recursive = true,
                IncludeItemTypes = new[] { "Movie", "Series", "Season", "Episode", "BoxSet" },   // what a run takes the tag off
                TagIds = new[] { tagItem.InternalId },
                Limit = 2
            }).Any(i => !TagAnchor.IsAnchor(i, json));
        }

        // A hidden title (HiddenTitle) gets the prefix too: the row is empty and Emby hides it, and in
        // the home screen settings it reads "[INACTIVE]".
        internal static void MarkInactive(Dictionary<string, string> settings)
        {
            if (settings.TryGetValue("CustomName", out var cn) && !string.IsNullOrEmpty(cn))
                settings["CustomName"] = InactivePrefix + StripInactive(cn);
        }

        // The row's title with InactivePrefix put on (inactive) or taken off; null when it already is so.
        internal static string? InactiveTitle(string? title, bool inactive)
        {
            if (string.IsNullOrEmpty(title)) return null;
            var want = inactive ? InactivePrefix + StripInactive(title) : StripInactive(title);
            return string.Equals(want, title, StringComparison.Ordinal) ? null : want;
        }

        // The rows of a tag row's source that HSC knows by id, per user: the source's tracked rows,
        // and the rows Copy & Sync copied to users who are not on the source (HomeSyncAdditions
        // "row" with the row's id; older records without an id are not known this way).
        private static List<(string UserId, string SectionId, bool Copy)> KnownTagRows(PluginConfiguration config, TagConfig tc)
        {
            var rows = new List<(string, string, bool)>();
            foreach (var t in tc.HomeSectionTracked ?? new List<HomeSectionTracking>())
                if (!string.IsNullOrEmpty(t.SectionId) && !t.SectionId.StartsWith("hsc__"))
                    rows.Add((t.UserId, t.SectionId, false));
            var key = HomeSectionSyncTask.SourceKey(tc.Name, tc.Tag);
            foreach (var a in config.HomeSyncAdditions ?? new List<HomeSyncAddition>())
                if (a.List == HomeSyncAddition.Row && !string.IsNullOrEmpty(a.SectionId) && !string.IsNullOrEmpty(a.UserId)
                    && string.Equals(a.Key, key, StringComparison.OrdinalIgnoreCase))
                    rows.Add((a.UserId, a.SectionId, true));
            return rows;
        }

        // Puts InactivePrefix on (inactive) or off the known rows of a tag row's source (KnownTagRows),
        // only the title, and only on a row that still shows the source's tag (tagId). Disabled users
        // are left alone. onlyCopies: the source's own rows are written by ManageHomeSections itself.
        // Returns how many rows changed (or would, in dry run).
        private int SetInactiveTitles(PluginConfiguration config, TagConfig tc, string tagId, bool inactive, bool onlyCopies, bool dryRun, CancellationToken cancellationToken)
        {
            int n = 0;
            string display = !string.IsNullOrWhiteSpace(tc.Name) ? tc.Name.Trim() : (tc.Tag ?? "").Trim();
            var tagKey = tagId.Replace("-", "");
            foreach (var (userId, sectionId, copy) in KnownTagRows(config, tc))
            {
                if (onlyCopies && !copy) continue;
                if (SkipDisabled(userId)) continue;
                try
                {
                    var uid = _userManager.GetInternalId(userId);
                    var row = (_userManager.GetHomeSections(uid, cancellationToken)?.Sections ?? Array.Empty<ContentSection>())
                        .FirstOrDefault(s => s.Id == sectionId);
                    if (row == null || !string.Equals(row.SectionType ?? "", "items", StringComparison.OrdinalIgnoreCase) || !RowShows(row).Contains(tagKey)) continue;
                    var title = InactiveTitle(row.CustomName, inactive);
                    if (title == null) continue;
                    n++;
                    if (dryRun) { _log.Debug($"  [Dry run] {UserName(userId)}: '{row.CustomName}' would be titled '{title}'{(copy ? " (Copy & Sync copy)" : "")}"); continue; }
                    row.CustomName = title;
                    GentleMode.Unpaced();
                    _userManager.UpdateHomeSection(uid, row, cancellationToken);
                    _log.Debug($"  {UserName(userId)}: row titled '{title}'{(copy ? " (Copy & Sync copy)" : "")}");
                }
                catch (Exception ex) { _log.Warn($"{display}: the title of a home section could not be {(inactive ? "marked [INACTIVE]" : "restored")}: {ex.Message}"); }
            }
            return n;
        }

        // Before the tags go on the titles: a tag row whose source is in schedule again loses
        // InactivePrefix first, on the source's rows and its Copy & Sync copies. Else the row shows its
        // titles under "[INACTIVE] …" until the home sections step at the end of the run (long in
        // Gentle mode). ManageHomeSections still writes the rows as usual afterwards. filterTagName:
        // Run Group (only that tag's sources). Never in Preview.
        private void RestoreInactiveTitlesFirst(PluginConfiguration config, bool dryRun, CancellationToken cancellationToken, string? filterTagName = null)
        {
            if (_preview != null) return;
            int n = 0;
            var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var tc in config.Tags)
            {
                if (filterTagName != null && !string.Equals(tc.Tag?.Trim(), filterTagName, StringComparison.OrdinalIgnoreCase)) continue;
                if (RotatingRow.Is(tc) || !tc.Active || !SourceTopLists.PlainRow(tc) || !IsScheduleActive(tc.ActiveIntervals) || !IsTagRow(tc, _jsonSerializer)) continue;
                // The first flat entry of a source holds its tracking (see ManageHomeSections).
                if (!seen.Add(GroupKey(tc))) continue;
                var tagItem = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Tag" }, Name = (tc.Tag ?? "").Trim(), Recursive = true }).FirstOrDefault();
                if (tagItem == null) continue;
                n += SetInactiveTitles(config, tc, tagItem.InternalId.ToString(), false, false, dryRun, cancellationToken);
                GentleMode.UnitDone(cancellationToken);
            }
            if (n > 0) _log.Info(dryRun ? $"  Dry run — [INACTIVE] would be taken off {RunLog.Plural(n, "home section")} (back in schedule)"
                                        : $"  [INACTIVE] taken off {RunLog.Plural(n, "home section")} (back in schedule)");
        }

        // Same row title, with or without InactivePrefix. A hidden title (HiddenTitle) or an empty
        // one is never the same as anything: every row with a hidden title has the same one.
        internal static bool SameTitle(string? a, string? b)
        {
            var x = StripInactive(a).Trim();
            var y = StripInactive(b).Trim();
            return x.Length > 0 && y.Length > 0 && string.Equals(x, y, StringComparison.OrdinalIgnoreCase);
        }

        // What a row shows: the tag ids it filters on (Query.TagIds) and its parent (ParentId: a
        // collection, a playlist, a library), ids without dashes.
        internal static HashSet<string> RowShows(ContentSection s)
        {
            var ids = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var t in s.Query?.TagIds ?? Array.Empty<string>()) if (!string.IsNullOrWhiteSpace(t)) ids.Add(t.Trim().Replace("-", ""));
            if (!string.IsNullOrWhiteSpace(s.ParentId)) ids.Add(s.ParentId.Trim().Replace("-", ""));
            return ids;
        }

        // A row of the same type that shows any of these ids (see RowShows). How a source's row is
        // found when its tracked id is gone: by what it shows, not by its title, since several rows
        // can have the same title (or a hidden one). A row a user made by hand that shows exactly
        // the same tag or collection is taken for the source's row (the owner's decision, 2026-11-12).
        internal static bool ShowsSame(ContentSection s, string? sectionType, ICollection<string>? shows)
            => shows != null && shows.Count > 0 && !string.IsNullOrEmpty(s.Id)
               && string.Equals(s.SectionType ?? "", sectionType ?? "", StringComparison.OrdinalIgnoreCase)
               && RowShows(s).Overlaps(shows);

        // A row that shows only what is no longer there: it shows something (RowShows) and none of it
        // exists (a collection or playlist made again with a new id, a tag that is gone). Only such a
        // row may be found by its title (the last step, after the tracked id and ShowsSame): a row
        // that shows something that exists, e.g. a user's own row with the same title, never is.
        internal static bool ShowsOnlyGone(ContentSection s, ILibraryManager lm)
        {
            var ids = RowShows(s);
            if (ids.Count == 0) return false;
            foreach (var id in ids)
            {
                try
                {
                    // An id that is neither a Guid nor an internal id counts as there.
                    if (Guid.TryParse(id, out var g) ? lm.GetItemById(g) != null
                        : !long.TryParse(id, out var l) || lm.GetItemById(l) != null)
                        return false;
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return false; }
            }
            return true;
        }

        // What a source's row shows for one user (see RowShows), worked out from the source: a tag
        // row its tag, a collection row its collection, a playlist row the user's own playlist.
        // Empty when it is not known (e.g. the tag or collection does not exist).
        internal static HashSet<string> SourceRowShows(ILibraryManager lm, string? sectionType, string? tag, string? collectionName,
            string? homeSectionLibraryId, string? playlistId)
        {
            var ids = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            string Inv(long id) => id.ToString(System.Globalization.CultureInfo.InvariantCulture);
            try
            {
                if (sectionType == "items" && !string.IsNullOrWhiteSpace(tag))
                {
                    var tagItem = lm.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Tag" }, Name = tag!.Trim(), Recursive = true }).FirstOrDefault();
                    if (tagItem != null) ids.Add(Inv(tagItem.InternalId));
                }
                else if (sectionType == "boxset")
                {
                    if (!string.IsNullOrWhiteSpace(homeSectionLibraryId) && homeSectionLibraryId != "auto")
                        ids.Add(homeSectionLibraryId!.Trim().Replace("-", ""));
                    else if (!string.IsNullOrWhiteSpace(collectionName))
                    {
                        var coll = lm.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = collectionName, Recursive = true }).FirstOrDefault();
                        if (coll != null) { ids.Add(Inv(coll.InternalId)); ids.Add(coll.Id.ToString("N")); }
                    }
                }
                else if (sectionType == "playlist" && Guid.TryParse(playlistId, out var g))
                {
                    var pl = ItemLookup.ByGuid(lm, g);
                    if (pl != null && pl.GetType().Name.Contains("Playlist")) { ids.Add(Inv(pl.InternalId)); ids.Add(pl.Id.ToString("N")); }
                }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return ids;
        }

        internal static HashSet<string> SourceRowShows(ILibraryManager lm, TagConfig tc, string sectionType, string userId)
            => SourceRowShows(lm, sectionType, tc.Tag, tc.EnableCollection ? tc.CollectionName : null, tc.HomeSectionLibraryId,
                tc.PlaylistMappings?.FirstOrDefault(m => string.Equals(m.UserId, userId, StringComparison.OrdinalIgnoreCase))?.PlaylistId);

        // The row type of a source's row: the saved one, else DefaultSectionType.
        internal static string SectionTypeOf(TagConfig tc, IJsonSerializer json)
        {
            var st = "";
            try
            {
                var s = json.DeserializeFromString<Dictionary<string, string>>(string.IsNullOrEmpty(tc.HomeSectionSettings) ? "{}" : tc.HomeSectionSettings);
                if (s != null) s.TryGetValue("SectionType", out st);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return string.IsNullOrEmpty(st) ? DefaultSectionType(tc) : st!;
        }

        // Removes a group's row for one user: by its tracked id, else (the id is gone, e.g. Copy & Sync
        // re-created the user's rows with new ids) by its marker, else by what it shows (shows +
        // sectionType, see ShowsSame), else by its title, only rows that show what is gone
        // (ShowsOnlyGone). True when a row was removed. Never a top-list's row: not one a top-list tracks, and by marker, content
        // or title never a row on a top-list's library either. Never a row another group tracks.
        private bool DeleteSectionForUser(long userInternalId, string userId, string sectionId, string sectionMarker, string settingsJson, CancellationToken cancellationToken, string? defaultTitle = null,
            ICollection<string>? shows = null, string? sectionType = null)
        {
            ContentSection[]? allSections = null;
            try { allSections = _userManager.GetHomeSections(userInternalId, cancellationToken)?.Sections ?? Array.Empty<ContentSection>(); }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }

            var cfg = Plugin.Instance?.Configuration;
            var topListTracked = new HashSet<string>(
                (cfg?.TopLists ?? new List<TopListHomeSection>()).SelectMany(t => t.HomeSectionTracked ?? new List<HomeSectionTracking>())
                    .Select(t => t.SectionId).Where(id => !string.IsNullOrEmpty(id)));

            bool realId = !string.IsNullOrEmpty(sectionId) && !sectionId.StartsWith("hsc__");
            if (realId && (allSections == null || allSections.Any(s => s.Id == sectionId)))
            {
                if (topListTracked.Contains(sectionId))
                {
                    _log.Debug($"  {UserName(userId)}: row {sectionId} kept — it is a top-list's row");
                    return false;
                }
                _userManager.DeleteHomeSections(userInternalId, new[] { sectionId }, cancellationToken);
                return true;
            }
            if (allSections == null) return false;

            var topListLibs = TopListSyncTask.TopListLibraryIds(cfg, _libraryManager);
            bool IsTopListRow(ContentSection s) => topListTracked.Contains(s.Id ?? "") || TopListSyncTask.IsTopListRow(s, topListLibs);

            var marker = (!string.IsNullOrEmpty(sectionId) && sectionId.StartsWith("hsc__")) ? sectionId : sectionMarker;
            if (!string.IsNullOrEmpty(marker))
            {
                var markerIds = allSections
                    .Where(s => s.Subtitle == marker && !string.IsNullOrEmpty(s.Id) && !IsTopListRow(s))
                    .Select(s => s.Id).ToArray();
                if (markerIds.Length > 0)
                {
                    _userManager.DeleteHomeSections(userInternalId, markerIds, cancellationToken);
                    _log.Debug($"  {UserName(userId)}: {RunLog.Plural(markerIds.Length, "row")} removed by marker '{marker}' (the saved id {(realId ? sectionId : "-")} was gone)");
                    return true;
                }
            }

            // Never a row another group tracks (same content or title, different source).
            var trackedIds = new HashSet<string>(
                (cfg?.Tags ?? new List<TagConfig>()).SelectMany(t => t.HomeSectionTracked ?? new List<HomeSectionTracking>())
                    .Select(t => t.SectionId).Where(id => !string.IsNullOrEmpty(id) && id != sectionId));

            if (shows != null && shows.Count > 0)
            {
                var byContent = allSections
                    .Where(s => ShowsSame(s, sectionType, shows) && !trackedIds.Contains(s.Id) && !IsTopListRow(s))
                    .Select(s => s.Id).ToArray();
                if (byContent.Length > 0)
                {
                    _userManager.DeleteHomeSections(userInternalId, byContent, cancellationToken);
                    _log.Debug($"  {UserName(userId)}: {RunLog.Plural(byContent.Length, "row")} removed by what it shows (the saved id {(realId ? sectionId : "-")} was gone)");
                    return true;
                }
            }

            // Last: by its title, only rows that show nothing that still exists (ShowsOnlyGone), so a
            // row a user made with the same title is never removed.

            try
            {
                var hint = _jsonSerializer.DeserializeFromString<Dictionary<string, string>>(settingsJson ?? "{}");
                var cn = hint != null && hint.TryGetValue("CustomName", out var savedName) ? savedName : "";
                // An empty saved title: the row was written with the default one (FillDefaultCustomName).
                // A hidden title is never searched for (SameTitle).
                if (string.IsNullOrWhiteSpace(cn) && !IsTitleHidden(hint)) cn = defaultTitle ?? "";
                if (!string.IsNullOrWhiteSpace(cn))
                {
                    var sameTitle = allSections.Where(s => SameTitle(s.CustomName, cn) && !string.IsNullOrEmpty(s.Id)).ToList();
                    foreach (var s in sameTitle.Where(IsTopListRow))
                        _log.Debug($"  {UserName(userId)}: '{s.CustomName}' ({s.Id}) kept — a top-list's row with the same title");
                    var fallbackIds = sameTitle
                        .Where(s => !trackedIds.Contains(s.Id) && !IsTopListRow(s) && ShowsOnlyGone(s, _libraryManager))
                        .Select(s => s.Id).ToArray();
                    if (fallbackIds.Length > 0)
                    {
                        _userManager.DeleteHomeSections(userInternalId, fallbackIds, cancellationToken);
                        _log.Debug($"  {UserName(userId)}: {RunLog.Plural(fallbackIds.Length, "row")} '{cn}' removed by title (the saved id {(realId ? sectionId : "-")} was gone)");
                        return true;
                    }
                }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return false;
        }

        private string UserName(string userId)
            => Guid.TryParse(userId, out var g) ? (_userManager.GetUserById(g)?.Name ?? userId) : userId;

        // Returns true when this entry is a LocalCollection home section with media type = Collections.
        // Used to decide that only the BoxSet itself (not its items) should receive the tag.
        // Tags this plugin writes onto items (some entry of the group has tagging on). A group's
        // Tag: criteria must not see its own output tag, or an item that got it once keeps
        // matching its own rule forever (e.g. tag "zzrow-musicals" + Tag:contains:Musicals).
        private HashSet<string> _writtenTags = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        // Users disabled in Emby, read at the start of each run: left out of everything done per user
        // (see UserStatus). Null outside a run.
        private UserStatus? _userStatus;
        private bool SkipDisabled(string userId) => _userStatus?.Skip(userId) == true;

        private HashSet<string> BuildWrittenTags(PluginConfiguration config) => new HashSet<string>(
            (config.Tags ?? new List<TagConfig>())
                .Where(t => !string.IsNullOrWhiteSpace(t.Tag) && t.EnableTag && !t.OnlyCollection && !IsBoxSetHomeSectionEntry(t))
                .SelectMany(t => t.AllTags()),
            StringComparer.OrdinalIgnoreCase);

        private bool IsBoxSetHomeSectionEntry(TagConfig tc)
        {
            if (!tc.EnableHomeSection || tc.SourceType != "LocalCollection" || string.IsNullOrEmpty(tc.LocalSourceId)) return false;
            var sd = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            try { sd = _jsonSerializer.DeserializeFromString<Dictionary<string, string>>(tc.HomeSectionSettings ?? "{}") ?? sd; } catch { return false; }
            if (!sd.TryGetValue("ItemTypes", out var itJson) || string.IsNullOrEmpty(itJson)) return false;
            string[] it;
            try { it = _jsonSerializer.DeserializeFromString<string[]>(itJson) ?? Array.Empty<string>(); }
            catch { it = itJson.Split(',').Select(s => s.Trim()).Where(s => s.Length > 0).ToArray(); }
            return it.Any(t => string.Equals(t, "BoxSet", StringComparison.OrdinalIgnoreCase));
        }

        // Returns true if the target BoxSet was found (and tagged if needed), false if not found.
        private bool ApplyTagToSourceBoxSet(TagConfig tc, string tagName, bool dryRun, CancellationToken cancellationToken)
        {
            // Only ADDS the tag to the target BoxSet. Removal of stale tags is handled by CleanupBoxSetTags
            // after all entries have run, so multiple entries sharing the same tag don't undo each other.
            if (!IsBoxSetHomeSectionEntry(tc) || string.IsNullOrEmpty(tagName)) return false;

            var allBoxSets = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Recursive = true });
            var target = allBoxSets.FirstOrDefault(b => string.Equals(b.Name, tc.LocalSourceId, StringComparison.OrdinalIgnoreCase));
            if (target == null) { _log.Debug($"  Collection '{tc.LocalSourceId}' not found in library — cannot tag it"); return false; }

            var hasTag = (target.Tags ?? Array.Empty<string>()).Any(t => string.Equals(t, tagName, StringComparison.OrdinalIgnoreCase));
            if (!hasTag)
            {
                target.AddTag(tagName);
                if (!dryRun)
                {
                    try { _libraryManager.UpdateItem(target, target.Parent, ItemUpdateType.MetadataEdit, null); }
                    catch (Exception ex) { _log.Warn($"Could not save tag on collection '{target.Name}': {ex.Message}"); }
                }
                _log.Debug($"  Collection '{target.Name}' {(dryRun ? "would be tagged" : "tagged")} with '{tagName}'");
            }
            else
            {
                _log.Debug($"  Collection '{target.Name}' already has tag '{tagName}'");
            }
            return true;
        }

        private void CleanupDisabledPlaylists(PluginConfiguration config, bool dryRun)
        {
            bool configChanged = false;
            foreach (var tc in config.Tags ?? new List<TagConfig>())
            {
                if (NormalizeNextWatch(tc)) configChanged = true;
                if (tc.PlaylistMappings == null || tc.PlaylistMappings.Count == 0) continue;

                bool isGroupActive = tc.Active && IsScheduleActive(tc.ActiveIntervals);

                if (!tc.EnablePlaylist || !isGroupActive)
                {
                    // Delete all playlists for this group (disabled or inactive)
                    foreach (var mapping in tc.PlaylistMappings.ToList())
                    {
                        if (!string.IsNullOrEmpty(mapping.PlaylistId) && Guid.TryParse(mapping.PlaylistId, out var guid))
                        {
                            var pl = ItemLookup.ByGuid(_libraryManager, guid);
                            if (pl != null && !dryRun)
                            {
                                try { DeletePlaylist(pl); }
                                catch (Exception ex) { _log.Warn($"Playlist '{pl.Name}' could not be removed: {ex.Message}"); }
                            }
                        }
                    }
                    if (!dryRun) tc.PlaylistMappings.Clear();
                    configChanged = true;
                    _log.Skip($"Playlists for '{tc.Name ?? tc.Tag}' {(dryRun ? "would be removed" : "removed")} (group is {(tc.EnablePlaylist ? "inactive or not in schedule" : "no longer set to create playlists")})");
                }
                else
                {
                    // Delete playlists for users that have been unchecked from PlaylistUserIds
                    var activeUserIds = new HashSet<string>(tc.PlaylistUserIds ?? new List<string>(), StringComparer.OrdinalIgnoreCase);
                    var orphans = tc.PlaylistMappings.Where(m => !activeUserIds.Contains(m.UserId)).ToList();
                    foreach (var orphan in orphans)
                    {
                        if (!string.IsNullOrEmpty(orphan.PlaylistId) && Guid.TryParse(orphan.PlaylistId, out var guid))
                        {
                            var pl = ItemLookup.ByGuid(_libraryManager, guid);
                            if (pl != null && !dryRun)
                            {
                                try { DeletePlaylist(pl); }
                                catch (Exception ex) { _log.Warn($"Playlist '{pl.Name}' could not be removed: {ex.Message}"); }
                            }
                        }
                        if (!dryRun) tc.PlaylistMappings.Remove(orphan);
                        configChanged = true;
                        string _orphanUser = Guid.TryParse(orphan.UserId, out var _orphanGuid) ? (_userManager.GetUserById(_orphanGuid)?.Name ?? orphan.UserId) : orphan.UserId;
                        _log.Skip($"Playlist for '{tc.Name ?? tc.Tag}' {(dryRun ? "would be removed" : "removed")} for {_orphanUser} (user no longer selected)");
                    }
                }
            }
            if (configChanged && !dryRun)
                Plugin.Instance?.SaveConfiguration();
        }

        // Runs once per full/single run — removes the BoxSet tag from any BoxSet that is no longer a target,
        // and adds it to any that should have it. Handles multiple entries sharing the same tag correctly.
        private int CleanupBoxSetTags(PluginConfiguration config, bool dryRun, CancellationToken cancellationToken)
        {
            // activeTags: for each tag, which BoxSet names should currently have it
            var activeTags = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);
            // allHseTags: every tag managed by any BoxSet-HSE entry (to know what to clean up)
            var allHseTags = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

            foreach (var tc in config.Tags)
            {
                if (!IsBoxSetHomeSectionEntry(tc) || string.IsNullOrEmpty(tc.Tag)) continue;
                allHseTags.Add(tc.Tag);
                // Outside its schedule the collection loses the tag, like titles do.
                if (tc.Active && IsScheduleActive(tc.ActiveIntervals) && !string.IsNullOrEmpty(tc.LocalSourceId))
                {
                    if (!activeTags.ContainsKey(tc.Tag))
                        activeTags[tc.Tag] = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                    activeTags[tc.Tag].Add(tc.LocalSourceId);
                }
            }

            // Custom tag on collection: on the collection the group creates. Only HSC's own collections
            // lose such a tag (a collection made by hand may carry the same tag on purpose). The
            // history keeps a tag that was switched off or renamed until it has been taken off.
            var customTags = new HashSet<string>(LoadFileHistory(CollectionTagHistoryFile), StringComparer.OrdinalIgnoreCase);
            var configuredCustom = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var hscCollections = new HashSet<string>(LoadFileHistory("homescreencompanion_collections.txt"), StringComparer.OrdinalIgnoreCase);
            foreach (var tc in config.Tags)
            {
                if (tc.EnableCollection && !string.IsNullOrWhiteSpace(tc.Tag))
                    hscCollections.Add(CollectionNameOf(tc));
                if (string.IsNullOrWhiteSpace(tc.Tag)) continue;
                var cts = tc.ActiveCollectionTags();
                configuredCustom.UnionWith(cts);
                if (!tc.Active || !IsScheduleActive(tc.ActiveIntervals)) continue;
                foreach (var ct in cts)
                {
                    if (!activeTags.ContainsKey(ct)) activeTags[ct] = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                    activeTags[ct].Add(CollectionNameOf(tc));
                }
            }
            customTags.UnionWith(configuredCustom);

            if (allHseTags.Count == 0 && customTags.Count == 0) return 0;

            int removed = 0;
            bool incomplete = false;   // a collection could not be updated: its old custom tags are kept in the history
            // A collection with a source's name that HSC did not make (CollectionOwnership) gets no custom tag.
            var createdIds = CollectionOwnership.CreatedIds(_libraryManager);
            var importedNames = RecordImportedCollections(config);
            var allBoxSets = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Recursive = true });
            foreach (var boxSet in allBoxSets)
            {
                if (TagAnchor.IsAnchor(boxSet, _jsonSerializer)) continue;   // holds the tag rows' tags
                var toAdd = new List<string>();
                var toRemove = new List<string>();
                bool hscOwn = hscCollections.Contains(boxSet.Name ?? "")
                    && (createdIds.Contains(boxSet.InternalId) || importedNames.Contains(boxSet.Name ?? ""));
                foreach (var tagName in allHseTags.Concat(customTags).Distinct(StringComparer.OrdinalIgnoreCase))
                {
                    if (!allHseTags.Contains(tagName) && !hscOwn) continue;
                    var hasTag    = (boxSet.Tags ?? Array.Empty<string>()).Any(t => string.Equals(t, tagName, StringComparison.OrdinalIgnoreCase));
                    activeTags.TryGetValue(tagName, out var targets);
                    var shouldHave = targets != null && targets.Any(n => string.Equals(n, boxSet.Name, StringComparison.OrdinalIgnoreCase));
                    if (shouldHave == hasTag) continue;
                    if (shouldHave) toAdd.Add(tagName); else toRemove.Add(tagName);
                }
                removed += toRemove.Count;
                // A dry run only counts: the collection (a cached item) is not touched.
                if (dryRun || (toAdd.Count == 0 && toRemove.Count == 0)) continue;
                foreach (var t in toAdd) boxSet.AddTag(t);
                foreach (var t in toRemove) boxSet.RemoveTag(t);
                try { _libraryManager.UpdateItem(boxSet, boxSet.Parent, ItemUpdateType.MetadataEdit, null); }
                catch (Exception ex) { incomplete = true; _log.Warn($"Could not update tags on collection '{boxSet.Name}': {ex.Message}"); }
            }
            // A tag switched off or renamed stays in the history until every collection has lost it.
            if (!dryRun) SaveFileHistory(CollectionTagHistoryFile, (incomplete ? customTags : configuredCustom).ToList());
            return removed;
        }

        private const string CollectionTagHistoryFile = "homescreencompanion_collection_tags.txt";
        private const string PlaylistTagHistoryFile = "homescreencompanion_playlist_tags.txt";

        // Custom tag on playlist: put on every playlist the group made (PlaylistMappings), and taken
        // off them when it is switched off or renamed. Only HSC's own playlists are touched.
        private int SyncPlaylistTags(PluginConfiguration config, bool dryRun)
        {
            var managed = new HashSet<string>(LoadFileHistory(PlaylistTagHistoryFile), StringComparer.OrdinalIgnoreCase);
            var configured = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var tc in config.Tags ?? new List<TagConfig>())
                configured.UnionWith(tc.ActivePlaylistTags());
            managed.UnionWith(configured);
            int changed = 0;
            bool incomplete = false;   // a playlist could not be read or updated: old tags stay in the history
            if (managed.Count > 0)
            {
                foreach (var tc in config.Tags ?? new List<TagConfig>())
                {
                    var want = new HashSet<string>(tc.ActivePlaylistTags(), StringComparer.OrdinalIgnoreCase);
                    foreach (var m in tc.PlaylistMappings ?? new List<PlaylistMapping>())
                    {
                        if (!Guid.TryParse(m.PlaylistId, out var plId)) continue;
                        if (!(ItemLookup.ByGuid(_libraryManager, plId) is BaseItem pl)) { incomplete = true; continue; }
                        var has = new HashSet<string>(pl.Tags ?? Array.Empty<string>(), StringComparer.OrdinalIgnoreCase);
                        var toRemove = has.Where(t => managed.Contains(t) && !want.Contains(t)).ToList();
                        var toAdd = want.Where(t => !has.Contains(t)).ToList();
                        if (toRemove.Count == 0 && toAdd.Count == 0) continue;
                        changed += toRemove.Count + toAdd.Count;
                        _log.Debug($"  Playlist '{pl.Name}' {(dryRun ? "would get" : "got")} tags{string.Concat(toAdd.Select(t => $" +{t}"))}{string.Concat(toRemove.Select(t => $" -{t}"))}");
                        // A dry run only says what would change: the playlist (a cached item) is not touched.
                        if (dryRun) continue;
                        foreach (var t in toRemove) pl.RemoveTag(t);
                        foreach (var t in toAdd) pl.AddTag(t);
                        try { _libraryManager.UpdateItem(pl, pl.Parent, ItemUpdateType.MetadataEdit, null); }
                        catch (Exception ex) { incomplete = true; _log.Warn($"Could not update tags on playlist '{pl.Name}': {ex.Message}"); }
                    }
                }
            }
            // A tag switched off or renamed stays in the history until every playlist has lost it.
            if (!dryRun) SaveFileHistory(PlaylistTagHistoryFile, (incomplete ? managed : configured).ToList());
            return changed;
        }

        internal static int UpdateUntrackedSections(
            IJsonSerializer jsonSerializer,
            IUserManager userManager,
            PluginConfiguration config,
            IEnumerable<string> libraryIdsToExclude,
            CancellationToken cancellationToken,
            bool dryRun = false)   // counts the rows that would change, without changing them
        {
            var allTrackedIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var tag in config.Tags ?? new List<TagConfig>())
                foreach (var tr in tag.HomeSectionTracked ?? new List<HomeSectionTracking>())
                    if (!string.IsNullOrEmpty(tr.SectionId)) allTrackedIds.Add(tr.SectionId);
            foreach (var topList in config.TopLists ?? new List<TopListHomeSection>())
                foreach (var tr in topList.HomeSectionTracked ?? new List<HomeSectionTracking>())
                    if (!string.IsNullOrEmpty(tr.SectionId)) allTrackedIds.Add(tr.SectionId);

            var managedUserIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var tag in config.Tags ?? new List<TagConfig>())
                foreach (var uid in tag.HomeSectionUserIds ?? new List<string>())
                    managedUserIds.Add(uid);
            foreach (var topList in config.TopLists ?? new List<TopListHomeSection>())
                foreach (var uid in topList.HomeSectionUserIds ?? new List<string>())
                    managedUserIds.Add(uid);

            var libIds = libraryIdsToExclude
                .Select(s => s.Trim().ToLowerInvariant()).Where(s => s.Length > 0)
                .Distinct().ToList();
            if (libIds.Count == 0) return 0;

            var parentIdProp  = typeof(ContentSection).GetProperty("ParentId");
            var exFoldersProp = typeof(ContentSection).GetProperty("ExcludedFolders");
            var queryPropInfo = typeof(ContentSection).GetProperty("Query");
            int updated = 0;

            foreach (var userId in managedUserIds)
            {
                try
                {
                    var uid = userManager.GetInternalId(userId);
                    var allSecs = userManager.GetHomeSections(uid, cancellationToken)?.Sections
                        ?? Array.Empty<ContentSection>();

                    foreach (var sec in allSecs)
                    {
                        if (string.IsNullOrEmpty(sec.Id)) continue;
                        if (allTrackedIds.Contains(sec.Id)) continue;

                        // Skip library-scoped sections — they already filter to one library
                        var parentId = parentIdProp?.GetValue(sec) as string;
                        if (!string.IsNullOrEmpty(parentId)) continue;

                        // Collect current exclusions from ExcludedFolders and Query.ExcludeUserViewIds
                        var existingExcluded = ((exFoldersProp?.GetValue(sec) as string[]) ?? Array.Empty<string>())
                            .Select(s => s.Trim().ToLowerInvariant()).Where(s => s.Length > 0).ToList();
                        try
                        {
                            var query = queryPropInfo?.GetValue(sec);
                            if (query != null)
                            {
                                var excProp = query.GetType().GetProperty("ExcludeUserViewIds");
                                var viewIds = excProp?.GetValue(query) as string[];
                                if (viewIds != null)
                                    existingExcluded.AddRange(
                                        viewIds.Select(s => s.Trim().ToLowerInvariant()).Where(s => s.Length > 0));
                            }
                        }
                        catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }

                        existingExcluded = existingExcluded.Distinct().ToList();
                        var missing = libIds
                            .Where(id => !existingExcluded.Contains(id, StringComparer.OrdinalIgnoreCase))
                            .ToList();
                        if (missing.Count == 0) continue;
                        if (dryRun) { updated++; continue; }

                        existingExcluded.AddRange(missing);
                        var newExcluded = existingExcluded.ToArray();

                        exFoldersProp?.SetValue(sec, newExcluded);
                        try
                        {
                            var query = queryPropInfo?.GetValue(sec);
                            if (query != null)
                            {
                                var excViewProp = query.GetType().GetProperty("ExcludeUserViewIds");
                                if (excViewProp?.CanWrite == true)
                                {
                                    if (excViewProp.PropertyType == typeof(string[]))
                                        excViewProp.SetValue(query, newExcluded);
                                    else if (excViewProp.PropertyType == typeof(Guid[]))
                                        excViewProp.SetValue(query, newExcluded
                                            .Select(id => Guid.TryParse(id, out var g) ? g : Guid.Empty).ToArray());
                                }
                            }
                        }
                        catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                        userManager.UpdateHomeSection(uid, sec, cancellationToken);
                        updated++;
                    }
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
            return updated;
        }

        /// <summary>
        /// A row as Emby stores it (written and read back through <see cref="ContentSection"/>), to
        /// tell whether an update would change anything: an unchanged row is not written again.
        /// Take it before <see cref="BuildContentSection"/>, which changes the row it is given.
        /// </summary>
        internal static string SectionKey(IJsonSerializer jsonSerializer, ContentSection section)
        {
            try { return jsonSerializer.SerializeToString(jsonSerializer.DeserializeFromString<ContentSection>(jsonSerializer.SerializeToString(section))); }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return Guid.NewGuid().ToString("N"); }
        }

        internal static ContentSection BuildContentSection(IJsonSerializer jsonSerializer, Dictionary<string, string> settings, string? libraryId, ContentSection? existing = null)
        {
            var section = existing ?? new ContentSection();
            var props = typeof(ContentSection).GetProperties(BindingFlags.Public | BindingFlags.Instance);

            foreach (var prop in props)
            {
                if (!prop.CanWrite || prop.Name == "Id" || prop.Name == "ParentId") continue;
                if (!settings.TryGetValue(prop.Name, out var strVal)) continue;
                // Tomt värde → rensa egenskapen (nullable → null, string → null)
                if (string.IsNullOrEmpty(strVal))
                {
                    if (Nullable.GetUnderlyingType(prop.PropertyType) != null || prop.PropertyType == typeof(string))
                        prop.SetValue(section, null);
                    continue;
                }
                try
                {
                    var t = Nullable.GetUnderlyingType(prop.PropertyType) ?? prop.PropertyType;
                    object? converted = null;
                    if (t == typeof(string)) converted = strVal;
                    else if (t == typeof(bool)) converted = bool.Parse(strVal);
                    else if (t == typeof(int)) converted = int.Parse(strVal);
                    else if (t == typeof(long)) converted = long.Parse(strVal);
                    else if (t == typeof(DateTime)) converted = DateTime.Parse(strVal);
                    else if (t.IsEnum) { try { converted = Enum.Parse(t, strVal, true); } catch { } }
                    if (converted != null)
                        prop.SetValue(section, converted);
                }
                catch { /* skip malformed value */ }
            }

            foreach (var prop in props)
            {
                if (!prop.CanWrite || prop.Name == "Id") continue;
                if (prop.PropertyType != typeof(string[])) continue;
                if (!settings.TryGetValue(prop.Name, out var arrVal) || string.IsNullOrEmpty(arrVal)) continue;
                try
                {
                    var values = arrVal.TrimStart().StartsWith("[")
                        ? jsonSerializer.DeserializeFromString<string[]>(arrVal)
                        : arrVal.Split(',').Select(s => s.Trim()).Where(s => s.Length > 0).ToArray();
                    prop.SetValue(section, values);
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }

            var queryProp = props.FirstOrDefault(p => p.Name == "Query");
            if (queryProp != null)
            {
                try
                {
                    // Använd ExtendedItemsQuery för att exponera IsPlayed till Embys JSON-serialisering
                    var extQuery = new ExtendedItemsQuery();
                    var queryProps = typeof(ItemsQuery).GetProperties(BindingFlags.Public | BindingFlags.Instance);

                    // Specialfall: _queryTagId → TagIds[]
                    if (settings.TryGetValue("_queryTagId", out var qTagId) && !string.IsNullOrEmpty(qTagId))
                    {
                        var tagIdsProp = queryProps.FirstOrDefault(p => p.Name == "TagIds");
                        if (tagIdsProp != null && tagIdsProp.CanWrite && tagIdsProp.PropertyType == typeof(string[]))
                            tagIdsProp.SetValue(extQuery, new[] { qTagId });
                    }

                    // Specialfall: _queryExcludeViewIds → ExcludeUserViewIds[]
                    if (settings.TryGetValue("_queryExcludeViewIds", out var qExcludeViewIds) && !string.IsNullOrWhiteSpace(qExcludeViewIds))
                    {
                        var excludeProp = queryProps.FirstOrDefault(p => p.Name == "ExcludeUserViewIds");
                        if (excludeProp != null && excludeProp.CanWrite)
                        {
                            var ids = qExcludeViewIds.Split(',')
                                .Select(s => s.Trim()).Where(s => s.Length > 0).ToArray();
                            if (ids.Length > 0)
                            {
                                try
                                {
                                    if (excludeProp.PropertyType == typeof(string[]))
                                        excludeProp.SetValue(extQuery, ids);
                                    else if (excludeProp.PropertyType == typeof(Guid[]))
                                        excludeProp.SetValue(extQuery, ids.Select(id => Guid.TryParse(id, out var g) ? g : Guid.Empty).ToArray());
                                }
                                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                            }
                        }
                    }

                    // Bakåtkompatibilitet: sätt ContentSection.ExcludedFolders från _queryExcludeViewIds
                    // om ExcludedFolders inte sparats explicit (gamla plugin-versioner).
                    if (!settings.ContainsKey("ExcludedFolders") &&
                        settings.TryGetValue("_queryExcludeViewIds", out var qExcludeFolders) &&
                        !string.IsNullOrWhiteSpace(qExcludeFolders))
                    {
                        var folderIds = qExcludeFolders.Split(',')
                            .Select(s => s.Trim()).Where(s => s.Length > 0).ToArray();
                        var exFoldersProp = props.FirstOrDefault(p => p.Name == "ExcludedFolders" && p.CanWrite
                                                                  && p.PropertyType == typeof(string[]));
                        if (exFoldersProp != null && folderIds.Length > 0)
                            exFoldersProp.SetValue(section, folderIds);
                    }

                    // Specialfall: _queryIsPlayed → IsPlayed; tomt = Any = null
                    // Emby 4.10.0.10+: IsPlayed finns nativt i ItemsQuery.
                    //   true  → Played   (IsPlayed = true)
                    //   false → Unplayed (IsPlayed = false)
                    //   annat → ingen filtrering
                    if (settings.TryGetValue("_queryIsPlayed", out var qIsPlayed))
                    {
                        if (qIsPlayed == "true")
                        {
                            extQuery.IsPlayed = true;
                            extQuery.IsUnplayed = null;
                        }
                        else if (qIsPlayed == "false")
                        {
                            extQuery.IsPlayed = false;
                            extQuery.IsUnplayed = null;
                        }
                        else
                        {
                            extQuery.IsPlayed = null;
                            extQuery.IsUnplayed = null;
                        }
                    }
                    else if (existing?.Query != null)
                    {
                        // _queryIsPlayed saknas i inställningar — bevara befintligt värde istället för att tyst nollställa
                        extQuery.IsPlayed = existing.Query.IsPlayed;
                    }

                    // Generisk _query* → övriga ItemsQuery-properties
                    foreach (var key in settings.Keys.Where(k =>
                        k.StartsWith("_query", StringComparison.OrdinalIgnoreCase) &&
                        !string.Equals(k, "_queryTagId", StringComparison.OrdinalIgnoreCase) &&
                        !string.Equals(k, "_queryIsPlayed", StringComparison.OrdinalIgnoreCase) &&
                        !string.Equals(k, "_queryExcludeViewIds", StringComparison.OrdinalIgnoreCase)))
                    {
                        var val = settings[key];
                        if (string.IsNullOrEmpty(val)) continue;
                        var propName = key.Substring(6);
                        if (propName.Length == 0) continue;
                        var qProp = queryProps.FirstOrDefault(p => string.Equals(p.Name, propName, StringComparison.OrdinalIgnoreCase));
                        if (qProp == null || !qProp.CanWrite) continue;
                        try
                        {
                            var t = Nullable.GetUnderlyingType(qProp.PropertyType) ?? qProp.PropertyType;
                            if (t == typeof(bool)) qProp.SetValue(extQuery, bool.Parse(val));
                            else if (t == typeof(string)) qProp.SetValue(extQuery, val);
                        }
                        catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                    }

                    if (queryProp.CanWrite)
                        queryProp.SetValue(section, extQuery);
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }

            // Migration: gamla inställningar sparade ScrollDirection i DisplayMode — rensa bort det
            {
                var displayModeProp = props.FirstOrDefault(p => p.Name == "DisplayMode" && p.CanRead);
                if (displayModeProp != null)
                {
                    var dm = displayModeProp.GetValue(section) as string;
                    if (dm == "Horizontal" || dm == "Vertical")
                        displayModeProp.SetValue(section, null);
                }
            }

            if (!string.IsNullOrEmpty(libraryId))
            {
                var parentProp = props.FirstOrDefault(p => p.Name == "ParentId" && p.CanWrite && p.PropertyType == typeof(string));
                if (parentProp != null) parentProp.SetValue(section, libraryId);
            }

            return section;
        }

        // A run judges every schedule at the time it started (RunGate.ScheduleNow).
        private bool IsScheduleActive(List<DateInterval> intervals) => IsScheduleActive(intervals, RunGate.ScheduleNow);

        internal static bool IsScheduleActive(List<DateInterval> intervals, DateTime now)
        {
            if (intervals == null || intervals.Count == 0) return true;
            foreach (var interval in intervals)
            {
                bool match = false;
                if (interval.Type == "Weekly") { if (!string.IsNullOrEmpty(interval.DayOfWeek) && interval.DayOfWeek.IndexOf(now.DayOfWeek.ToString(), StringComparison.OrdinalIgnoreCase) >= 0) match = true; }
                else if (interval.Type == "TimeOfDay") match = TimeOfDayMatches(interval, now);
                else if (interval.Type == "MovingDate" || interval.Type == "Easter") match = MovingDateMatches(interval, now);
                else if (interval.Type == "Advent") match = AdventMatches(interval, now);
                else if (interval.Type == "Friday13") match = Friday13Matches(interval, now);
                else if (interval.Type == "EveryYear")
                {
                    if (interval.Start.HasValue && interval.End.HasValue)
                    {
                        var sDay = Math.Min(interval.Start.Value.Day, DateTime.DaysInMonth(now.Year, interval.Start.Value.Month));
                        var eDay = Math.Min(interval.End.Value.Day, DateTime.DaysInMonth(now.Year, interval.End.Value.Month));
                        var s = new DateTime(now.Year, interval.Start.Value.Month, sDay);
                        var e = new DateTime(now.Year, interval.End.Value.Month, eDay);
                        var today = now.Date;
                        // A window that wraps the new year (e.g. Dec 27 → Jan 3) is active from its start
                        // through Dec 31 and again from Jan 1 through its end.
                        match = e >= s ? today >= s && today <= e : today >= s || today <= e;
                    }
                }
                else { if ((!interval.Start.HasValue || now.Date >= interval.Start.Value.Date) && (!interval.End.HasValue || now.Date <= interval.End.Value.Date)) match = true; }
                if (match) return true;
            }
            return false;
        }

        // A "Manual" source: the hand-picked movies and shows, in list order. Items that were
        // deleted from the library are skipped with a warning. A film comes with all its merged
        // versions (TitleRefs.WithVersions, owner 2026-12-17), each judged by the filters like an
        // External list's; limit counts titles (picks that added something).
        private List<BaseItem> ManualItems(TagConfig tagConfig, HashSet<string> blacklist, int limit, GroupRunStats gs, Func<BaseItem, bool>? passesFilters = null)
        {
            var result = new List<BaseItem>();
            var have = new HashSet<long>();   // by id: Emby returns other objects for the same item
            int gone = 0, titles = 0;
            foreach (var id in tagConfig.ManualItemIds ?? new List<string>())
            {
                // By its id, else by what it is (TitleRefs): Emby may have made it a new item.
                var item = TitleRefs.Resolve(id, tagConfig.ManualItemRefs, tagConfig);
                if (item == null)
                {
                    // An old pick of one of HSC's copies is skipped without a warning, as before.
                    var raw = TitleRefs.ById(id);
                    if (raw == null || !IsTaggableTopLevelItem(raw)) gone++;
                    continue;
                }
                bool added = false;
                foreach (var v in TitleRefs.Picked(item))
                {
                    var imdb = v.GetProviderId("Imdb");
                    if (!string.IsNullOrEmpty(imdb) && blacklist.Contains(imdb)) continue;
                    if (have.Contains(v.InternalId) || (passesFilters != null && !passesFilters(v))) continue;
                    have.Add(v.InternalId);
                    result.Add(v);
                    added = true;
                }
                if (added && ++titles >= limit) break;
            }
            if (gone > 0) gs.Warnings.Add($"{gone} hand-picked item(s) are no longer in the library");
            return result;
        }

        // The Limit a source is read with: none with Random pick, which picks its Max from
        // everything the source matches afterwards (ApplyRandomPick).
        private static int FetchLimit(TagConfig t) => t.Limit <= 0 || RandomPick.On(t) ? NoLimit : t.Limit;

        // How many titles an AI source asks for (AiAskCount): from its own Max, also with Random pick,
        // which then picks among all the answers (owner 2026-11-17: not the whole AI cap, a paid call).
        private static int AiLimit(TagConfig t) => t.Limit <= 0 ? NoLimit : t.Limit;

        // Pinned and hand-picked titles that Emby made a new item get its id, and ids from before
        // TitleRefs get their ref (saved here: not every run saves the config). A dry run only logs.
        private void RefreshTitleRefs(IEnumerable<TagConfig> tags, bool dryRun)
        {
            try
            {
                // Also to the plugin's log file: a Random pick task run has no page log.
                if (TitleRefs.Refresh(tags, !dryRun, s => { _log.Info("  " + s); if (_pickOnly || _timedRun) PluginLog.Write("INF", "Pinned titles", s); }) && !dryRun)
                    Plugin.Instance?.SaveConfiguration();
            }
            catch (Exception ex) { _log.Warn($"Pinned and hand-picked titles could not be checked: {ex.Message}"); }
        }

        // A source's pinned titles (see RandomPick): its PinnedItemIds, any movie or show in the
        // library (the source's filters and blacklist do not apply to them). A film comes with all
        // its merged versions (TitleRefs.WithVersions); they take one place in Max together.
        private List<BaseItem> PinnedFor(TagConfig tc)
        {
            var pinned = new List<BaseItem>();
            if (!RandomPick.Applies(tc)) return pinned;
            var have = new HashSet<long>();   // by id: Emby returns other objects for the same item
            foreach (var id in tc.PinnedItemIds ?? new List<string>())
            {
                // By its id, else by what it is (TitleRefs): Emby may have made it a new item.
                var item = TitleRefs.Resolve(id, tc.PinnedItemRefs, tc);
                if (item == null) continue;
                foreach (var v in TitleRefs.Picked(item))
                    if (have.Add(v.InternalId)) pinned.Add(v);
            }
            return pinned;
        }

        // The periods of the Random picks this run made (group key → period), saved to
        // RandomPickState when the run ends well. Not filled by a dry run or a preview.
        private readonly Dictionary<string, string> _appliedPicks = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        private void SaveAppliedPicks()
        {
            Dictionary<string, string> done;
            lock (_appliedPicks) { done = new Dictionary<string, string>(_appliedPicks, StringComparer.OrdinalIgnoreCase); _appliedPicks.Clear(); }
            RandomPickState.Save(done);
        }

        // Full sync, a group with Random pick of which a list failed (failedGroups, Preserve): its tags
        // and collection stay exactly as they are, rather than the other lists' new pick being added
        // to the old one each sync (owner 2026-11-17). Its tags are already never removed
        // (failedFetches); here the additions are taken back, for a tag no other group in schedule
        // writes, and the collection (when no other group in schedule uses it) is left out of the
        // collection step, which keeps it as a failed group's (failedFetches). The real-time cache
        // gets the titles that keep the tag. Pinned titles are still added.
        private void KeepCurrentPick(PluginConfiguration config, TagConfig tc, Dictionary<Guid, HashSet<string>> desiredTags,
            Dictionary<string, HashSet<long>> desiredCollections, Dictionary<string, List<BaseItem>> collectionOrder, bool dryRun)
        {
            var pinned = new HashSet<Guid>(PinnedFor(tc).Select(i => i.Id));
            string name = string.IsNullOrWhiteSpace(tc.Name) ? tc.Tag.Trim() : tc.Name.Trim();
            if (tc.EnableTag && !tc.OnlyCollection)
                foreach (var t in tc.AllTags())
                {
                    if (TagUsedElsewhereInSchedule(config, tc, t)) continue;   // the others' titles decide too
                    var has = _libraryManager.GetItemList(new InternalItemsQuery { Tags = new[] { t }, Recursive = true, IsVirtualItem = false });
                    var hasIds = new HashSet<Guid>(has.Select(i => i.Id));
                    foreach (var kv in desiredTags)
                        if (kv.Value.Contains(t) && !hasIds.Contains(kv.Key) && !pinned.Contains(kv.Key)) kv.Value.Remove(t);
                    if (!dryRun && IsListSource(tc))
                    {
                        TagCacheManager.Instance.RemoveTagFromAllEntries(t);
                        foreach (var imdb in has.Where(i => hasIds.Contains(i.Id) && IsTaggableTopLevelItem(i)).Select(i => i.GetProviderId("Imdb")).Where(id => !string.IsNullOrEmpty(id)))
                            TagCacheManager.Instance.AddToCache($"imdb_{imdb}", t);
                    }
                }
            if (tc.EnableCollection)
            {
                string cName = CollectionNameOf(tc);
                bool shared = (config.Tags ?? new List<TagConfig>()).Any(t => t.Active && t.EnableCollection
                    && IsScheduleActive(t.ActiveIntervals, RunGate.ScheduleNow)
                    && !string.Equals(GroupKey(t), GroupKey(tc), StringComparison.OrdinalIgnoreCase)
                    && string.Equals(CollectionNameOf(t), cName, StringComparison.OrdinalIgnoreCase));
                if (!shared) { desiredCollections.Remove(cName); collectionOrder.Remove(cName); }
            }
            _log.Info($"  Random pick ({name}): a list failed, the current pick is kept until all the source's lists return titles again");
        }

        // Pinned titles and Max (see RandomPick) for one row of a source: its pinned titles first
        // (added by the group's first row), then a random pick or its first titles. The pinned
        // titles take places in the Max of the first rows with a Max. noPinned: a source that
        // tags episodes it scanned (pinned titles are movies and shows).
        private RandomPick.Result ApplyRandomPick(PluginConfiguration config, TagConfig tc, List<BaseItem> pool, bool record, bool noPinned = false, bool log = true)
        {
            var rows = _preview != null ? _preview.Group
                : (config.Tags ?? new List<TagConfig>()).Where(t => string.Equals(GroupKey(t), GroupKey(tc), StringComparison.OrdinalIgnoreCase)).ToList();
            var pinned = noPinned ? new List<BaseItem>() : PinnedFor(tc);
            int share = RandomPick.PinnedShare(rows, tc, pinned);
            bool addPinned = rows.Count == 0 || !rows.Contains(tc) || ReferenceEquals(rows[0], tc);
            var r = RandomPick.Apply(tc, config, pool, pinned, share, addPinned, RunGate.ScheduleNow);
            if (record && r.Random && _preview == null)
                lock (_appliedPicks) _appliedPicks[GroupKey(tc)] = r.Period;
            if (log)
            {
                string pins = r.Pinned > 0 ? $"{r.Pinned} pinned + " : "";
                string what = r.Random ? $"Random pick ({r.Period}): {pins}{r.Picked} picked of {r.Pool} titles"
                    : $"Pinned titles: {pins}{r.Picked} of the source's {r.Pool} titles";
                _log.Info("  " + what + (tc.Limit > 0 ? $", {r.Counted} of Max {tc.Limit}" : "")
                    + (r.Items.Count > 0 ? " — " + string.Join(", ", r.Items.Take(10).Select(i => i.Name)) : ""));
            }
            return r;
        }

        // Single run: the titles the other groups in schedule put on tag, when every one of them is
        // a plain Manual List (titles known without reading anything: no filter conditions, tags
        // only the titles themselves, no priority override). Null when any is not: the run then only
        // adds the tag and the full sync takes it off.
        private List<BaseItem>? SharedManualTitles(PluginConfiguration config, TagConfig tc, string tag)
        {
            var others = OtherTagWritersInSchedule(config, tc, tag).ToList();
            if (others.Count == 0 || tc.OverrideWhenActive) return null;
            foreach (var t in others)
            {
                var (ep, sea, _) = EffectiveTagTargets(t);
                if (!string.Equals(t.SourceType, "Manual", StringComparison.OrdinalIgnoreCase) || HasFilterConditions(t) || t.OverrideWhenActive || ep || sea) return null;
            }
            var titles = new List<BaseItem>();
            foreach (var t in others)
            {
                var bl = new HashSet<string>(t.Blacklist ?? new List<string>(), StringComparer.OrdinalIgnoreCase);
                var items = ManualItems(t, bl, FetchLimit(t), new GroupRunStats());
                if (RandomPick.Shapes(t)) items = ApplyRandomPick(config, t, items, record: false, log: false).Items;
                foreach (var i in items) if (!titles.Contains(i)) titles.Add(i);
            }
            return titles;
        }

        // A source whose single run would only ever add its tag: another group in schedule writes
        // the same tag and is not a plain Manual List (see SharedManualTitles). The Random pick task
        // leaves such a source to the full sync, which knows every group's titles.
        internal bool OnlyAddsSharedTag(PluginConfiguration config, TagConfig tc) =>
            tc.AllTags().Any(t => TagUsedElsewhereInSchedule(config, tc, t) && SharedManualTitles(config, tc, t) == null);

        // External and AI sources: their titles go into the real-time tag cache (keyed by IMDb id).
        internal static bool IsListSource(TagConfig t) =>
            string.IsNullOrEmpty(t.SourceType) || t.SourceType == "External" || t.SourceType == "AI";

        // A source with filter conditions must not cache every list entry: an entry that failed a
        // filter would get the tag back from the real-time tagger the moment the sync takes it off
        // (the sync's own UpdateItem raises ItemUpdated). Such a source caches only the titles that
        // passed its filters.
        // A list source caches its whole list in the real-time tag cache, unless it has filter
        // conditions, pinned titles or a Random pick: then only the titles it ends up with (else the real-time
        // tagger would put the tag back on the ones left out).
        private static bool CachesWholeList(TagConfig t) => !HasFilterConditions(t) && !RandomPick.Shapes(t);

        internal static bool HasFilterConditions(TagConfig t) =>
            t.MediaInfoFilters?.Any(f => f?.Criteria?.Count > 0) == true || t.MediaInfoConditions?.Count > 0;

        // A URL that came back empty and was replaced by its last good entries (LastGoodLists).
        private static string StandInMessage(string url, string? error, DateTime savedUtc) =>
            $"{(url ?? "").Trim()}: the list returned 0 items{Why(error)} — its titles from the last good read ({savedUtc.ToLocalTime():yyyy-MM-dd}) were used instead (\"Preserve tags and collections on empty result\" is on). Check the list URL and the API key in Settings.";

        // " (HTTP 403 Forbidden)" — the reason a source came back empty, for its warning.
        private static string Why(string? error) => string.IsNullOrEmpty(error) ? "" : $" ({error})";
        private static string Why(List<string> sources) => sources.Count == 0 ? "" : $" ({string.Join(", ", sources)})";

        // A source's Limit is a number of hits, not of list entries: a title counts only when it is
        // usable — in the library, not blacklisted and passing the group's filter conditions — and
        // the source is read on until the Limit is filled. Null when the group has no filter conditions
        // (or is a MediaInfo source, whose conditions are the source itself).
        private Func<BaseItem, bool>? FilterConditionsCheck(TagConfig tagConfig,
            Dictionary<long, BaseItem> seriesEpisodeCache,
            Dictionary<string, HashSet<long>> personCache,
            Dictionary<(Guid, long), (bool Played, DateTimeOffset? LastPlayedDate, int PlayCount)> userDataCache,
            Dictionary<long, CachedMediaInfo> mediaInfoCache,
            User[]? preloadedUsers,
            Dictionary<(Guid, long), DateTimeOffset?> seriesLastPlayedCache,
            Dictionary<string, HashSet<long>> collectionMembershipCache,
            Dictionary<long, List<string>>? seriesEpisodeNamesCache)
        {
            if (tagConfig.SourceType == "MediaInfo" || IsNextWatch(tagConfig)) return null;
            if (!(tagConfig.MediaInfoFilters?.Count > 0 || tagConfig.MediaInfoConditions?.Count > 0)) return null;
            return item => ItemMatchesMediaInfo(item, tagConfig, false, seriesEpisodeCache, personCache, userDataCache,
                mediaInfoCache.TryGetValue(item.InternalId, out var ci) ? ci : (CachedMediaInfo?)null,
                preloadedUsers, seriesLastPlayedCache, collectionMembershipCache, seriesEpisodeNamesCache);
        }

        // The IMDb id of the library's own movie or show with a TMDb id, for a title TMDb gave no answer
        // for (ListFetcher.AskTmdb). Read from the run's library scan the first time it is asked.
        private static Func<string, string, string?> LibraryImdb(Dictionary<string, List<BaseItem>> imdbLookup)
        {
            var byTmdb = new Lazy<Dictionary<string, string?>>(() =>
            {
                var map = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
                foreach (var kv in imdbLookup)
                    foreach (var item in kv.Value)
                    {
                        var type = item is MediaBrowser.Controller.Entities.Movies.Movie ? "movie" : item is MediaBrowser.Controller.Entities.TV.Series ? "show" : null;
                        var tmdb = type == null ? null : item.GetProviderId("Tmdb");
                        if (string.IsNullOrEmpty(tmdb)) continue;
                        // Two IMDb ids for one TMDb id: not known which one is right.
                        var key = type + "|" + tmdb;
                        map[key] = map.TryGetValue(key, out var had) && !string.Equals(had, kv.Key, StringComparison.OrdinalIgnoreCase) ? null : kv.Key;
                    }
                return map;
            });
            return (tmdb, type) => byTmdb.Value.TryGetValue(type + "|" + tmdb, out var imdb) ? imdb : null;
        }

        // An external list entry counts toward the Limit when a usable copy of it is in the library.
        private static Func<ExternalItemDto, bool> CountsTowardLimit(Dictionary<string, List<BaseItem>> imdbLookup,
            HashSet<string> blacklist, Func<BaseItem, bool>? passesFilters)
            => e => !string.IsNullOrEmpty(e.Imdb) && !blacklist.Contains(e.Imdb)
                    && imdbLookup.TryGetValue(e.Imdb, out var local) && (passesFilters == null || local.Any(passesFilters));

        // The library titles an AI answer points at by IMDb id (not blacklisted): what its filters are
        // tried on first, so the TMDb Rating / Votes rules can be read for them in one go.
        private static IEnumerable<BaseItem> AiCandidates(IEnumerable<AiListItem> aiItems, Dictionary<string, List<BaseItem>> imdbLookup,
            HashSet<string> blacklist)
            => aiItems.Select(a => a.imdb_id?.Trim()).Where(id => !string.IsNullOrEmpty(id) && !blacklist.Contains(id!))
                .SelectMany(id => imdbLookup.TryGetValue(id!, out var local) ? local : Enumerable.Empty<BaseItem>()).Distinct();

        // How many titles an AI source is asked for: more than its Limit, since some are not in the
        // library; the first hits fill the Limit. Never more than the AI cap in Settings (AiMaxItems),
        // and the cap itself when the source has no Limit. With no cap (AiMaxItems 0) and no Limit the
        // AI is asked for 10000, a number it can read as "as many as you like".
        private static int AiAskCount(int limit, PluginConfiguration config)
        {
            int cap = ListFetcher.Cap(config.AiMaxItems, ListFetcher.DefaultAiMax);
            if (limit >= NoLimit) return cap == ListFetcher.NoCap ? 10000 : cap;
            return (int)Math.Min(cap, Math.Min(limit * 2L, limit + 50L));
        }

        // Max items 0 on a source: no limit. A URL or AI source is still held to its provider's cap.
        private const int NoLimit = int.MaxValue;

        // A "MovingDate" window: the anchor date (e.g. last Monday of May, or Easter Sunday) of last
        // year, this year and next year, each widened by DaysBefore/DaysAfter (0–60), so a window
        // that crosses New Year works. Inclusive on both ends, whole days (server time).
        private static bool MovingDateMatches(DateInterval interval, DateTime now)
        {
            int before = Math.Max(0, Math.Min(60, interval.DaysBefore));
            int after = Math.Max(0, Math.Min(60, interval.DaysAfter));
            var today = now.Date;
            for (int y = now.Year - 1; y <= now.Year + 1; y++)
            {
                var anchor = MovingDateAnchor(interval, y);
                if (anchor == null) return false;
                if (today >= anchor.Value.AddDays(-before) && today <= anchor.Value.AddDays(after)) return true;
            }
            return false;
        }

        internal static DateTime? MovingDateAnchor(DateInterval interval, int year)
        {
            var occ = (interval.Occurrence ?? "1").Trim().ToLowerInvariant();
            if (interval.Type == "Easter" || occ == "easter") return WesternEaster(year);
            if (interval.Month < 1 || interval.Month > 12) return null;
            if (!Enum.TryParse<DayOfWeek>((interval.DayOfWeek ?? "").Split(',')[0].Trim(), true, out var wd)) return null;
            if (occ == "last")
            {
                var last = new DateTime(year, interval.Month, DateTime.DaysInMonth(year, interval.Month));
                return last.AddDays(-(((int)last.DayOfWeek - (int)wd + 7) % 7));
            }
            if (!int.TryParse(occ, out var n) || n < 1 || n > 4) return null;
            var first = new DateTime(year, interval.Month, 1);
            return first.AddDays(((int)wd - (int)first.DayOfWeek + 7) % 7 + 7 * (n - 1));
        }

        // Western (Gregorian) Easter Sunday: the anonymous Gregorian algorithm (Meeus/Jones/Butcher).
        internal static DateTime WesternEaster(int year)
        {
            int a = year % 19, b = year / 100, c = year % 100, d = b / 4, e = b % 4;
            int f = (b + 8) / 25, g = (b - f + 1) / 3, h = (19 * a + b - d - g + 15) % 30;
            int i = c / 4, k = c % 4, l = (32 + 2 * e + 2 * i - h - k) % 7, m = (a + 11 * h + 22 * l) / 451;
            int month = (h + l - 7 * m + 114) / 31, day = (h + l - 7 * m + 114) % 31 + 1;
            return new DateTime(year, month, day);
        }

        // First Sunday of Advent: the fourth Sunday before Christmas Day (Nov 27 – Dec 3).
        internal static DateTime FirstAdvent(int year)
        {
            var christmas = new DateTime(year, 12, 25);
            int back = (int)christmas.DayOfWeek == 0 ? 7 : (int)christmas.DayOfWeek;
            return christmas.AddDays(-back - 21);
        }

        // An "Advent" window: from the first Sunday of Advent through Christmas Day, widened by
        // DaysBefore/DaysAfter (0–60).
        private static bool AdventMatches(DateInterval interval, DateTime now)
        {
            int before = Math.Max(0, Math.Min(60, interval.DaysBefore));
            int after = Math.Max(0, Math.Min(60, interval.DaysAfter));
            var today = now.Date;
            for (int y = now.Year - 1; y <= now.Year; y++)
                if (today >= FirstAdvent(y).AddDays(-before) && today <= new DateTime(y, 12, 25).AddDays(after)) return true;
            return false;
        }

        // A "Friday13" window: every Friday the 13th, widened by DaysBefore/DaysAfter (0–60).
        private static bool Friday13Matches(DateInterval interval, DateTime now)
        {
            int before = Math.Max(0, Math.Min(60, interval.DaysBefore));
            int after = Math.Max(0, Math.Min(60, interval.DaysAfter));
            var today = now.Date;
            // Today is in the window when a Friday the 13th lies between today - after and today + before.
            for (var d = today.AddDays(-after); d <= today.AddDays(before); d = d.AddDays(1))
                if (d.Day == 13 && d.DayOfWeek == DayOfWeek.Friday) return true;
            return false;
        }

        // A "TimeOfDay" window. One that runs past midnight (22:00 → 02:00) belongs to the day it
        // starts on, so Friday 22:00 → 02:00 is still active at 01:00 on Saturday.
        private static bool TimeOfDayMatches(DateInterval interval, DateTime now)
        {
            if (!TimeSpan.TryParse(interval.FromTime ?? "", out var from) || !TimeSpan.TryParse(interval.ToTime ?? "", out var to)) return false;
            bool DayOk(DayOfWeek d) => string.IsNullOrWhiteSpace(interval.DayOfWeek)
                || interval.DayOfWeek.IndexOf(d.ToString(), StringComparison.OrdinalIgnoreCase) >= 0;
            var t = now.TimeOfDay;
            if (from < to) return DayOk(now.DayOfWeek) && t >= from && t < to;
            if (from == to) return DayOk(now.DayOfWeek);
            return (t >= from && DayOk(now.DayOfWeek)) || (t < to && DayOk(now.AddDays(-1).DayOfWeek));
        }

        private DateTimeOffset? GetSeriesLastPlayed(User user, BaseItem seriesItem,
            Dictionary<(Guid, long), DateTimeOffset?> cache,
            Dictionary<(Guid, long), (bool Played, DateTimeOffset? LastPlayedDate, int PlayCount)>? userDataCache = null)
        {
            var key = (user.Id, seriesItem.InternalId);
            if (cache.TryGetValue(key, out var cached)) return cached;

            var episodes = _libraryManager.GetItemList(new InternalItemsQuery
            {
                IncludeItemTypes = new[] { "Episode" },
                Parent = seriesItem,
                Recursive = true
            });

            DateTimeOffset? maxDate = null;
            foreach (var ep in episodes)
            {
                var epKey = (user.Id, ep.InternalId);
                DateTimeOffset? lpDate;
                if (userDataCache != null && userDataCache.TryGetValue(epKey, out var cd))
                {
                    lpDate = cd.LastPlayedDate;
                }
                else
                {
                    var ud = RecordOf(user, ep);
                    lpDate = ud?.LastPlayedDate;
                    if (userDataCache != null)
                        userDataCache[epKey] = ud == null ? (false, (DateTimeOffset?)null, 0) : (ud.Played, ud.LastPlayedDate, ud.PlayCount);
                }
                lpDate = Played(user, ep, lpDate);
                if (lpDate.HasValue && (maxDate == null || lpDate > maxDate))
                    maxDate = lpDate;
            }

            cache[key] = maxDate;
            return maxDate;
        }

        private static CachedMediaInfo ExtractMediaInfo(BaseItem itemToCheck)
        {
            var info = new CachedMediaInfo { AudioLanguages = new HashSet<string>(StringComparer.OrdinalIgnoreCase) };
            try
            {
                dynamic dynItem = itemToCheck;
                // The resolution is the one Emby shows: the first word of the main video stream's
                // DisplayTitle ("1080p H264"). The default stream if one is marked, else the first.
                string? resolutionLabel = null;
                bool labelFromDefault = false;

                System.Collections.IEnumerable? streams = null;
                try { streams = dynItem.GetMediaStreams(); } catch { }
                if (streams == null) {
                    try {
                        var sources = dynItem.GetMediaSources(false);
                        if (sources != null) { foreach (var src in sources) { if (src.MediaStreams != null) { streams = src.MediaStreams; break; } } }
                    } catch { }
                }
                if (streams == null) { try { streams = dynItem.MediaStreams; } catch { } }

                if (streams != null)
                {
                    foreach (dynamic stream in streams)
                    {
                        try
                        {
                            string type = stream.Type?.ToString() ?? "";
                            string codec = stream.Codec?.ToString() ?? "";
                            string profile = stream.Profile?.ToString() ?? "";
                            string videoRange = "";
                            try { videoRange = stream.VideoRange?.ToString() ?? ""; } catch { }

                            if (type.Equals("Video", StringComparison.OrdinalIgnoreCase))
                            {
                                try
                                {
                                    bool isDefault = false;
                                    try { isDefault = (bool)stream.IsDefault; } catch { }
                                    if (resolutionLabel == null || (isDefault && !labelFromDefault))
                                    {
                                        resolutionLabel = stream.DisplayTitle?.ToString() ?? "";
                                        labelFromDefault = isDefault;
                                    }
                                }
                                catch { }
                                try { int vbr = (int)stream.BitRate; if (vbr > 0 && vbr / 1000 > (info.VideoBitRate ?? 0)) info.VideoBitRate = vbr / 1000; } catch { }
                                if (codec.IndexOf("hevc", StringComparison.OrdinalIgnoreCase) >= 0 || codec.IndexOf("h265", StringComparison.OrdinalIgnoreCase) >= 0) info.IsHevc = true;
                                if (codec.IndexOf("av1", StringComparison.OrdinalIgnoreCase) >= 0) info.IsAv1 = true;
                                if (codec.IndexOf("h264", StringComparison.OrdinalIgnoreCase) >= 0 || codec.IndexOf("avc", StringComparison.OrdinalIgnoreCase) >= 0) info.IsH264 = true;
                                if (profile.IndexOf("dv", StringComparison.OrdinalIgnoreCase) >= 0 || profile.IndexOf("dolby vision", StringComparison.OrdinalIgnoreCase) >= 0) info.IsDv = true;
                                if (profile.IndexOf("hdr10", StringComparison.OrdinalIgnoreCase) >= 0 || videoRange.IndexOf("hdr10", StringComparison.OrdinalIgnoreCase) >= 0) info.IsHdr10 = true;
                                if (videoRange.IndexOf("hdr", StringComparison.OrdinalIgnoreCase) >= 0 || profile.IndexOf("hdr", StringComparison.OrdinalIgnoreCase) >= 0) info.IsHdr = true;
                            }
                            else if (type.Equals("Audio", StringComparison.OrdinalIgnoreCase))
                            {
                                if (profile.IndexOf("atmos", StringComparison.OrdinalIgnoreCase) >= 0) info.IsAtmos = true;
                                if (codec.IndexOf("truehd", StringComparison.OrdinalIgnoreCase) >= 0) info.IsTrueHd = true;
                                if (codec.IndexOf("dts", StringComparison.OrdinalIgnoreCase) >= 0) { info.IsDts = true; if (profile.IndexOf("ma", StringComparison.OrdinalIgnoreCase) >= 0) info.IsDtsHdMa = true; }
                                if (codec.IndexOf("ac3", StringComparison.OrdinalIgnoreCase) >= 0 || codec.IndexOf("eac3", StringComparison.OrdinalIgnoreCase) >= 0) info.IsAc3 = true;
                                if (codec.IndexOf("aac", StringComparison.OrdinalIgnoreCase) >= 0) info.IsAac = true;
                                try { int ch = (int)stream.Channels; if (ch == 1) info.IsMono = true; else if (ch == 2) info.IsStereo = true; else if (ch == 6) info.Is51 = true; else if (ch >= 8) info.Is71 = true; } catch { }
                                try { var lang = stream.Language?.ToString(); if (!string.IsNullOrWhiteSpace(lang)) info.AudioLanguages.Add(lang); } catch { }
                                // Music-specific audio stream properties (only populated for Audio/MusicVideo items)
                                try { int br = (int)stream.BitRate; if (br > 0) info.BitRate = br / 1000; } catch { }
                                try { int sr = (int)stream.SampleRate; if (sr > 0) info.SampleRate = sr; } catch { }
                                try { int bps = (int)stream.BitDepth; if (bps > 0) info.BitsPerSample = bps; } catch { }
                            }
                        }
                        catch { }
                    }
                }
                ApplyResolution(ref info, resolutionLabel);

                info.DateModifiedDays = TryGetDateModified(itemToCheck);
                info.FileSizeMb = TryGetFileSize(itemToCheck);
                // Music item-level properties (IndexNumber = track, ParentIndexNumber = disc)
                try { int tn = (int)dynItem.IndexNumber; if (tn > 0) info.TrackNumber = tn; } catch { }
                try { int dn = (int)dynItem.ParentIndexNumber; if (dn > 0) info.DiscNumber = dn; } catch { }
            }
            catch { }
            return info;
        }

        // Emby's resolution words (first word of a video stream's DisplayTitle) → the filter's classes.
        // 1440p, 1440i and 2K are one class ("1440p / 2K", owner 2026-11-13). The rarer 5K and 6K are known
        // but in no class: they match no resolution rule and every "not" rule. Any other word (or none)
        // leaves the resolution unknown.
        private static void ApplyResolution(ref CachedMediaInfo info, string? displayTitle)
        {
            var title = (displayTitle ?? "").Trim();
            int space = title.IndexOf(' ');
            var word = (space < 0 ? title : title.Substring(0, space)).ToUpperInvariant();
            switch (word)
            {
                case "8K": case "4320P": info.Is8k = true; break;
                case "4K": case "2160P": info.Is4k = true; break;
                case "1080P": case "1080I": info.Is1080 = true; break;
                case "720P": case "720I": info.Is720 = true; break;
                case "576P": case "576I": case "480P": case "480I": case "SD": info.IsSd = true; break;
                case "1440P": case "1440I": case "2K": info.Is1440 = true; break;
                case "5K": case "6K": break;
                default: return;
            }
            info.ResolutionKnown = true;
        }

        private static readonly HashSet<string> ResolutionCriteria = new HashSet<string>(StringComparer.Ordinal)
            { "8K", "4K", "1440p", "1080p", "720p", "SD" };

        // A rule read from a file (stream flags, audio language, file size …): it can differ between a
        // film's versions. NeedsMediaDetails uses it too.
        private static bool IsFileCriterion(string criterion)
        {
            var crit = criterion.TrimStart('!');
            int colon = crit.IndexOf(':');
            return colon < 0 ? crit.Length > 0 : MediaDetailProperties.Contains(crit.Substring(0, colon));
        }

        // A film's or episode's other versions (Emby's own links, Video.GetAlternateVersionIds) with their
        // file details, per run. Top-list and ranked copies are linked as versions too and never count.
        private System.Collections.Concurrent.ConcurrentDictionary<long, List<(BaseItem Item, CachedMediaInfo Info)>> _otherVersions
            = new System.Collections.Concurrent.ConcurrentDictionary<long, List<(BaseItem Item, CachedMediaInfo Info)>>();

        // Movies and episodes have versions; an episode's versions are episodes.
        private static bool HasVersions(BaseItem item) =>
            item is MediaBrowser.Controller.Entities.Movies.Movie || item is MediaBrowser.Controller.Entities.TV.Episode;

        private List<(BaseItem Item, CachedMediaInfo Info)> OtherVersions(BaseItem item)
        {
            if (!HasVersions(item) || !(item is Video video)) return new List<(BaseItem, CachedMediaInfo)>();
            return _otherVersions.GetOrAdd(item.InternalId, _ =>
            {
                var list = new List<(BaseItem, CachedMediaInfo)>();
                try
                {
                    foreach (var id in video.GetAlternateVersionIds())
                    {
                        if (id == item.InternalId) continue;
                        var other = _libraryManager.GetItemById(id);
                        if (other == null || other.GetType() != item.GetType() || !TopListCollectionMirror.IsOriginal(other)) continue;
                        list.Add((other, ExtractMediaInfo(other)));
                    }
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                return list;
            });
        }

        // A show's file details from all its episodes (owner 2026-11-13): each episode counts once, with
        // its versions together (best resolution, a flag or language if any version has it). The show's
        // resolution is the most common one among episodes with a known resolution, the higher one on a
        // tie; a yes/no detail (HDR, codec, audio, language) counts when more than half of those episodes
        // have it. Numbers (file size, dates) come from one episode, as before. Per run, made on demand.
        private System.Collections.Concurrent.ConcurrentDictionary<long, CachedMediaInfo> _seriesInfo
            = new System.Collections.Concurrent.ConcurrentDictionary<long, CachedMediaInfo>();

        // Resolution classes in order; 5K/6K (known, no class) rank between 4K and 8K.
        private static int ResolutionRank(CachedMediaInfo i) =>
            !i.ResolutionKnown ? 0 : i.Is8k ? 7 : i.Is4k ? 5 : i.Is1440 ? 4 : i.Is1080 ? 3 : i.Is720 ? 2 : i.IsSd ? 1 : 6;

        // A copy's quality for "Prioritize high quality" (BestCopy): its own file only, never its
        // other versions (each copy is weighed on its own).
        internal static BestCopy.Quality QualityOf(BaseItem item)
        {
            var i = ExtractMediaInfo(item);
            return new BestCopy.Quality
            {
                Resolution = ResolutionRank(i),
                Range = i.IsDv ? 2 : (i.IsHdr || i.IsHdr10) ? 1 : 0,
                VideoKbps = i.VideoBitRate ?? 0,
                SizeMb = i.FileSizeMb ?? 0
            };
        }

        // The resolution in a video stream's DisplayTitle as a word, for a top-list copy's name (TopListVersionName); "" when not known.
        internal static string ResolutionName(string? displayTitle)
        {
            var info = new CachedMediaInfo();
            ApplyResolution(ref info, displayTitle);
            switch (ResolutionRank(info))
            {
                case 7: return "8K";
                case 5: return "4K";
                case 4: return "1440p";
                case 3: return "1080p";
                case 2: return "720p";
                case 1: return "SD";
                default: return "";
            }
        }

        private static void SetResolutionRank(ref CachedMediaInfo i, int rank)
        {
            i.Is8k = rank == 7; i.Is4k = rank == 5; i.Is1440 = rank == 4; i.Is1080 = rank == 3; i.Is720 = rank == 2; i.IsSd = rank == 1;
            i.ResolutionKnown = rank > 0;
        }

        private static bool IsSeries(BaseItem item) => item is MediaBrowser.Controller.Entities.TV.Series;

        // An item's file details: a show's from its episodes, anything else's from its own file.
        private CachedMediaInfo MediaInfoOf(BaseItem item) => IsSeries(item) ? SeriesMediaInfo(item) : ExtractMediaInfo(item);

        // Rules that do not read files first: they are cheap, and "MediaType:Movie" then spares a show's
        // episodes. TMDb Rating / Votes last: they may ask TMDb, so only the titles the other rules leave
        // are read. The order never changes the result (AND/OR of side-effect-free checks).
        private static IEnumerable<string> CheapFirst(IEnumerable<string> criteria) =>
            criteria.OrderBy(c => TmdbRatings.IsRule(c) ? 2 : IsFileCriterion(c) ? 1 : 0);

        // TMDb Rating / Votes rules: the ratings a filter will ask for are read several at a time before
        // it runs item by item (see TmdbRatings.PrefetchAsync). A filter that stops at Max is not read
        // ahead: it asks for the few titles it needs as it goes.
        private Task PrefetchTmdbAsync(TagConfig tagConfig, IEnumerable<BaseItem> items, Func<BaseItem, bool> matches, CancellationToken cancellationToken) =>
            _tmdb != null && TmdbRatings.Uses(tagConfig) ? _tmdb.PrefetchAsync(items, matches, cancellationToken) : Task.CompletedTask;

        private CachedMediaInfo SeriesMediaInfo(BaseItem series)
        {
            return _seriesInfo.GetOrAdd(series.InternalId, _ =>
            {
                var empty = new CachedMediaInfo { AudioLanguages = new HashSet<string>(StringComparer.OrdinalIgnoreCase) };
                List<BaseItem> episodes;
                try
                {
                    episodes = _libraryManager.GetItemList(new InternalItemsQuery
                    {
                        IncludeItemTypes = new[] { "Episode" },
                        SeriesIds = new[] { series.InternalId },
                        Recursive = true,
                        IsVirtualItem = false
                    }).Where(e => e is MediaBrowser.Controller.Entities.TV.Episode && TopListCollectionMirror.IsOriginal(e))
                      .OrderBy(e => e.InternalId).ToList();
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return empty; }
                if (episodes.Count == 0) return empty;

                var info = new Dictionary<long, CachedMediaInfo>();
                CachedMediaInfo InfoOf(BaseItem e) => info.TryGetValue(e.InternalId, out var ci) ? ci : (info[e.InternalId] = ExtractMediaInfo(e));

                // One entry per episode: the episode and its versions in this show. Versions are the
                // episodes with the same PresentationUniqueKey: that is all Video.GetAlternateVersionIds
                // asks the database for, one question per episode (LAN 2026-12-27: 3 s for 162,000).
                var versions = episodes.Where(e => !string.IsNullOrEmpty(e.PresentationUniqueKey))
                    .GroupBy(e => e.PresentationUniqueKey, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.ToList(), StringComparer.Ordinal);
                var units = new List<CachedMediaInfo>();
                var seen = new HashSet<long>();
                foreach (var ep in episodes)
                {
                    if (!seen.Add(ep.InternalId)) continue;
                    var group = new List<BaseItem> { ep };
                    // An episode without a season or episode number has no versions (Emby's own rule).
                    if (ep.IndexNumber.HasValue && ep.ParentIndexNumber.HasValue && !string.IsNullOrEmpty(ep.PresentationUniqueKey))
                        foreach (var other in versions[ep.PresentationUniqueKey])
                            if (seen.Add(other.InternalId)) group.Add(other);

                    var u = new CachedMediaInfo { AudioLanguages = new HashSet<string>(StringComparer.OrdinalIgnoreCase) };
                    int best = 0;
                    foreach (var g in group)
                    {
                        var c = InfoOf(g);
                        best = Math.Max(best, ResolutionRank(c));
                        u.IsHevc |= c.IsHevc; u.IsAv1 |= c.IsAv1; u.IsH264 |= c.IsH264;
                        u.IsHdr |= c.IsHdr; u.IsHdr10 |= c.IsHdr10; u.IsDv |= c.IsDv;
                        u.IsAtmos |= c.IsAtmos; u.IsTrueHd |= c.IsTrueHd; u.IsDtsHdMa |= c.IsDtsHdMa; u.IsDts |= c.IsDts;
                        u.IsAc3 |= c.IsAc3; u.IsAac |= c.IsAac;
                        u.Is71 |= c.Is71; u.Is51 |= c.Is51; u.IsStereo |= c.IsStereo; u.IsMono |= c.IsMono;
                        if (c.AudioLanguages != null) u.AudioLanguages.UnionWith(c.AudioLanguages);
                    }
                    SetResolutionRank(ref u, best);
                    units.Add(u);
                }

                // Numbers and dates from the first episode (lowest id), as one episode gave before.
                var result = InfoOf(episodes[0]);
                result.AudioLanguages = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var known = units.Where(u => u.ResolutionKnown).ToList();
                int top = known.Count == 0 ? 0 : known.GroupBy(ResolutionRank)
                    .OrderByDescending(g => g.Count()).ThenByDescending(g => g.Key).First().Key;
                SetResolutionRank(ref result, top);
                bool Most(Func<CachedMediaInfo, bool> has) => known.Count > 0 && known.Count(has) * 2 > known.Count;
                result.IsHevc = Most(u => u.IsHevc); result.IsAv1 = Most(u => u.IsAv1); result.IsH264 = Most(u => u.IsH264);
                result.IsHdr = Most(u => u.IsHdr); result.IsHdr10 = Most(u => u.IsHdr10); result.IsDv = Most(u => u.IsDv);
                result.IsAtmos = Most(u => u.IsAtmos); result.IsTrueHd = Most(u => u.IsTrueHd); result.IsDtsHdMa = Most(u => u.IsDtsHdMa);
                result.IsDts = Most(u => u.IsDts); result.IsAc3 = Most(u => u.IsAc3); result.IsAac = Most(u => u.IsAac);
                result.Is71 = Most(u => u.Is71); result.Is51 = Most(u => u.Is51); result.IsStereo = Most(u => u.IsStereo); result.IsMono = Most(u => u.IsMono);
                foreach (var lang in known.SelectMany(u => u.AudioLanguages).Distinct(StringComparer.OrdinalIgnoreCase).ToList())
                    if (Most(u => u.AudioLanguages.Contains(lang))) result.AudioLanguages.Add(lang);
                return result;
            });
        }

        private bool ItemMatchesMediaInfo(BaseItem item, TagConfig tagConfig, bool debug,
            Dictionary<long, BaseItem>? seriesEpisodeCache = null,
            Dictionary<string, HashSet<long>>? personCache = null,
            Dictionary<(Guid, long), (bool Played, DateTimeOffset? LastPlayedDate, int PlayCount)>? userDataCache = null,
            CachedMediaInfo? cachedInfo = null,
            User[]? preloadedUsers = null,
            Dictionary<(Guid, long), DateTimeOffset?>? seriesLastPlayedCache = null,
            Dictionary<string, HashSet<long>>? collectionMembershipCache = null,
            Dictionary<long, List<string>>? seriesEpisodeNamesCache = null)
        {
            var filters = tagConfig.MediaInfoFilters;
            var legacy = tagConfig.MediaInfoConditions;
            bool hasFilters = filters != null && filters.Count > 0;
            bool hasLegacy = legacy != null && legacy.Count > 0;
            if (!hasFilters && !hasLegacy) return true;

            BaseItem itemToCheck = item; // metadata (Studios, Genres etc.) from the item itself

            if (!cachedInfo.HasValue && !NeedsMediaDetails(tagConfig))
                cachedInfo = new CachedMediaInfo { AudioLanguages = new HashSet<string>(StringComparer.OrdinalIgnoreCase) };

            // The file details, read only when a file rule is checked (a show's means reading all its
            // episodes, which a "MediaType:Movie AND 4K" source never needs).
            CachedMediaInfo? selfInfo = cachedInfo;
            CachedMediaInfo Self() => selfInfo ??= MediaInfoOf(item);

            string mediaType = item.GetType().Name;
            string[] itemTags = item.Tags ?? Array.Empty<string>();

            // When EpisodeIncludeSeries: inherit parent series' tags so Tag criteria can match series-level tags
            if (item.GetType().Name.Contains("Episode") && TagConfigIncludesParentSeries(tagConfig))
            {
                try
                {
                    var parentSeries = ((dynamic)item).Series as BaseItem;
                    if (parentSeries?.Tags != null && parentSeries.Tags.Length > 0)
                        itemTags = itemTags.Concat(parentSeries.Tags)
                                           .Distinct(StringComparer.OrdinalIgnoreCase)
                                           .ToArray();
                }
                catch { }
            }

            // Never let the group's own output tags satisfy its Tag: criteria (see _writtenTags).
            var ownTags = tagConfig.AllTags().Where(t => _writtenTags.Contains(t)).ToList();
            if (ownTags.Count > 0)
                itemTags = itemTags.Where(t => !ownTags.Contains(t, StringComparer.OrdinalIgnoreCase)).ToArray();

            // One rule on one file's details (this item's, or another version's for file rules).
            bool EvalWith(string c, BaseItem on, CachedMediaInfo ci) => EvaluateCriterion(c, on,
                ci.Is4k, ci.Is1080, ci.Is720, ci.Is8k, ci.IsSd,
                ci.IsHevc, ci.IsAv1, ci.IsH264, ci.IsHdr, ci.IsHdr10, ci.IsDv, ci.IsAtmos, ci.IsTrueHd, ci.IsDtsHdMa, ci.IsDts,
                ci.IsAc3, ci.IsAac, ci.Is51, ci.Is71, ci.IsStereo, ci.IsMono, personCache,
                ci.AudioLanguages ?? new HashSet<string>(StringComparer.OrdinalIgnoreCase), mediaType, itemTags,
                userDataCache, ci.DateModifiedDays, ci.FileSizeMb, preloadedUsers, seriesLastPlayedCache,
                ci.BitRate, ci.SampleRate, ci.BitsPerSample, ci.TrackNumber, ci.DiscNumber,
                collectionMembershipCache, seriesEpisodeNamesCache, ci.Is1440);

            // Films and episodes (a show has one summary, see SeriesMediaInfo, and no versions):
            // a positive file rule is this version's own ("4K AND HDR" needs one version that is both;
            // the collection then gets the version that matches). A "not" file rule is the whole film's:
            // it holds only if no version has it, so "not 1080p" skips a film in 4K and 1080p. A file
            // with an unknown resolution matches no resolution rule; for a "not" rule the film's known
            // versions decide, and with none known it does not match.
            bool EvalCrit(string c)
            {
                // TMDb Rating / Votes: a title without a known value (no TMDb id, no votes for the rating,
                // not read) matches no such rule, a "not" one neither (owner 2026-12-14).
                if (TmdbRatings.IsRule(c) && (_tmdb == null || !_tmdb.Value(item, c.TrimStart('!').StartsWith(TmdbRatings.VotesProp, StringComparison.Ordinal)).HasValue))
                    return false;
                bool negated = c.Length > 0 && c[0] == '!';
                bool resolutionRule = ResolutionCriteria.Contains(negated ? c.Substring(1) : c);
                bool fileRule = IsFileCriterion(c);
                var self = fileRule ? Self() : (cachedInfo ?? new CachedMediaInfo { AudioLanguages = new HashSet<string>(StringComparer.OrdinalIgnoreCase) });
                if (!negated || !fileRule)
                    return (!resolutionRule || self.ResolutionKnown) && EvalWith(c, itemToCheck, self);

                var versions = new List<(BaseItem Item, CachedMediaInfo Info)> { (itemToCheck, self) };
                versions.AddRange(OtherVersions(item));
                if (resolutionRule)
                {
                    versions = versions.Where(v => v.Info.ResolutionKnown).ToList();
                    if (versions.Count == 0) return false;
                }
                return versions.All(v => EvalWith(c, v.Item, v.Info));
            }

            if (hasFilters)
            {
                bool EvalGroup(MediaInfoFilter f)
                {
                    if (f.Criteria == null || f.Criteria.Count == 0) return true;
                    bool isOr = string.Equals(f.Operator, "OR", StringComparison.OrdinalIgnoreCase);
                    return isOr ? CheapFirst(f.Criteria).Any(EvalCrit) : CheapFirst(f.Criteria).All(EvalCrit);
                }
                bool result = EvalGroup(filters![0]);
                for (int gi = 1; gi < filters.Count; gi++)
                {
                    bool useOr = string.Equals(filters[gi].GroupOperator, "OR", StringComparison.OrdinalIgnoreCase);
                    var group = filters[gi];
                    result = useOr ? result || EvalGroup(group) : result && EvalGroup(group);
                }
                return result;
            }

            return CheapFirst(legacy!).All(EvalCrit);
        }

        private bool EvaluateCriterion(string cond, BaseItem item, bool is4k, bool is1080, bool is720,
            bool is8k, bool isSd, bool isHevc, bool isAv1, bool isH264,
            bool isHdr, bool isHdr10, bool isDv, bool isAtmos, bool isTrueHd,
            bool isDtsHdMa, bool isDts, bool isAc3, bool isAac,
            bool is51, bool is71, bool isStereo, bool isMono,
            Dictionary<string, HashSet<long>>? personCache = null,
            HashSet<string>? audioLanguages = null,
            string? mediaType = null,
            string[]? itemTags = null,
            Dictionary<(Guid, long), (bool Played, DateTimeOffset? LastPlayedDate, int PlayCount)>? userDataCache = null,
            double? cachedDateModifiedDays = null,
            double? cachedFileSizeMb = null,
            User[]? preloadedUsers = null,
            Dictionary<(Guid, long), DateTimeOffset?>? seriesLastPlayedCache = null,
            double? cachedBitRate = null,
            double? cachedSampleRate = null,
            double? cachedBitsPerSample = null,
            double? cachedTrackNumber = null,
            double? cachedDiscNumber = null,
            Dictionary<string, HashSet<long>>? collectionMembershipCache = null,
            Dictionary<long, List<string>>? seriesEpisodeNamesCache = null,
            bool is1440 = false)
        {
            bool negate = cond.Length > 0 && cond[0] == '!';
            if (negate) cond = cond.Substring(1);
            bool evalResult = EvaluateCriterionCore(cond);
            return negate ? !evalResult : evalResult;

            bool EvaluateCriterionCore(string c)
            {
            // Handle Collection/Playlist before Split(':') — names may contain colons
            if (c.StartsWith("Collection:", StringComparison.OrdinalIgnoreCase) ||
                c.StartsWith("Playlist:", StringComparison.OrdinalIgnoreCase))
            {
                var ci = c.IndexOf(':');
                var cpProp = c.Substring(0, ci);
                var cpVal  = c.Substring(ci + 1).Trim();
                return cpProp.Equals("Collection", StringComparison.OrdinalIgnoreCase)
                    ? collectionMembershipCache != null && SplitCommaValues(cpVal).Any(n => collectionMembershipCache.TryGetValue("Collection:" + n, out var cIds) && cIds.Contains(item.InternalId))
                    : collectionMembershipCache != null && SplitCommaValues(cpVal).Any(n => collectionMembershipCache.TryGetValue("Playlist:" + n, out var pIds)  && pIds.Contains(item.InternalId));
            }
            var parts = c.Split(':');
            // Values may contain ':' (titles such as "Mission: Impossible", Windows paths): unless the
            // rule is a user-data rule or a number comparison, everything after the property (and its
            // contains / exact) is the value.
            bool userDataRule = parts.Length == 4 && UserDataRuleProps.Contains(parts[0]);
            bool numericRule = parts.Length == 3 && double.TryParse(parts[2], System.Globalization.NumberStyles.Any,
                System.Globalization.CultureInfo.InvariantCulture, out _);
            bool calendarDateRule = parts.Length == 3 &&
                (parts[0] == "DateAdded" || parts[0] == "DateModified") &&
                DateTime.TryParseExact(parts[2], "yyyy-MM-dd",
                    System.Globalization.CultureInfo.InvariantCulture,
                    System.Globalization.DateTimeStyles.None, out _);
            if (parts.Length > 2 && !userDataRule && !numericRule && !calendarDateRule) parts = SplitTextCriterion(c);
            if (parts.Length == 2)
            {
                var prop = parts[0]; var val = parts[1].Trim();
                return prop switch
                {
                    "Studio"        => SplitCommaValues(val).Any(v => MatchesAny(item.Studios, v)),
                    "Genre"         => SplitCommaValues(val).Any(v => MatchesAny(item.Genres, v)),
                    "Actor"         => personCache != null && SplitCommaValues(val).Any(n => personCache.TryGetValue("Actor:" + n, out var aIds) && aIds.Contains(item.InternalId)),
                    "Director"      => personCache != null && SplitCommaValues(val).Any(n => personCache.TryGetValue("Director:" + n, out var dIds) && dIds.Contains(item.InternalId)),
                    "Writer"        => personCache != null && SplitCommaValues(val).Any(n => personCache.TryGetValue("Writer:" + n, out var wIds) && wIds.Contains(item.InternalId)),
                    "Title"         => SplitCommaValues(val).Any(v => GetTitleName(item)?.IndexOf(v, StringComparison.OrdinalIgnoreCase) >= 0),
                    "EpisodeTitle"  => SplitCommaValues(val).Any(v => MatchesEpisodeTitle(item, v, false, seriesEpisodeNamesCache)),
                    "Overview"      => SplitCommaValues(val).Any(v => item.Overview?.IndexOf(v, StringComparison.OrdinalIgnoreCase) >= 0),
                    "ContentRating" => SplitCommaValues(val).Any(v => string.Equals(item.OfficialRating, v, StringComparison.OrdinalIgnoreCase)),
                    "AudioLanguage" => audioLanguages != null && SplitCommaValues(val).Any(v => audioLanguages.Contains(v)),
                    "MediaType"     => val.Equals("EpisodeIncludeSeries", StringComparison.OrdinalIgnoreCase)
                                        ? item.GetType().Name.Contains("Episode")
                                        : string.Equals(mediaType, val, StringComparison.OrdinalIgnoreCase),
                    "Tag"           => itemTags != null && SplitCommaValues(val).Any(v => MatchesAny(itemTags, v)),
                    "ImdbId"        => MatchesImdbId(item.GetProviderId("Imdb"), val),
                    "TvdbId"        => MatchesImdbId(item.GetProviderId("Tvdb"), val),
                    "FolderPath"    => SplitCommaValues(val).Any(v => !string.IsNullOrEmpty(item.Path) && item.Path.IndexOf(v, StringComparison.OrdinalIgnoreCase) >= 0),
                    "Country"       => item.ProductionLocations != null && SplitCommaValues(val).Any(v => MatchesAny(item.ProductionLocations, v)),
                    "Artist"        => SplitCommaValues(val).Any(v => MatchesArtistOrAlbumArtist(item, v, false)),
                    "Album"         => SplitCommaValues(val).Any(v => MatchesAlbumTitle(item, v, false)),
                    _ => false
                };
            }
            if (parts.Length == 4)
            {
                var prop4 = parts[0]; var userId4 = parts[1]; var op4 = parts[2]; var valStr4 = parts[3];
                if (prop4 == "Popular")
                {
                    int popDays = int.TryParse(userId4, out var pd) && pd > 0 ? pd : 0;
                    return double.TryParse(valStr4, System.Globalization.NumberStyles.Any,
                                           System.Globalization.CultureInfo.InvariantCulture, out var minViewers)
                        && ApplyNumericOp(ViewersOf(item, popDays), op4, minViewers);
                }
                if (userId4 == "__any__" || userId4 == "__all__")
                {
                    bool matchAll = userId4 == "__all__";
                    var allUsers = preloadedUsers ?? _userManager.GetUserList(new UserQuery { IsDisabled = false });
                    if (allUsers == null || allUsers.Length == 0) return false;
                    if (prop4 == "IsPlayed")
                    {
                        bool wantWatched = string.Equals(valStr4, "Watched", StringComparison.OrdinalIgnoreCase);
                        Func<User, bool> checkPlayed = u => {
                            var k = (u.Id, item.InternalId);
                            if (userDataCache != null && userDataCache.TryGetValue(k, out var cd)) return cd.Played == wantWatched;
                            var ud2 = UserDataOf(u, item);
                            if (userDataCache != null) userDataCache[k] = ud2;
                            return ud2.Played == wantWatched;
                        };
                        return matchAll ? allUsers.All(checkPlayed) : allUsers.Any(checkPlayed);
                    }
                    if (prop4 == "LastPlayed" &&
                        double.TryParse(valStr4, System.Globalization.NumberStyles.Any,
                                        System.Globalization.CultureInfo.InvariantCulture, out var daysU))
                    {
                        bool isSeries = item.GetType().Name.Contains("Series");
                        Func<User, bool> checkLp = u => {
                            DateTimeOffset? lpDate;
                            if (isSeries)
                                lpDate = seriesLastPlayedCache != null ? GetSeriesLastPlayed(u, item, seriesLastPlayedCache, userDataCache) : null;
                            else
                            {
                                var k = (u.Id, item.InternalId);
                                if (userDataCache != null && userDataCache.TryGetValue(k, out var cd)) { lpDate = cd.LastPlayedDate; }
                                else { var ud2 = UserDataOf(u, item); lpDate = ud2.LastPlayedDate;
                                       if (userDataCache != null) userDataCache[k] = ud2; }
                                lpDate = Played(u, item, lpDate);
                            }
                            if (lpDate == null) return false;
                            return ApplyNumericOp((DateTimeOffset.UtcNow - lpDate.Value).TotalDays, op4, daysU);
                        };
                        return matchAll ? allUsers.All(checkLp) : allUsers.Any(checkLp);
                    }
                    if (prop4 == "PlayCount" &&
                        double.TryParse(valStr4, System.Globalization.NumberStyles.Any,
                                        System.Globalization.CultureInfo.InvariantCulture, out var countU))
                    {
                        Func<User, bool> checkPc = u => {
                            var k = (u.Id, item.InternalId);
                            int playCount;
                            if (userDataCache != null && userDataCache.TryGetValue(k, out var cd)) { playCount = cd.PlayCount; }
                            else { var ud2 = UserDataOf(u, item); playCount = ud2.PlayCount;
                                   if (userDataCache != null) userDataCache[k] = ud2; }
                            return ApplyNumericOp(playCount, op4, countU);
                        };
                        return matchAll ? allUsers.All(checkPc) : allUsers.Any(checkPc);
                    }
                    return false;
                }
                if (!Guid.TryParse(userId4, out var guid4)) return false;
                var udKey = (guid4, item.InternalId);
                (bool Played, DateTimeOffset? LastPlayedDate, int PlayCount) udResult;
                if (userDataCache != null && userDataCache.TryGetValue(udKey, out udResult))
                {
                }
                else
                {
                    var user4 = _userManager.GetUserById(guid4);
                    if (user4 == null) return false;
                    udResult = UserDataOf(user4, item);
                    if (userDataCache != null) userDataCache[udKey] = udResult;
                }
                if (prop4 == "IsPlayed")
                {
                    bool wantWatched = string.Equals(valStr4, "Watched", StringComparison.OrdinalIgnoreCase);
                    return udResult.Played == wantWatched;
                }
                if (prop4 == "LastPlayed" &&
                    double.TryParse(valStr4, System.Globalization.NumberStyles.Any,
                                    System.Globalization.CultureInfo.InvariantCulture, out var days4))
                {
                    DateTimeOffset? lpDate4 = item.GetType().Name.Contains("Series") && seriesLastPlayedCache != null
                        ? GetSeriesLastPlayed(_userManager.GetUserById(guid4)!, item, seriesLastPlayedCache, userDataCache)
                        : _playHistory != null && _userManager.GetUserById(guid4) is User _u4 ? Played(_u4, item, udResult.LastPlayedDate)
                        : udResult.LastPlayedDate;
                    if (!lpDate4.HasValue) return false;
                    return ApplyNumericOp((DateTime.UtcNow - lpDate4.Value).TotalDays, op4, days4);
                }
                if (prop4 == "PlayCount" &&
                    double.TryParse(valStr4, System.Globalization.NumberStyles.Any,
                                    System.Globalization.CultureInfo.InvariantCulture, out var count4))
                {
                    return ApplyNumericOp(udResult.PlayCount, op4, count4);
                }
                return false;
            }
            if (parts.Length == 3 && (parts[1] == "contains" || parts[1] == "exact"))
            {
                var tProp = parts[0]; var tOp = parts[1]; var tVal = parts[2].Trim();
                bool exact = tOp == "exact";
                return tProp switch
                {
                    "Title"         => exact ? SplitCommaValues(tVal).Any(v => string.Equals(GetTitleName(item), v, StringComparison.OrdinalIgnoreCase))
                                             : SplitCommaValues(tVal).Any(v => GetTitleName(item)?.IndexOf(v, StringComparison.OrdinalIgnoreCase) >= 0),
                    "EpisodeTitle"  => SplitCommaValues(tVal).Any(v => MatchesEpisodeTitle(item, v, exact, seriesEpisodeNamesCache)),
                    "Overview"      => exact ? SplitCommaValues(tVal).Any(v => string.Equals(item.Overview, v, StringComparison.OrdinalIgnoreCase))
                                             : SplitCommaValues(tVal).Any(v => item.Overview?.IndexOf(v, StringComparison.OrdinalIgnoreCase) >= 0),
                    "Studio"        => exact ? item.Studios != null && SplitCommaValues(tVal).Any(v => item.Studios.Any(s => string.Equals(s, v, StringComparison.OrdinalIgnoreCase)))
                                             : SplitCommaValues(tVal).Any(v => MatchesAny(item.Studios, v)),
                    "Genre"         => exact ? item.Genres != null && SplitCommaValues(tVal).Any(v => item.Genres.Any(g => string.Equals(g, v, StringComparison.OrdinalIgnoreCase)))
                                             : SplitCommaValues(tVal).Any(v => MatchesAny(item.Genres, v)),
                    "Tag"           => exact ? itemTags != null && SplitCommaValues(tVal).Any(v => itemTags.Any(t => string.Equals(t, v, StringComparison.OrdinalIgnoreCase)))
                                             : itemTags != null && SplitCommaValues(tVal).Any(v => MatchesAny(itemTags, v)),
                    "ContentRating" => exact ? SplitCommaValues(tVal).Any(v => string.Equals(item.OfficialRating, v, StringComparison.OrdinalIgnoreCase))
                                             : SplitCommaValues(tVal).Any(v => item.OfficialRating?.IndexOf(v, StringComparison.OrdinalIgnoreCase) >= 0),
                    "AudioLanguage" => exact ? audioLanguages != null && SplitCommaValues(tVal).Any(v => audioLanguages.Contains(v))
                                             : audioLanguages != null && SplitCommaValues(tVal).Any(v => audioLanguages.Any(l => l.IndexOf(v, StringComparison.OrdinalIgnoreCase) >= 0)),
                    "Actor"         => personCache != null && (exact
                                        ? SplitCommaValues(tVal).Any(n => personCache.TryGetValue("Actor:exact:" + n, out var aIds3) && aIds3.Contains(item.InternalId))
                                        : SplitCommaValues(tVal).Any(n => personCache.TryGetValue("Actor:contains:" + n, out var aIdsC) && aIdsC.Contains(item.InternalId))),
                    "Director"      => personCache != null && (exact
                                        ? SplitCommaValues(tVal).Any(n => personCache.TryGetValue("Director:exact:" + n, out var dIds3) && dIds3.Contains(item.InternalId))
                                        : SplitCommaValues(tVal).Any(n => personCache.TryGetValue("Director:contains:" + n, out var dIdsC) && dIdsC.Contains(item.InternalId))),
                    "Writer"        => personCache != null && (exact
                                        ? SplitCommaValues(tVal).Any(n => personCache.TryGetValue("Writer:exact:" + n, out var wIds3) && wIds3.Contains(item.InternalId))
                                        : SplitCommaValues(tVal).Any(n => personCache.TryGetValue("Writer:contains:" + n, out var wIdsC) && wIdsC.Contains(item.InternalId))),
                    "Artist"        => SplitCommaValues(tVal).Any(v => MatchesArtistOrAlbumArtist(item, v, exact)),
                    "Album"         => SplitCommaValues(tVal).Any(v => MatchesAlbumTitle(item, v, exact)),
                    "FolderPath"    => exact
                                        ? SplitCommaValues(tVal).Any(v => string.Equals(item.Path, v, StringComparison.OrdinalIgnoreCase))
                                        : SplitCommaValues(tVal).Any(v => !string.IsNullOrEmpty(item.Path) && item.Path.IndexOf(v, StringComparison.OrdinalIgnoreCase) >= 0),
                    "Country"       => exact
                                        ? item.ProductionLocations != null && SplitCommaValues(tVal).Any(v => item.ProductionLocations.Any(c => string.Equals(c, v, StringComparison.OrdinalIgnoreCase)))
                                        : item.ProductionLocations != null && SplitCommaValues(tVal).Any(v => MatchesAny(item.ProductionLocations, v)),
                    _ => false
                };
            }
            if (parts.Length == 3 &&
                (parts[0] == "DateAdded" || parts[0] == "DateModified") &&
                DateTime.TryParseExact(parts[2], "yyyy-MM-dd",
                    System.Globalization.CultureInfo.InvariantCulture,
                    System.Globalization.DateTimeStyles.None, out var calendarDate))
            {
                // A calendar date (Date mode) is a day in server time, like the date rules in Schedule.
                // Date modified comes from the same cached "days ago" as the Days-ago rule.
                DateTime? itemUtc = parts[0] == "DateAdded"
                    ? RecentTvDates.OwnDate(item).UtcDateTime
                    : (cachedDateModifiedDays ?? TryGetDateModified(item)) is double modifiedDays
                        ? DateTime.UtcNow.AddDays(-modifiedDays) : (DateTime?)null;
                if (!itemUtc.HasValue) return false;
                return ApplyDateOp(itemUtc.Value.ToLocalTime().Date, parts[1], calendarDate.Date);
            }
            if (parts.Length == 3 && double.TryParse(parts[2],
                System.Globalization.NumberStyles.Any,
                System.Globalization.CultureInfo.InvariantCulture, out var num))
            {
                double? v = parts[0] switch
                {
                    // float → double without rounding turns 7.2 into 7.1999998…, so ">= 7.2" would skip
                    // exact 7.2s (and 6.9 into 6.9000001…). Ratings have at most 3 decimals.
                    "CommunityRating" => item.CommunityRating.HasValue ? Math.Round((double)item.CommunityRating.Value, 4) : (double?)null,
                    TmdbRatings.RatingProp => _tmdb?.Value(item, false),
                    TmdbRatings.VotesProp  => _tmdb?.Value(item, true),
                    "Year"            => (double?)item.ProductionYear,
                    "Runtime"         => item.RunTimeTicks.HasValue
                                        ? (double?)(item.RunTimeTicks.Value / TimeSpan.TicksPerMinute) : null,
                    "DateAdded"       => (double?)(DateTime.UtcNow - RecentTvDates.OwnDate(item)).TotalDays,
                    "DateModified"    => cachedDateModifiedDays ?? TryGetDateModified(item),
                    "FileSize"        => cachedFileSizeMb ?? TryGetFileSize(item),
                    "BitRate"          => cachedBitRate,
                    "SampleRate"       => cachedSampleRate,
                    "BitsPerSample"    => cachedBitsPerSample,
                    "TrackNumber"      => cachedTrackNumber,
                    "DiscNumber"       => cachedDiscNumber,
                    "WatchedByCount"   => (double?)CountWatchedByUsers(item, preloadedUsers, userDataCache),
                    _ => null
                };
                if (!v.HasValue) return false;
                return ApplyNumericOp(v.Value, parts[1], num);
            }
            return c switch
            {
                "4K" => is4k, "8K" => is8k, "1440p" => is1440, "1080p" => is1080, "720p" => is720, "SD" => isSd,
                "HEVC" => isHevc, "AV1" => isAv1, "H264" => isH264,
                "HDR" => isHdr || isDv, "HDR10" => isHdr10, "DolbyVision" => isDv,
                "Atmos" => isAtmos, "TrueHD" => isTrueHd, "DtsHdMa" => isDtsHdMa,
                "DTS" => isDts, "AC3" => isAc3, "AAC" => isAac,
                "7.1" => is71, "5.1" => is51, "Stereo" => isStereo, "Mono" => isMono,
                _ => false
            };
            } // EvaluateCriterionCore
        }

        // Rules of the form <prop>:<user or days>:<op>:<value> — none of their fields is free text.
        private static readonly HashSet<string> UserDataRuleProps = new HashSet<string>(StringComparer.Ordinal)
            { "Popular", "IsPlayed", "LastPlayed", "PlayCount" };

        // A text rule as {prop, value} or {prop, contains|exact, value}; the value keeps any ':' in it.
        internal static string[] SplitTextCriterion(string c)
        {
            int i = c.IndexOf(':');
            if (i < 0) return new[] { c };
            var prop = c.Substring(0, i);
            var rest = c.Substring(i + 1);
            int j = rest.IndexOf(':');
            if (j > 0)
            {
                var op = rest.Substring(0, j);
                if (op == "contains" || op == "exact") return new[] { prop, op, rest.Substring(j + 1) };
            }
            return new[] { prop, rest };
        }

        private static bool MatchesAny(string[] values, string search) =>
            values != null && values.Any(v =>
                v.IndexOf(search, StringComparison.OrdinalIgnoreCase) >= 0);

        private static string[] SplitCommaValues(string val) =>
            val.Split(new[] { '\n', '\r' }, StringSplitOptions.RemoveEmptyEntries)
               .Select(v => v.Trim()).Where(v => v.Length > 0).ToArray();

        private static bool MatchesImdbId(string? itemImdb, string val) =>
            !string.IsNullOrEmpty(itemImdb) &&
            val.Split(new[] { '\n', '\r' }, StringSplitOptions.RemoveEmptyEntries)
               .Any(id => string.Equals(itemImdb, id.Trim(), StringComparison.OrdinalIgnoreCase));

        private static bool MatchesPerson(BaseItem item, string name, string type)
        {
            try
            {
                dynamic dynItem = item;
                var people = dynItem.People;
                if (people == null) return false;
                foreach (dynamic p in people)
                {
                    string pType = p.Type?.ToString() ?? "";
                    string pName = p.Name ?? "";
                    if (string.Equals(pType, type, StringComparison.OrdinalIgnoreCase) &&
                        pName.IndexOf(name, StringComparison.OrdinalIgnoreCase) >= 0)
                        return true;
                }
            }
            catch { }
            return false;
        }

        private static string? GetTitleName(BaseItem item)
        {
            if (item.GetType().Name.Contains("Episode"))
            {
                try { return ((dynamic)item).Series?.Name as string; } catch { }
                return null;
            }
            return item.Name;
        }

        // Criteria that read a file's video/audio details (ExtractMediaInfo): the bare flags
        // ("4K", "HEVC", "Atmos", "5.1", …) and these properties. Reading the details costs a
        // lookup per title (and per show), so it is skipped when no criterion needs them.
        // DateModified is not one: it is a plain item field, read from the item (a show's own date).
        private static readonly HashSet<string> MediaDetailProperties = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "AudioLanguage", "FileSize", "BitRate", "SampleRate", "BitsPerSample", "TrackNumber", "DiscNumber"
        };

        private static bool NeedsMediaDetails(TagConfig tagConfig)
            => GetAllCriteria(tagConfig).Any(IsFileCriterion);

        private static IEnumerable<string> GetAllCriteria(TagConfig tagConfig)
        {
            var fromFilters = tagConfig.MediaInfoFilters?.SelectMany(f => f.Criteria ?? Enumerable.Empty<string>())
                ?? Enumerable.Empty<string>();
            var fromConditions = tagConfig.MediaInfoConditions?.AsEnumerable()
                ?? Enumerable.Empty<string>();
            return fromFilters.Concat(fromConditions);
        }

        // Returns the legacy single target type for backwards compat (MediaInfoTargetType or MediaInfoSeasonMode)
        private static string EffectiveLegacyTargetType(TagConfig tagConfig)
        {
            if (!string.IsNullOrEmpty(tagConfig.MediaInfoTargetType))
                return tagConfig.MediaInfoTargetType;
            if (tagConfig.MediaInfoSeasonMode && tagConfig.SourceType == "MediaInfo")
                return "Season";
            return "";
        }

        // Effective tag output targets (new fields → old MediaInfoTarget* → legacy string)
        private static (bool ep, bool sea, bool ser) EffectiveTagTargets(TagConfig tc)
        {
            if (tc.TagTargetEpisode || tc.TagTargetSeason || tc.TagTargetSeries)
                return (tc.TagTargetEpisode, tc.TagTargetSeason, tc.TagTargetSeries);
            if (tc.MediaInfoTargetEpisode || tc.MediaInfoTargetSeason || tc.MediaInfoTargetSeries)
                return (tc.MediaInfoTargetEpisode, tc.MediaInfoTargetSeason, tc.MediaInfoTargetSeries);
            var leg = EffectiveLegacyTargetType(tc);
            return (leg == "Episode", leg == "Season", leg == "Series");
        }

        // Effective collection output targets (same fallback chain)
        private static (bool ep, bool sea, bool ser) EffectiveCollectionTargets(TagConfig tc)
        {
            if (tc.CollectionTargetEpisode || tc.CollectionTargetSeason || tc.CollectionTargetSeries)
                return (tc.CollectionTargetEpisode, tc.CollectionTargetSeason, tc.CollectionTargetSeries);
            if (tc.MediaInfoTargetEpisode || tc.MediaInfoTargetSeason || tc.MediaInfoTargetSeries)
                return (tc.MediaInfoTargetEpisode, tc.MediaInfoTargetSeason, tc.MediaInfoTargetSeries);
            var leg = EffectiveLegacyTargetType(tc);
            return (leg == "Episode", leg == "Season", leg == "Series");
        }

        // Returns true if episodes should be scanned — only when MediaType:Episode is explicitly set
        private static bool TagConfigTargetsEpisodes(TagConfig tagConfig) =>
            GetAllCriteria(tagConfig).Any(c =>
                c.TrimStart('!').StartsWith("MediaType:Episode", StringComparison.OrdinalIgnoreCase));

        // Returns true if any active MediaInfo group references music-specific criteria
        private static bool ConfigNeedsMusicItems(PluginConfiguration config) =>
            config.Tags.Any(t => t.Active && t.SourceType == "MediaInfo"
                && GetAllCriteria(t).Any(c => {
                    var s = c.TrimStart('!');
                    return s.StartsWith("MediaType:Audio", StringComparison.OrdinalIgnoreCase)
                        || s.StartsWith("MediaType:MusicVideo", StringComparison.OrdinalIgnoreCase)
                        || s.StartsWith("MediaType:MusicAlbum", StringComparison.OrdinalIgnoreCase)
                        || s.StartsWith("MediaType:MusicArtist", StringComparison.OrdinalIgnoreCase)
                        || s.StartsWith("Artist:", StringComparison.OrdinalIgnoreCase)
                        || s.StartsWith("Album:", StringComparison.OrdinalIgnoreCase)
                        || s.StartsWith("BitRate:", StringComparison.OrdinalIgnoreCase)
                        || s.StartsWith("SampleRate:", StringComparison.OrdinalIgnoreCase)
                        || s.StartsWith("BitsPerSample:", StringComparison.OrdinalIgnoreCase)
                        || s.StartsWith("TrackNumber:", StringComparison.OrdinalIgnoreCase)
                        || s.StartsWith("DiscNumber:", StringComparison.OrdinalIgnoreCase);
                }));

        // Builds the IncludeItemTypes array, adding music types only when the config needs them
        private static string[] BuildItemTypes(PluginConfiguration config)
        {
            var types = new List<string> { "Movie", "Series" };
            if (ConfigNeedsMusicItems(config))
                types.AddRange(new[] { "Audio", "MusicVideo", "MusicAlbum", "MusicArtist" });
            return types.ToArray();
        }

        // Returns true if the item type is a taggable top-level item (Movie, Series, or music types)
        internal static bool IsTaggableTopLevelItem(BaseItem item)
        {
            var name = item.GetType().Name;
            return name.Contains("Movie") || name.Contains("Series")
                || name.Contains("MusicAlbum") || name.Contains("MusicArtist")
                || name.Contains("MusicVideo") || name.Contains("Audio");
        }

        // Matches an item's artist or album artist against a search name
        private static bool MatchesArtistOrAlbumArtist(BaseItem item, string name, bool exact)
        {
            try
            {
                dynamic d = item;
                try
                {
                    string albumArtist = d.AlbumArtist ?? "";
                    if (exact ? string.Equals(albumArtist, name, StringComparison.OrdinalIgnoreCase)
                              : albumArtist.IndexOf(name, StringComparison.OrdinalIgnoreCase) >= 0)
                        return true;
                }
                catch { }
                try
                {
                    System.Collections.IEnumerable artists = d.Artists;
                    if (artists != null)
                        foreach (string a in artists)
                            if (a != null && (exact ? string.Equals(a, name, StringComparison.OrdinalIgnoreCase)
                                                    : a.IndexOf(name, StringComparison.OrdinalIgnoreCase) >= 0))
                                return true;
                }
                catch { }
            }
            catch { }
            return false;
        }

        // Matches an item's Album property against a search name
        private static bool MatchesAlbumTitle(BaseItem item, string name, bool exact)
        {
            try
            {
                dynamic d = item;
                string album = d.Album ?? "";
                return exact ? string.Equals(album, name, StringComparison.OrdinalIgnoreCase)
                             : album.IndexOf(name, StringComparison.OrdinalIgnoreCase) >= 0;
            }
            catch { return false; }
        }

        // Returns the number of non-disabled users who have marked the item as played
        private int CountWatchedByUsers(BaseItem item,
            User[]? users,
            Dictionary<(Guid, long), (bool Played, DateTimeOffset? LastPlayedDate, int PlayCount)>? userDataCache)
        {
            if (users == null || users.Length == 0) return 0;
            int count = 0;
            foreach (var u in users)
            {
                var k = (u.Id, item.InternalId);
                bool played;
                if (userDataCache != null && userDataCache.TryGetValue(k, out var cd))
                    played = cd.Played;
                else
                {
                    var ud = UserDataOf(u, item);
                    played = ud.Played;
                    if (userDataCache != null) userDataCache[k] = ud;
                }
                if (played) count++;
            }
            return count;
        }

        private static bool TagConfigIncludesParentSeries(TagConfig tagConfig) =>
            GetAllCriteria(tagConfig).Any(c =>
                c.TrimStart('!').Equals("MediaType:EpisodeIncludeSeries", StringComparison.OrdinalIgnoreCase));

        private static bool TagConfigTargetsSeason(TagConfig tagConfig)
        {
            var (_, tSea, _) = EffectiveTagTargets(tagConfig);
            var (_, cSea, _) = EffectiveCollectionTargets(tagConfig);
            return tSea || cSea;
        }

        private List<BaseItem> ResolveParentSeasons(IEnumerable<BaseItem> matchedEpisodes)
        {
            var seasonIds = new HashSet<long>();
            var seasons = new List<BaseItem>();
            foreach (var ep in matchedEpisodes)
            {
                var parent = ep.Parent;
                if (parent != null && parent.GetType().Name.Contains("Season"))
                {
                    if (seasonIds.Add(parent.InternalId))
                        seasons.Add(parent);
                }
            }
            return seasons;
        }

        private List<BaseItem> ResolveParentSeries(IEnumerable<BaseItem> matchedEpisodes)
        {
            var seriesIds = new HashSet<long>();
            var seriesList = new List<BaseItem>();
            foreach (var ep in matchedEpisodes)
            {
                BaseItem? seriesItem = null;
                var parent = ep.Parent;
                if (parent != null)
                {
                    if (parent.GetType().Name.Contains("Series"))
                        seriesItem = parent;
                    else if (parent.GetType().Name.Contains("Season") && parent.Parent != null && parent.Parent.GetType().Name.Contains("Series"))
                        seriesItem = parent.Parent;
                }
                if (seriesItem != null && seriesIds.Add(seriesItem.InternalId))
                    seriesList.Add(seriesItem);
            }
            return seriesList;
        }

        // Expand down: series → all child seasons (Season.Parent = Series)
        private List<BaseItem> ResolveChildSeasons(IEnumerable<BaseItem> matchedSeries)
        {
            var seriesIds = new HashSet<long>(matchedSeries
                .Where(i => i.GetType().Name.Contains("Series"))
                .Select(i => i.InternalId));
            if (seriesIds.Count == 0) return new List<BaseItem>();

            var seasonIds = new HashSet<long>();
            var seasons = new List<BaseItem>();
            var allSeasons = _libraryManager.GetItemList(new InternalItemsQuery
            {
                IncludeItemTypes = new[] { "Season" },
                Recursive = true,
                IsVirtualItem = false
            });
            foreach (var s in allSeasons)
            {
                var parentId = s.Parent?.InternalId ?? 0;
                if (parentId != 0 && seriesIds.Contains(parentId) && seasonIds.Add(s.InternalId))
                    seasons.Add(s);
            }
            return seasons;
        }

        // Expand down: series → all child episodes (Episode.Parent = Season, Season.Parent = Series)
        private List<BaseItem> ResolveChildEpisodes(IEnumerable<BaseItem> matchedSeries)
        {
            var seriesIds = new HashSet<long>(matchedSeries
                .Where(i => i.GetType().Name.Contains("Series"))
                .Select(i => i.InternalId));
            if (seriesIds.Count == 0) return new List<BaseItem>();

            var episodeIds = new HashSet<long>();
            var episodes = new List<BaseItem>();
            var allEpisodes = _libraryManager.GetItemList(new InternalItemsQuery
            {
                IncludeItemTypes = new[] { "Episode" },
                Recursive = true,
                IsVirtualItem = false
            });
            foreach (var ep in allEpisodes)
            {
                var seriesId = ep.Parent?.Parent?.InternalId ?? 0;
                if (seriesId != 0 && seriesIds.Contains(seriesId) && episodeIds.Add(ep.InternalId))
                    episodes.Add(ep);
            }
            return episodes;
        }


        private bool MatchesEpisodeTitle(BaseItem item, string val, bool exact,
            Dictionary<long, List<string>>? seriesEpisodeNamesCache = null)
        {
            Func<string?, bool> matches = exact
                ? (n => string.Equals(n, val, StringComparison.OrdinalIgnoreCase))
                : (n => n?.IndexOf(val, StringComparison.OrdinalIgnoreCase) >= 0);

            var typeName = item.GetType().Name;

            if (typeName.Contains("Movie"))   return false;
            if (typeName.Contains("Episode")) return matches(item.Name);
            if (typeName.Contains("Series"))
            {
                if (seriesEpisodeNamesCache != null && seriesEpisodeNamesCache.TryGetValue(item.InternalId, out var names))
                    return names.Any(n => matches(n));
                var episodes = _libraryManager.GetItemList(new InternalItemsQuery
                {
                    IncludeItemTypes = new[] { "Episode" },
                    Parent = item,
                    Recursive = true
                });
                return episodes.Any(ep => matches(ep.Name));
            }
            return false;
        }

        private static bool ApplyNumericOp(double v, string op, double num) => op switch
        {
            ">"  => v > num,
            ">=" => v >= num,
            "<"  => v < num,
            "<=" => v <= num,
            "="  => Math.Abs(v - num) < 0.01,
            _ => false
        };

        private static bool ApplyDateOp(DateTime date, string op, DateTime target) => op switch
        {
            ">"  => date > target,
            ">=" => date >= target,
            "<"  => date < target,
            "<=" => date <= target,
            "="  => date == target,
            _ => false
        };

        private static double? TryGetDateModified(BaseItem item)
        {
            // Emby's DateModified is a DateTimeOffset (a DateTime on older servers); reading it as a
            // DateTime threw, so Date Modified rules matched nothing.
            try
            {
                dynamic d = item;
                object value = d.DateModified;
                DateTime? utc = value is DateTimeOffset o ? o.UtcDateTime : value is DateTime t ? t.ToUniversalTime() : (DateTime?)null;
                return utc.HasValue && utc.Value.Year > 1 ? (DateTime.UtcNow - utc.Value).TotalDays : (double?)null;
            }
            catch { return null; }
        }

        private static double? TryGetFileSize(BaseItem item)
        {
            try { dynamic d = item; long? sz = d.Size; return sz.HasValue ? (double?)(sz.Value / 1048576.0) : null; }
            catch { return null; }
        }

        // ───────────────────────── Execution log helpers ─────────────────────────
        // Everything below only formats log output; none of it affects what the run does.

        /// <summary>Short, user-facing label for a group's source: "Trakt", "AI · OpenAI", "Smart playlist"...</summary>
        private static string DescribeSource(TagConfig tc)
        {
            switch (tc.SourceType)
            {
                case "MediaInfo":       return "Smart playlist";
                case "LocalCollection": return "Local collection";
                case "LocalPlaylist":   return "Local playlist";
                case "Manual":          return "Manual list";
                case "NextWatch":       return "Your Next Watch";
                case RecentTv.Type:     return "Recently Added TV";
                case "AI":              return "AI · " + (string.IsNullOrWhiteSpace(tc.AiProvider) ? "unknown provider" : AiConnection.Label(tc.AiProvider));
                default:
                    var url = tc.Url ?? "";
                    if (string.IsNullOrWhiteSpace(url)) return "External list";
                    switch (ListFetcher.ListProvider(url))
                    {
                        case "Mdblist": return "MDBList";
                        case "Tmdb": return "TMDb";
                        case "Trakt": return "Trakt";
                        default: return "JSON list";
                    }
            }
        }

        /// <summary>One debug line describing where a group's items come from and which features it drives.</summary>
        private string DescribeSourceDetail(TagConfig tc, int effectiveLimit)
        {
            var parts = new List<string> { "Source: " + DescribeSource(tc) };
            switch (tc.SourceType)
            {
                case "MediaInfo":
                    parts.Add($"{tc.MediaInfoFilters?.Count ?? 0} filter groups, {GetAllCriteria(tc).Count()} conditions");
                    break;
                case "LocalCollection":
                case "LocalPlaylist":
                    parts.Add($"'{tc.LocalSourceId}'");
                    break;
                case "Manual":
                    parts.Add($"{tc.ManualItemIds?.Count ?? 0} hand-picked items");
                    break;
                case "NextWatch":
                    parts.Add($"{NextWatchUserIds(tc).Count} user(s), {(tc.Limit > 0 ? tc.Limit : NextWatchRecommender.DefaultLimit)} picks each");
                    break;
                case RecentTv.Type:
                    parts.Add(tc.RecentMultiplePerShow ? "multiple entries per show" : "one entry per show");
                    break;
                case "AI":
                    parts.Add($"prompt {tc.AiPrompt?.Length ?? 0} chars" + (tc.AiIncludeRecentlyWatched ? ", includes watch history" : ""));
                    break;
                default:
                    parts.Add(tc.Url ?? "");
                    break;
            }
            if (tc.SourceType != "MediaInfo" && (tc.MediaInfoFilters?.Count > 0 || tc.MediaInfoConditions?.Count > 0))
                parts.Add($"{GetAllCriteria(tc).Count()} extra filter conditions");
            parts.Add(RandomPick.On(tc) ? $"random pick of {tc.Limit} every {RandomPick.EveryLabel(tc, Plugin.Instance?.Configuration)}"
                : effectiveLimit >= NoLimit ? "no limit" : $"limit {effectiveLimit}");
            if (RandomPick.HasPinned(tc)) parts.Add($"{tc.PinnedItemIds.Count} pinned titles");
            if ((tc.Blacklist?.Count ?? 0) > 0) parts.Add($"{tc.Blacklist!.Count} blacklisted");
            var features = new List<string>();
            if (tc.EnableTag && !tc.OnlyCollection) features.Add("tag");
            if (tc.EnableCollection) features.Add("collection");
            if (tc.EnablePlaylist) features.Add("playlist");
            if (SourceTopLists.PlainRow(tc)) features.Add("home section");
            if (SourceTopLists.IsOn(tc)) features.Add("top-list");
            if (features.Count > 0) parts.Add("creates: " + string.Join(", ", features));
            return string.Join("  ·  ", parts);
        }

        /// <summary>
        /// The one-line live progress entry written under "» Fetching sources" as soon as a group
        /// has been fetched (or skipped / failed).
        /// </summary>
        private void WriteFetchLine(GroupRunStats gs)
        {
            string head = $"[{gs.GroupIndex}/{gs.GroupTotal}] {gs.DisplayName}  ({gs.SourceLabel})";
            if (gs.Skipped)
            {
                _log.Skip($"{head}  ·  skipped: {gs.SkipReason}");
                return;
            }
            if (gs.ErrorMessage != null)
            {
                _log.Error($"{head}  ·  {gs.ErrorMessage}");
                return;
            }
            if (gs.Errors.Count > 0)
            {
                int more = gs.Errors.Count - 1 + gs.Warnings.Count;
                _log.Error($"{head}  ·  {gs.Errors[0]}{(more > 0 ? $"  (+{more} more, see results)" : "")}");
                return;
            }
            if (gs.Warnings.Count > 0)
            {
                _log.Warn($"{head}  ·  {gs.Warnings[0]}{(gs.Warnings.Count > 1 ? $"  (+{gs.Warnings.Count - 1} more, see results)" : "")}");
                return;
            }
            _log.Info("    " + head + "  ·  " + DescribeSourceCounts(gs));
        }

        private static string DescribeSourceCounts(GroupRunStats gs)
        {
            if (gs.BoxSetHse) return gs.BoxSetTaggedCount > 0 ? $"{RunLog.Plural(gs.BoxSetTaggedCount, "collection")} tagged" : "collection not found";
            if (gs.SourceType == "MediaInfo") return $"scanned {gs.ListCount:N0} items, {gs.MatchCount} matched";
            if (gs.SourceType == "NextWatch") return $"{RunLog.Plural(gs.ListCount, "user")}, {gs.MatchCount} picks";
            if (gs.RecentEntries != null) return gs.RecentEntries;
            if (gs.SourceType == "LocalCollection" || gs.SourceType == "LocalPlaylist" || gs.SourceType == "Manual") return $"{gs.ListCount} in source, {gs.MatchCount} matched";
            return $"{gs.ListCount} in list, {gs.MatchCount} in your library";
        }

        // A group with several URLs has one block per URL; its tag and collection lines are the
        // group's and are shown once (full run only; null = show them).
        private HashSet<string>? _resultsShown;
        private bool FirstShown(string key) => _resultsShown == null || _resultsShown.Add(key);

        /// <summary>The per-group block under "Results" — identical for full and single runs.</summary>
        private void WriteGroupBlock(GroupRunStats gs, bool dryRun, bool logMissing)
        {
            _log.Info($"[{gs.GroupIndex}/{gs.GroupTotal}] {gs.DisplayName}  ({gs.SourceLabel})");
            if (gs.Skipped)
            {
                _log.Skip($"Skipped: {gs.SkipReason}");
                _log.Blank();
                return;
            }
            if (gs.ErrorMessage != null)
            {
                _log.Error($"Failed: {gs.ErrorMessage}");
                _log.Detail("Tags, collection and playlist were left unchanged (safety)");
                _log.Blank();
                return;
            }

            bool isRemote = gs.SourceType == "External" || gs.SourceType == "AI" || string.IsNullOrEmpty(gs.SourceType);
            if (gs.BoxSetHse)
            {
                if (gs.BoxSetTaggedCount > 0)
                    _log.Ok($"{RunLog.Plural(gs.BoxSetTaggedCount, "collection")} tagged with \"{gs.TagName}\"");
            }
            else if (gs.SourceType == "MediaInfo")
                _log.Ok($"Scanned {gs.ListCount:N0} items  ·  {gs.MatchCount} matched your conditions");
            else if (gs.SourceType == "NextWatch")
                _log.Ok($"Your Next Watch: {RunLog.Plural(gs.ListCount, "user")}  ·  {gs.MatchCount} picks in total");
            else if (gs.RecentEntries != null)
                _log.Ok($"Latest additions: {gs.RecentEntries}");
            else if (gs.SourceType == "LocalCollection" || gs.SourceType == "LocalPlaylist")
            {
                if (gs.ListCount > 0) _log.Ok($"Source: {gs.ListCount} items  ·  {gs.MatchCount} matched");
            }
            else if (gs.ListCount > 0)
                _log.Ok($"List: {gs.ListCount} items  ·  {gs.MatchCount} in your library");
            // A list that came back empty has its own warning / error below.
            if (gs.LimitShort != null && !(isRemote && gs.ListCount == 0)) _log.Warn($"Found {gs.LimitShort} (Max items)");

            if (gs.EnableTag && !gs.BoxSetHse && FirstShown("tag:" + gs.TagName))
            {
                var tagLabel = gs.Tags.Count > 1 ? "Tags " + string.Join(", ", gs.Tags.Select(t => $"\"{t}\"")) : $"Tag \"{gs.TagName}\"";
                if (dryRun) _log.Skip($"{tagLabel}: would add {gs.TagsAdded}, remove {gs.TagsRemoved} (dry run)");
                else if (gs.TagsAdded == 0 && gs.TagsRemoved == 0) _log.Ok($"{tagLabel}: up to date");
                else _log.Ok($"{tagLabel}: +{gs.TagsAdded} added, -{gs.TagsRemoved} removed");
            }

            if (gs.EnableCollection && FirstShown("coll:" + gs.CollectionName))
            {
                if (dryRun) _log.Skip($"Collection \"{gs.CollectionName}\": not changed (dry run)");
                else if (gs.CollectionCreated) _log.Ok($"Collection \"{gs.CollectionName}\": created with {RunLog.Plural(gs.CollectionItemsAdded, "item")}");
                else if (gs.CollectionItemsAdded > 0 || gs.CollectionItemsRemoved > 0) _log.Ok($"Collection \"{gs.CollectionName}\": updated (+{gs.CollectionItemsAdded}, -{gs.CollectionItemsRemoved})");
                else if (gs.MatchCount == 0) _log.Skip($"Collection \"{gs.CollectionName}\": left unchanged — no items matched");
                else _log.Ok($"Collection \"{gs.CollectionName}\": up to date");
            }

            if (gs.EnablePlaylist)
            {
                if (dryRun) _log.Skip($"Playlist \"{gs.PlaylistName}\": not changed (dry run)");
                else if (gs.PlaylistUsersFailed > 0) _log.Warn($"Playlist \"{gs.PlaylistName}\": failed for {RunLog.Plural(gs.PlaylistUsersFailed, "user")}");
                else if (gs.PlaylistUsersCreated > 0 || gs.PlaylistUsersUpdated > 0)
                {
                    var p = new List<string>();
                    if (gs.PlaylistUsersCreated > 0) p.Add($"created for {RunLog.Plural(gs.PlaylistUsersCreated, "user")}");
                    if (gs.PlaylistUsersUpdated > 0) p.Add($"updated for {RunLog.Plural(gs.PlaylistUsersUpdated, "user")}");
                    _log.Ok($"Playlist \"{gs.PlaylistName}\": {string.Join(", ", p)}");
                }
                else if (gs.PlaylistUsersTotal == 0) _log.Skip($"Playlist \"{gs.PlaylistName}\": no users selected");
                else if (!gs.Warnings.Any(w => w.StartsWith("Playlist", StringComparison.OrdinalIgnoreCase)))
                    _log.Ok($"Playlist \"{gs.PlaylistName}\": up to date for {RunLog.Plural(gs.PlaylistUsersTotal, "user")}");
            }

            if (gs.EnableHomeSection)
            {
                if (dryRun) _log.Skip("Home section: not changed (dry run)");
                else if (gs.HomeSectionSynced) _log.Ok($"Home section: synced for {RunLog.Plural(gs.HomeSectionUserCount, "user")}");
                else if (gs.HomeSectionRemoved) _log.Skip("Home section: removed");
                else _log.Skip("Home section: not synced");
            }

            foreach (var e in gs.Errors) _log.Error(e);
            foreach (var w in gs.Warnings) _log.Warn(w);

            if (isRemote && gs.MissingItems.Count > 0)
            {
                if (logMissing)
                {
                    _log.Skip($"Missing from your library ({gs.MissingItems.Count}):");
                    foreach (var m in gs.MissingItems) _log.Detail(m);
                }
                else
                {
                    _log.Skip($"{RunLog.Plural(gs.MissingItems.Count, "title is", "titles are")} not in your library (enable \"Log missing movies and shows\" in Settings to list them)");
                }
            }
            _log.Blank();
        }

        /// <summary>Results block + Summary for a single-group run.</summary>
        private void WriteSingleRunFooter(GroupRunStats gs, DateTime startTime, bool dryRun, bool logMissing)
        {
            if (_pickOnly || _timedRun) LastSingleRun = gs;   // read and let go by RunRandomPickAsync / RunTimedAsync
            _log.Blank();
            _log.Info("Results");
            WriteGroupBlock(gs, dryRun, logMissing);
            if (_preview == null && !dryRun) RecordGroupIssues(new[] { gs });

            int failed = gs.ErrorMessage != null || gs.Errors.Count > 0 ? 1 : 0;
            int warned = failed == 0 && gs.Warnings.Count > 0 ? 1 : 0;
            string finalStatus = BuildFinalStatus(dryRun, failed, warned);
            LastRunStatus = $"{finalStatus} ({DateTime.Now:HH:mm})";

            _log.Rule();
            _log.Info("Summary");
            if (gs.EnableTag && !gs.BoxSetHse)
                _log.Info($"  Tags:          +{gs.TagsAdded} added, -{gs.TagsRemoved} removed");
            if (gs.BoxSetHse)
                _log.Info($"  Collections tagged: {gs.BoxSetTaggedCount}");
            if (gs.EnableCollection)
                _log.Info($"  Collections:   {(gs.CollectionCreated ? 1 : 0)} created, {(!gs.CollectionCreated && (gs.CollectionItemsAdded > 0 || gs.CollectionItemsRemoved > 0) ? 1 : 0)} updated");
            if (gs.EnablePlaylist)
                _log.Info($"  Playlists:     {gs.PlaylistUsersCreated} created, {gs.PlaylistUsersUpdated} updated{(gs.PlaylistUsersFailed > 0 ? $", {gs.PlaylistUsersFailed} failed" : "")}");
            if (gs.EnableHomeSection)
                _log.Info($"  Home sections: {(gs.HomeSectionSynced ? 1 : 0)} synced");
            if (_userStatus?.SummaryLine() is string disabledLine) _log.Info("  " + disabledLine);
            GentleMode.WriteSummary(_log, "  ");
            _log.Info($"  Done in {RunLog.Elapsed(DateTime.Now - startTime)}  ·  {StatusSymbol(failed, warned)} {finalStatus}");
            _log.Rule();
        }

        // Stores each group's warnings / error for the flag on its card (see GroupIssues). A group
        // stored as several flat sources has one stats entry per source; skipped ones are left out.
        private static void RecordGroupIssues(IEnumerable<GroupRunStats> stats, IEnumerable<string>? liveKeys = null)
        {
            var results = stats
                .Where(g => !g.Skipped && g.TagName != null)
                .GroupBy(g => GroupIssues.Key(g.GroupName, g.TagName), StringComparer.OrdinalIgnoreCase)
                .Select(grp =>
                {
                    var first = grp.First();
                    var errors = grp.Where(g => g.ErrorMessage != null).Select(g => g.ErrorMessage!)
                        .Concat(grp.SelectMany(g => g.Errors)).Distinct().ToList();
                    var messages = errors.Concat(grp.SelectMany(g => g.Warnings)).Distinct().ToList();
                    GroupIssue? issue = messages.Count == 0 ? null : new GroupIssue
                    {
                        Level = errors.Count > 0 ? "error" : "warning",
                        Messages = messages,
                        RunUtc = DateTime.UtcNow
                    };
                    return (first.GroupName ?? "", first.TagName!, issue);
                })
                .ToList();
            GroupIssues.Record(results, liveKeys);
        }

        private static string BuildFinalStatus(bool dryRun, int failed, int warned)
        {
            string s = failed > 0 ? $"Completed with {RunLog.Plural(failed, "error")}"
                     : warned > 0 ? $"Completed with {RunLog.Plural(warned, "warning")}"
                     : "Completed";
            return dryRun ? "Dry run — " + s.Replace("Completed", "completed") : s;
        }

        private static string StatusSymbol(int failed, int warned) => failed > 0 ? "✖" : warned > 0 ? "⚠" : "✔";

        /// <summary>Records a home-section warning both in the live log and on the group's stats.</summary>
        private void HsWarn(List<GroupRunStats>? statsList, string tagName, string displayName, string message)
        {
            _log.Warn($"{displayName}: {message}");
            var gs = statsList?.FirstOrDefault(s => s.TagName != null && string.Equals(s.TagName, tagName, StringComparison.OrdinalIgnoreCase));
            gs?.Warnings.Add("Home section: " + message);
        }

        private void WriteMatchedItemsDebug(List<BaseItem> matchedLocalItems)
        {
            if (matchedLocalItems.Count == 0) return;
            _log.Debug($"  Matched items ({matchedLocalItems.Count}):");
            int shown = 0;
            foreach (var mi in matchedLocalItems)
            {
                if (shown >= 50) { _log.Debug($"    … and {matchedLocalItems.Count - shown} more"); break; }
                var yr = mi.ProductionYear.HasValue ? $" ({mi.ProductionYear})" : "";
                var tp = mi.GetType().Name.Contains("Series") ? "Series"
                       : mi.GetType().Name.Contains("Episode") ? "Episode"
                       : mi.GetType().Name.Contains("Season") ? "Season"
                       : "Movie";
                _log.Debug($"    {mi.Name}{yr}  [{tp}]");
                shown++;
            }
        }

        private void WriteTagDiffDebug(Dictionary<string, List<string>>? added, Dictionary<string, List<string>>? removed)
        {
            if (added == null || removed == null) return;
            if (added.Count == 0 && removed.Count == 0) { _log.Debug("  No tag changes"); return; }
            _log.Section("Tags");
            foreach (var tName in added.Keys.Concat(removed.Keys).Distinct(StringComparer.OrdinalIgnoreCase))
            {
                var a = added.GetValueOrDefault(tName) ?? new List<string>();
                var r = removed.GetValueOrDefault(tName) ?? new List<string>();
                _log.Debug($"  {tName}  (+{a.Count} / -{r.Count})");
                int shown = 0;
                foreach (var lbl in a)
                {
                    if (shown >= 30) { _log.Debug($"    … and {a.Count - shown} more added"); break; }
                    _log.Debug($"    + {lbl}"); shown++;
                }
                shown = 0;
                foreach (var lbl in r)
                {
                    if (shown >= 30) { _log.Debug($"    … and {r.Count - shown} more removed"); break; }
                    _log.Debug($"    - {lbl}"); shown++;
                }
            }
        }

        private void WriteExceptionDebug(Exception ex)
        {
            var lines = ex.ToString().Split(new[] { '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries);
            int shown = 0;
            foreach (var line in lines)
            {
                if (shown >= 8) { _log.Debug($"    … {lines.Length - shown} more stack lines"); break; }
                _log.Debug("    " + line.Trim());
                shown++;
            }
        }

        private string BuildRecentlyWatchedContext(TagConfig tagConfig)
        {
            if (!tagConfig.AiIncludeRecentlyWatched || string.IsNullOrWhiteSpace(tagConfig.AiRecentlyWatchedUserId))
                return string.Empty;

            try
            {
                if (!Guid.TryParse(tagConfig.AiRecentlyWatchedUserId, out var userGuid)) return string.Empty;
                var user = _userManager.GetUserById(userGuid);
                if (user == null) return string.Empty;

                int maxCount = tagConfig.AiRecentlyWatchedCount > 0 ? tagConfig.AiRecentlyWatchedCount : 20;

                // Query only played items for this user directly, avoiding per-item GetUserData calls
                var playedLibraryItems = _libraryManager.GetItemList(new InternalItemsQuery
                {
                    IncludeItemTypes = new[] { "Movie", "Series" },
                    User = user,
                    IsPlayed = true,
                    Recursive = true,
                    IsVirtualItem = false
                });

                // With "Ignore titles only marked as watched", a title counts only with a real play.
                var playedItems = playedLibraryItems
                    .Select(item => new { item, lp = Played(user, item, _userDataManager?.GetUserData(user, item)?.LastPlayedDate) })
                    .Where(x => _playHistory == null || x.lp.HasValue)
                    .OrderByDescending(x => x.lp ?? DateTimeOffset.MinValue)
                    .Take(maxCount)
                    .Select(x => x.item)
                    .ToList();

                if (playedItems.Count == 0) return string.Empty;

                var sb = new System.Text.StringBuilder("The user has recently watched these movies and TV shows (most recent first):\n");
                foreach (var item in playedItems)
                {
                    var yearStr = item.ProductionYear.HasValue ? $" ({item.ProductionYear})" : "";
                    var typeStr = item.GetType().Name.Contains("Series") ? "show" : "movie";
                    sb.AppendLine($"- {item.Name}{yearStr} [{typeStr}]");
                }
                sb.AppendLine("Use this to personalize your recommendations.");
                return sb.ToString();
            }
            catch
            {
                return string.Empty;
            }
        }

        private static List<BaseItem> FindByTitleAndYear(List<BaseItem> allItems, string title, int? year)
        {
            if (string.IsNullOrWhiteSpace(title)) return new List<BaseItem>();
            return allItems
                .Where(i =>
                    string.Equals(i.Name, title, StringComparison.OrdinalIgnoreCase)
                    && (year == null || !i.ProductionYear.HasValue || i.ProductionYear == year))
                .ToList();
        }

        // Imported collections (TagConfig.CollectionImported) are never deleted by HSC. Their names
        // are added to this file on every config save and at the start of every run (full sync and
        // Run Group), so the protection stays after the source is changed, switched off or deleted.
        // A name only leaves it when HSC makes a new collection with that name (ForgetImportedCollection).
        // Returns everything protected so far.
        private const string ImportedCollectionsFile = "homescreencompanion_collections_imported.txt";
        private static readonly object _importedFileLock = new object();
        internal static HashSet<string> RecordImportedCollections(PluginConfiguration? cfg)
        {
            var set = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var dir = Plugin.Instance?.DataFolderPath;
            if (string.IsNullOrEmpty(dir)) return set;
            var path = Path.Combine(dir, ImportedCollectionsFile);
            lock (_importedFileLock)
            {
                try { if (File.Exists(path)) foreach (var l in File.ReadAllLines(path)) if (l.Trim().Length > 0) set.Add(l.Trim()); } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                int before = set.Count;
                foreach (var tc in (cfg?.Tags ?? new List<TagConfig>()).Where(t => t.CollectionImported))
                {
                    string cn = string.IsNullOrWhiteSpace(tc.CollectionName) ? (tc.Tag ?? "").Trim() : tc.CollectionName.Trim();
                    if (cn.Length > 0) set.Add(cn);
                }
                if (set.Count != before)
                    try { Directory.CreateDirectory(dir); File.WriteAllLines(path, set.OrderBy(n => n, StringComparer.OrdinalIgnoreCase)); } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
            return set;
        }

        // HSC just made collection <name>, so no collection with that name was in Emby: the imported
        // one is gone (deleted in Emby, or the source's collection name was changed). The new one is
        // HSC's own: its name leaves the imported file and its sources are no longer imported (saved
        // with the config after the run). Also cleared on the run's own config object (a Save during
        // the run replaced Plugin.Instance.Configuration), so a later RecordImportedCollections(config)
        // in the same run does not put the name back.
        private static void ForgetImportedCollection(string name, PluginConfiguration? runConfig = null)
        {
            var configs = new[] { Plugin.Instance?.Configuration, runConfig }.Where(c => c != null).Distinct();
            var dir = Plugin.Instance?.DataFolderPath;
            lock (_importedFileLock)
            {
                foreach (var t in configs.SelectMany(c => c!.Tags ?? new List<TagConfig>()).Where(t => t.CollectionImported))
                {
                    if (!string.Equals(CollectionNameOf(t), name.Trim(), StringComparison.OrdinalIgnoreCase)) continue;
                    t.CollectionImported = false;
                    t.CollectionPosterReplaced = false; t.CollectionBackgroundReplaced = false;
                    t.CollectionThumbReplaced = false; t.CollectionBannerReplaced = false;
                }
                if (string.IsNullOrEmpty(dir)) return;
                var path = Path.Combine(dir, ImportedCollectionsFile);
                try
                {
                    if (!File.Exists(path)) return;
                    var lines = File.ReadAllLines(path).Select(l => l.Trim()).Where(l => l.Length > 0).ToList();
                    if (lines.RemoveAll(l => string.Equals(l, name.Trim(), StringComparison.OrdinalIgnoreCase)) > 0)
                        File.WriteAllLines(path, lines);
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
        }

        // Every sync of an existing collection (full sync and Run Group, never in a dry run): a
        // collection HSC made itself is HSC's, so a source still marked imported for it, or its name
        // still in the imported file, is healed. Covers installs that met the bug before the fix
        // (HSC made the collection, the mark stayed) and a Save from a page loaded before the run
        // that sent the old mark back. A collection HSC did not make is never touched here, and the
        // created list never holds an imported collection (CollectionOwnership.FromHistory leaves
        // imported names out).
        private void HealImportedMark(BaseItem coll, string cName, PluginConfiguration? runConfig)
        {
            try
            {
                if (TagAnchor.IsAnchor(coll, _jsonSerializer) || !CollectionOwnership.IsCreated(coll, _libraryManager)) return;
                bool marked = new[] { Plugin.Instance?.Configuration, runConfig }.Any(c => (c?.Tags ?? new List<TagConfig>())
                    .Any(t => t.CollectionImported && string.Equals(CollectionNameOf(t), cName.Trim(), StringComparison.OrdinalIgnoreCase)));
                if (!marked && !RecordImportedCollections(null).Contains(cName.Trim())) return;
                ForgetImportedCollection(cName, runConfig);
                _log.Info($"Collection \"{cName}\" was made by HSC, so it is no longer marked imported (it is deleted with its source like any HSC collection)");
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        private static List<string> LoadFileHistory(string filename)
        {
            try { var path = Path.Combine(Plugin.Instance.DataFolderPath, filename); if (File.Exists(path)) return File.ReadAllLines(path).Select(l => l.Trim()).Where(l => !string.IsNullOrEmpty(l)).ToList(); } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return new List<string>();
        }

        private static void SaveFileHistory(string filename, List<string> data)
        {
            try { var path = Path.Combine(Plugin.Instance.DataFolderPath, filename); Directory.CreateDirectory(Path.GetDirectoryName(path)); File.WriteAllLines(path, data); } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        // A film's versions (e.g. 2160p and 1080p files, merged or in different libraries) are
        // separate items. A collection gets one of them: the lowest id, like Emby's own grouping, or
        // with "Prioritize high quality" the best (BestCopy.Pick, the setting from when the run
        // started); this returns the ids of the other versions. Anything that is not a movie is kept.
        // The same item listed twice (e.g. two objects for one film) is one item, never its own extra
        // version: that would leave the film out of the collection altogether.
        internal static HashSet<long> ExtraVersionIds(IEnumerable<BaseItem> items)
        {
            bool best = BestCopy.Enabled;
            var byKey = new Dictionary<string, List<BaseItem>>(StringComparer.OrdinalIgnoreCase);
            var seenIds = new HashSet<long>();
            foreach (var item in items.Where(i => i is MediaBrowser.Controller.Entities.Movies.Movie).OrderBy(i => i.InternalId))
            {
                if (!seenIds.Add(item.InternalId)) continue;
                var key = FilmKey(item);
                if (key == null) continue;
                if (!byKey.TryGetValue(key, out var list)) byKey[key] = list = new List<BaseItem>();
                list.Add(item);
            }
            var extra = new HashSet<long>();
            foreach (var list in byKey.Values)
            {
                if (list.Count < 2) continue;
                var keep = BestCopy.Pick(list, best);
                foreach (var item in list) if (item.InternalId != keep.InternalId) extra.Add(item.InternalId);
            }
            return extra;
        }

        // What makes two movie items versions of one film: the same IMDb id, else the same PresentationUniqueKey.
        internal static string? VersionKey(BaseItem item)
        {
            var imdb = item.GetProviderId("Imdb");
            return !string.IsNullOrEmpty(imdb) ? "imdb:" + imdb
                : !string.IsNullOrEmpty(item.PresentationUniqueKey) ? "puk:" + item.PresentationUniqueKey : null;
        }

        // The items were read when the run started: a film may have been merged since (BestCopy.Link).
        private void SaveTags(BaseItem item)
        {
            BestCopy.KeepVersionKey(item, _libraryManager);
            GentleMode.Timed("tag save", () => _libraryManager.UpdateItem(item, item.Parent, ItemUpdateType.MetadataEdit, null));
        }

        /// <summary>
        /// VersionKey where one copy per film is chosen (collection, ranked collection, top-list): the
        /// versions a hand-picked or pinned film came in with are that film, also when one of them has
        /// another IMDb id or none (TitleRefs.FilmOf, as in the playlist and PopularityCounter.FilmKeys).
        /// </summary>
        internal static string? FilmKey(BaseItem item) => VersionKey(TitleRefs.FilmOf(item));

        // A playlist or collection holds one version of a film; its other versions count as members too,
        // so a "Playlist:" / "Collection:" rule (or its "not in" form) treats the film as a whole.
        private static void AddOtherVersions(HashSet<long> ids, BaseItem member, List<BaseItem> allItems, ref Dictionary<string, List<long>>? versionIdsByKey)
        {
            if (!(member is MediaBrowser.Controller.Entities.Movies.Movie)) return;
            var key = VersionKey(member);
            if (key == null) return;
            if (versionIdsByKey == null)
            {
                versionIdsByKey = new Dictionary<string, List<long>>(StringComparer.OrdinalIgnoreCase);
                foreach (var item in allItems.Where(i => i is MediaBrowser.Controller.Entities.Movies.Movie))
                {
                    var k = VersionKey(item);
                    if (k == null) continue;
                    if (!versionIdsByKey.TryGetValue(k, out var list)) versionIdsByKey[k] = list = new List<long>();
                    list.Add(item.InternalId);
                }
            }
            if (versionIdsByKey.TryGetValue(key, out var versions)) ids.UnionWith(versions);
        }

        // Ranked collection: the art is drawn from the real films in list order (one version each).
        private static List<BaseItem> RankedArtItems(List<BaseItem> ordered)
        {
            var extra = ExtraVersionIds(ordered);
            return ordered.Where(i => !extra.Contains(i.InternalId)).GroupBy(i => i.InternalId).Select(g => g.First()).ToList();
        }

        private static Dictionary<long, BaseItem> ItemsById(List<BaseItem> allItems)
        {
            var byId = new Dictionary<long, BaseItem>();
            foreach (var i in allItems) byId[i.InternalId] = i;
            return byId;
        }

        private static List<BaseItem> OrderedItems(Dictionary<long, BaseItem> byId, IEnumerable<long> ids)
            => ids.Select(id => byId.TryGetValue(id, out var it) ? it : null).Where(i => i != null).Select(i => i!).ToList();

        // Collections created or with members added / removed this run, with generated or uploaded
        // art: Emby refreshes a collection after its members change, and that refresh can save the
        // item it loaded before the art was put on it, or swap in an image file kept in the
        // collection's own metadata folder (the art then only shows after the next sync). Two short
        // checks put the art back; when it is still there nothing is written (SetGeneratedArt
        // compares path and date).
        private async Task ReapplyCollectionArtAsync(List<(string Name, TagConfig Source, IList<BaseItem> Items)> changed, CancellationToken cancellationToken)
        {
            var withArt = changed.Where(c => CollectionArtRenderer.IsStyle(c.Source.CollectionPosterStyle)
                || !string.IsNullOrWhiteSpace(c.Source.CollectionPosterPath)
                || CollectionArtRenderer.IsStyle(c.Source.CollectionBackgroundStyle)
                || !string.IsNullOrWhiteSpace(c.Source.CollectionBackgroundPath)
                || CollectionArtRenderer.IsStyle(c.Source.CollectionThumbStyle)
                || !string.IsNullOrWhiteSpace(c.Source.CollectionThumbPath)
                || !string.IsNullOrWhiteSpace(c.Source.CollectionBannerPath)).ToList();
            if (withArt.Count == 0) return;
            _artRecheck = true;   // the sync itself already warned about a missing upload
            try
            {
                foreach (var delay in new[] { 3000, 5000 })
                {
                    await Task.Delay(delay, cancellationToken);
                    foreach (var (name, source, items) in withArt)
                    {
                        var coll = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "BoxSet" }, Name = name, Recursive = true }).FirstOrDefault();
                        if (coll != null) ApplyCollectionArt(coll, name, source, items);
                    }
                }
            }
            finally { _artRecheck = false; }
        }

        private bool _artRecheck;

        // Generated poster / background (CollectionArtRenderer) and "top of Collections" for a
        // source's collection. Art is drawn from the first titles in list order and only redrawn
        // when the titles, style or name change.
        private void ApplyCollectionArt(BaseItem coll, string cName, TagConfig tc, IList<BaseItem> items)
        {
            try
            {
                if (SetGeneratedArt(coll, cName, "collection_art", tc.CollectionPosterStyle, tc.CollectionBackgroundStyle,
                        tc.CollectionArtTitle, tc.CollectionBackgroundPath, items, false, posterPath: tc.CollectionPosterPath,
                        posterOptions: tc.CollectionPosterOptions, backgroundOptions: tc.CollectionBackgroundOptions,
                        thumb: (tc.CollectionThumbStyle ?? "", tc.CollectionThumbOptions ?? "", tc.CollectionThumbPath ?? ""),
                        banner: (tc.CollectionBannerStyle ?? "", tc.CollectionBannerPath ?? "")))
                {
                    _libraryManager.UpdateItem(coll, coll.Parent, ItemUpdateType.ImageUpdate, null);
                    _log.Debug($"  {cName}  →  collection art applied");
                }
                if (tc.CollectionImported) MarkReplacedArt(coll, cName);
            }
            catch (Exception ex)
            {
                _log.Warn($"Collection art for \"{cName}\" failed: {ex.Message}");
            }
        }

        // An imported collection whose poster / background is now HSC's own (generated or uploaded,
        // both kept in the plugin's data folder) no longer has its original image: remember that, so
        // the card stops offering "Keep current image" for it. Saved with the config after the run.
        private static void MarkReplacedArt(BaseItem coll, string cName)
        {
            var dataDir = Plugin.Instance?.DataFolderPath;
            if (string.IsNullOrEmpty(dataDir)) return;
            bool Ours(ImageType type)
            {
                var path = (coll.ImageInfos ?? Array.Empty<ItemImageInfo>()).FirstOrDefault(i => i.Type == type)?.Path;
                return !string.IsNullOrEmpty(path) && path!.StartsWith(dataDir!, StringComparison.OrdinalIgnoreCase);
            }
            foreach (var t in Plugin.Instance!.Configuration.Tags.Where(t => t.CollectionImported && t.EnableCollection))
            {
                var name = string.IsNullOrWhiteSpace(t.CollectionName) ? (t.Tag ?? "").Trim() : t.CollectionName.Trim();
                if (!string.Equals(name, cName, StringComparison.OrdinalIgnoreCase)) continue;
                if (!CollectionArtRenderer.IsKeep(t.CollectionPosterStyle) && Ours(ImageType.Primary)) t.CollectionPosterReplaced = true;
                if (!CollectionArtRenderer.IsKeep(t.CollectionBackgroundStyle) && Ours(ImageType.Backdrop)) t.CollectionBackgroundReplaced = true;
                if (!CollectionArtRenderer.IsKeep(t.CollectionThumbStyle) && Ours(ImageType.Thumb)) t.CollectionThumbReplaced = true;
                if (!CollectionArtRenderer.IsKeep(t.CollectionBannerStyle) && Ours(ImageType.Banner)) t.CollectionBannerReplaced = true;
            }
        }

        // Generated poster / background on the tag's own page (Emby opens a tag as an item; its
        // background is only ever the tag item's own Backdrop). Same styles and cache as a
        // collection, drawn into <plugin data>/tag_art/<tag>/. With no style set (the default)
        // nothing is touched, except that art this plugin put on the tag earlier is removed so
        // Emby's own collage poster returns.
        private void ApplyTagArt(string tagName, TagConfig tc, IList<BaseItem> titles)
        {
            try
            {
                bool wanted = CollectionArtRenderer.IsStyle(tc.TagPosterStyle) || CollectionArtRenderer.IsStyle(tc.TagBackgroundStyle)
                    || !string.IsNullOrWhiteSpace(tc.TagBackgroundPath);
                BaseItem? tagItem = null;
                // The tag item appears once the first title is saved with the tag; give it a moment.
                for (int attempt = 0; attempt < (wanted ? 5 : 1) && tagItem == null; attempt++)
                {
                    if (attempt > 0) Thread.Sleep(300);
                    tagItem = _libraryManager.GetItemList(new InternalItemsQuery { IncludeItemTypes = new[] { "Tag" }, Name = tagName }).FirstOrDefault();
                }
                if (tagItem == null) return;
                if (!wanted && !(tagItem.ImageInfos ?? Array.Empty<ItemImageInfo>()).Any(i => IsPluginTagArt(i.Path))) return;

                // Art shows titles, never episodes or seasons: those count as their show.
                var items = titles.Select(i => i is MediaBrowser.Controller.Entities.TV.Episode ep ? ep.Series
                                             : i is MediaBrowser.Controller.Entities.TV.Season se ? se.Series : i)
                                  .Where(i => i != null).Select(i => i!).ToList();
                if (SetGeneratedArt(tagItem, tagName, "tag_art", tc.TagPosterStyle, tc.TagBackgroundStyle,
                        tc.TagArtTitle, tc.TagBackgroundPath, items, true,
                        posterOptions: tc.TagPosterOptions, backgroundOptions: tc.TagBackgroundOptions))
                {
                    _libraryManager.UpdateItem(tagItem, tagItem.GetParent(), ItemUpdateType.ImageUpdate, null);
                    _log.Debug(wanted ? $"  {tagName}  →  tag art applied" : $"  {tagName}  →  tag art removed");
                }
            }
            catch (Exception ex)
            {
                _log.Warn($"Tag art for \"{tagName}\" failed: {ex.Message}");
            }
        }

        private const string EmbyCollagePoster = "emby://playlistcollage";

        // Images this plugin put on a tag item or a Your Next Watch playlist: generated art or an upload.
        private static bool IsPluginTagArt(string? path)
        {
            if (string.IsNullOrEmpty(path) || Plugin.Instance == null) return false;
            var data = Plugin.Instance.DataFolderPath;
            return path!.StartsWith(Path.Combine(data, "tag_art"), StringComparison.OrdinalIgnoreCase)
                || path.StartsWith(Path.Combine(data, "playlist_art"), StringComparison.OrdinalIgnoreCase)
                || path.StartsWith(Path.Combine(data, "collection_images"), StringComparison.OrdinalIgnoreCase);
        }

        // Puts the generated (or uploaded) poster and background on the item's ImageInfos. With
        // removeWhenNone, a kind with no style drops the plugin's earlier image (the poster goes
        // back to Emby's own collage). posterPath: an uploaded poster used when no poster style is
        // set (playlists). artKey: the art's folder name when it differs from name. thumb / banner
        // (collections only): the collection's Thumb (drawn like the background) and Banner
        // (upload only); null = not handled. True when the item's images changed.
        private bool SetGeneratedArt(BaseItem target, string name, string artFolder, string posterStyle, string backgroundStyle,
            string artTitle, string backgroundPath, IList<BaseItem> items, bool removeWhenNone, string? posterPath = null, string? artKey = null,
            string? posterOptions = null, string? backgroundOptions = null,
            (string Style, string Options, string Path)? thumb = null, (string Style, string Path)? banner = null)
        {
            bool changed = false;
            var kinds = new List<(string Style, ImageType Type, bool Wide, string Options, string? Upload, string File)>
            {
                (posterStyle, ImageType.Primary, false, posterOptions ?? "", posterPath, "poster"),
                (backgroundStyle, ImageType.Backdrop, true, backgroundOptions ?? "", backgroundPath, "background")
            };
            if (thumb != null) kinds.Add((thumb.Value.Style, ImageType.Thumb, true, thumb.Value.Options, thumb.Value.Path, "thumb"));
            // No generated banner: any style but Keep is Custom (the upload).
            if (banner != null) kinds.Add((CollectionArtRenderer.IsKeep(banner.Value.Style) ? banner.Value.Style : "", ImageType.Banner, true, "", banner.Value.Path, "banner"));
            foreach (var (style, type, background, options, upload, file) in kinds)
            {
                // Keep current image: this kind is never touched (no render, upload or removal).
                if (CollectionArtRenderer.IsKeep(style)) continue;
                var opts = ArtOptions.Parse(options);
                var current = (target.ImageInfos ?? Array.Empty<ItemImageInfo>()).FirstOrDefault(i => i.Type == type);
                string? path;
                if (CollectionArtRenderer.IsStyle(style)) path = RenderCollectionArt(artKey ?? name, artFolder, CollectionArtRenderer.ArtTitle(artTitle, name), style, background, items, opts, file);
                else if (!string.IsNullOrWhiteSpace(upload) && File.Exists(upload))
                    path = upload;   // Custom: the uploaded image
                else
                {
                    // Emby deletes an image file when it replaces the image (a refresh that replaces
                    // all images, or a new image set in Emby): the upload is then gone for good.
                    if (!string.IsNullOrWhiteSpace(upload) && !_artRecheck)
                        _log.Warn($"\"{name}\": the uploaded {file} image is missing ({upload}) – upload it again.");
                    if (removeWhenNone && current != null && IsPluginTagArt(current.Path))
                    {
                        var kept = (target.ImageInfos ?? Array.Empty<ItemImageInfo>()).Where(i => i.Type != type).ToList();
                        if (type == ImageType.Primary) kept.Add(new ItemImageInfo { Path = EmbyCollagePoster, Type = ImageType.Primary, DateModified = DateTime.UtcNow });
                        target.ImageInfos = kept.ToArray();
                        changed = true;
                    }
                    continue;
                }
                if (path == null) continue;
                if (current == null || !string.Equals(current.Path, path, StringComparison.OrdinalIgnoreCase)
                    || current.DateModified != File.GetLastWriteTimeUtc(path))
                {
                    var images = (target.ImageInfos ?? Array.Empty<ItemImageInfo>()).Where(i => i.Type != type).ToList();
                    images.Add(new ItemImageInfo { Path = path, Type = type, DateModified = File.GetLastWriteTimeUtc(path) });
                    target.ImageInfos = images.ToArray();
                    changed = true;
                }
            }
            return changed;
        }

        // Draws the art into <plugin data>/<artFolder>/<name>/ (collection_art or tag_art) and
        // returns its path, or the existing file when nothing changed. Null when no poster could be found.
        // kind: the file name ("thumb" is drawn as a background); default poster / background.
        private string? RenderCollectionArt(string cName, string artFolder, string title, string style, bool background, IList<BaseItem> items, ArtOptions? opts = null, string? kind = null)
        {
            opts ??= ArtOptions.None;
            var invalid = Path.GetInvalidFileNameChars();
            var safe = new string(cName.Select(ch => Array.IndexOf(invalid, ch) >= 0 ? '_' : ch).ToArray()).Trim().Trim('.');
            if (string.IsNullOrEmpty(safe)) safe = "collection";
            var dir = Path.Combine(Plugin.Instance!.DataFolderPath, artFolder, safe);
            Directory.CreateDirectory(dir);
            kind ??= background ? "background" : "poster";
            var output = Path.Combine(dir, kind + ".jpg");
            var keyFile = Path.Combine(dir, kind + ".key");

            var picks = CollectionArtRenderer.DistinctTitles(items).Take(CollectionArtRenderer.PostersFor(style, background, opts)).ToList();
            var key = style + "|" + title + "|" + string.Join(",", picks.Select(i => i.Id.ToString("N")));
            // Customise options join the key only when set, so art without them keeps its old key.
            var optKey = opts.Canonical();
            if (optKey.Length > 0) key += "|" + optKey;
            if (File.Exists(output) && File.Exists(keyFile) && File.ReadAllText(keyFile) == key) return output;

            var tempDir = Path.Combine(dir, "tmp");
            Directory.CreateDirectory(tempDir);
            try
            {
                // Each title's own poster file, read side by side (no thumbs, no image refresh).
                var posters = HomeScreenCompanionService.ArtPosterPaths(picks, _httpClient, tempDir).Where(p => p != null).Select(p => p!).ToList();
                if (posters.Count < picks.Count) _log.Debug($"  Art for \"{cName}\": {picks.Count - posters.Count} title(s) have no poster image");
                if (posters.Count == 0) { _log.Warn($"Art for \"{cName}\": no posters found"); return null; }
                CollectionArtRenderer.Render(style, posters, title, background, output, opts);
                File.WriteAllText(keyFile, key);
                return output;
            }
            finally
            {
                try { Directory.Delete(tempDir, true); } catch { }
            }
        }

        // Shared by the full sync and Run Group: records a source's collection description for
        // ApplyCollectionMeta. The uploaded poster is put on with the rest of the art (ApplyCollectionArt).
        private static void CollectCollectionMeta(TagConfig tc, string cName, Dictionary<string, string> descriptions)
        {
            if (!string.IsNullOrWhiteSpace(tc.CollectionDescription))
                descriptions[cName] = tc.CollectionDescription;
        }

        private void ApplyCollectionMeta(BaseItem item, string cName, Dictionary<string, string> descriptions, bool debug)
        {
            bool metaChanged = false;

            if (descriptions.TryGetValue(cName, out var desc) && !string.IsNullOrWhiteSpace(desc))
            {
                item.Overview = desc;
                metaChanged = true;
            }

            if (metaChanged)
                _libraryManager.UpdateItem(item, item.Parent, ItemUpdateType.MetadataEdit, null);
        }

        // Sets a collection's sort title, locked so Emby's metadata refreshes keep it. When the
        // field is emptied, Emby's own sort order is restored — but only if the collection still
        // has the sort title the plugin gave it, so one set by hand in Emby is never touched.
        // homescreencompanion_sorttitles.json remembers which sort title the plugin set.
        private void ApplyCollectionSortName(BaseItem coll, string cName, string? sortTitle)
        {
            sortTitle = (sortTitle ?? "").Trim();
            var record = LoadSortTitleRecord();
            var locked = (coll.LockedFields ?? Array.Empty<MetadataFields>()).ToList();
            bool isLocked = locked.Contains(MetadataFields.SortName);

            if (sortTitle.Length > 0)
            {
                if (!string.Equals(coll.SortName, sortTitle, StringComparison.Ordinal) || !isLocked)
                {
                    coll.SortName = sortTitle;
                    if (!isLocked) { locked.Add(MetadataFields.SortName); coll.LockedFields = locked.ToArray(); }
                    _libraryManager.UpdateItem(coll, coll.Parent, ItemUpdateType.MetadataEdit, null);
                    _log.Debug($"  {cName}  →  sort title \"{sortTitle}\"");
                }
                if (!record.TryGetValue(cName, out var known) || known != sortTitle)
                {
                    record[cName] = sortTitle;
                    SaveSortTitleRecord(record);
                }
            }
            else if (record.TryGetValue(cName, out var applied))
            {
                if (string.Equals(coll.SortName, applied, StringComparison.Ordinal))
                {
                    locked.Remove(MetadataFields.SortName);
                    coll.LockedFields = locked.ToArray();
                    coll.SortName = null; // Emby derives it from the name again
                    _libraryManager.UpdateItem(coll, coll.Parent, ItemUpdateType.MetadataEdit, null);
                    _log.Debug($"  {cName}  →  sort title removed");
                }
                record.Remove(cName);
                SaveSortTitleRecord(record);
            }
        }

        private Dictionary<string, string> LoadSortTitleRecord()
        {
            try
            {
                var path = Path.Combine(Plugin.Instance.DataFolderPath, "homescreencompanion_sorttitles.json");
                if (File.Exists(path))
                {
                    var saved = _jsonSerializer.DeserializeFromFile<Dictionary<string, string>>(path);
                    if (saved != null) return new Dictionary<string, string>(saved, StringComparer.OrdinalIgnoreCase);
                }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        }

        private void SaveSortTitleRecord(Dictionary<string, string> record)
        {
            try { _jsonSerializer.SerializeToFile(record, Path.Combine(Plugin.Instance.DataFolderPath, "homescreencompanion_sorttitles.json")); }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        // onlyTag: Run Group on one top-list — rebuild just that list and leave the other folders alone.
        private void SyncTopListFolders(PluginConfiguration config, bool dryRun, string? onlyTag = null, CancellationToken cancellationToken = default)
        {
            var dataPath = Plugin.Instance.DataFolderPath;
            var topListsPath = Path.Combine(dataPath, "toplists");

            // Content Auto: a list whose source's titles turned out to be the other kind is queued
            // here and made again below.
            if (!dryRun && SourceTopLists.ResolveAutoTypes(config, _libraryManager, _log, onlyTag))
                Plugin.Instance.SaveConfiguration();

            // Lists switched off in their source: rows, library and copies go first (a list made
            // again in the same folder is written below).
            if (!dryRun) SourceTopLists.RemoveQueued(config, _libraryManager, _userManager, _log, CancellationToken.None, onlyTag);

            var configuredNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var tl in config.TopLists ?? new List<TopListHomeSection>())
                if (!string.IsNullOrWhiteSpace(tl.TagName))
                    configuredNames.Add(SanitizeTopListFolderName(tl.TagName));

            // Remove folders for tags that no longer exist in config
            if (onlyTag == null && Directory.Exists(topListsPath))
            {
                foreach (var dir in Directory.GetDirectories(topListsPath))
                {
                    var folderName = Path.GetFileName(dir);
                    if (!configuredNames.Contains(folderName))
                    {
                        if (!dryRun)
                        {
                            try { Directory.Delete(dir, true); }
                            catch (Exception ex) { _log.Warn($"Top-list '{folderName}': folder could not be removed: {ex.Message}"); }
                        }
                        _log.Skip($"Top-list '{folderName}': folder {(dryRun ? "would be removed" : "removed")} (no longer configured)");
                    }
                }
            }

            if (dryRun) return;
            if (onlyTag != null && !(config.TopLists ?? new List<TopListHomeSection>()).Any(t => string.Equals(t.TagName, onlyTag, StringComparison.OrdinalIgnoreCase)))
                return;

            // Build lookup of original (non-strm) movies keyed by IMDb ID so we can link
            // each top-list STRM item to its source as an Emby alternate version.
            var topListsFolder = Path.Combine(dataPath, "toplists") + Path.DirectorySeparatorChar;
            var origLookup = new Dictionary<string, BaseItem>(StringComparer.OrdinalIgnoreCase);
            try
            {
                foreach (var m in _libraryManager.GetItemList(new InternalItemsQuery
                {
                    IncludeItemTypes = new[] { "Movie" },
                    Recursive = true,
                    IsVirtualItem = false
                }))
                {
                    if (string.IsNullOrEmpty(m.Path)) continue;
                    if (m.Path.StartsWith(topListsFolder, StringComparison.OrdinalIgnoreCase)) continue;
                    if (RankedCollections.IsRankedPath(m.Path)) continue;
                    var imdb = m.GetProviderId("Imdb");
                    if (!string.IsNullOrEmpty(imdb) && !origLookup.ContainsKey(imdb))
                        origLookup[imdb] = m;
                }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }

            // Build set of tag names that are managed by the plugin's source groups.
            // Manual top-lists have names that don't match any source tag, so they are
            // excluded here — their .strm files are maintained by the UI (PrepareManualFolder)
            // and must not be wiped by the automatic sync.
            var managedTagNames = new HashSet<string>(
                (config.Tags ?? new List<TagConfig>())
                    .Where(t => !string.IsNullOrWhiteSpace(t.Tag))
                    .Select(t => t.Tag.Trim()),
                StringComparer.OrdinalIgnoreCase
            );

            SyncShowTopListFolders(config, topListsPath, managedTagNames, onlyTag);

            // Recreate .strm/.nfo files for each tag-based top-list
            foreach (var tl in config.TopLists ?? new List<TopListHomeSection>())
            {
                if (string.IsNullOrWhiteSpace(tl.TagName)) continue;
                if (onlyTag != null && !string.Equals(tl.TagName, onlyTag, StringComparison.OrdinalIgnoreCase)) continue;
                if (ShowTopList.IsShows(tl)) continue;
                if (!managedTagNames.Contains(tl.TagName)) { SyncManualMovieCopies(tl, topListsPath, origLookup, cancellationToken); continue; }

                var sanitized = SanitizeTopListFolderName(tl.TagName);
                var folderPath = Path.Combine(topListsPath, sanitized);
                Directory.CreateDirectory(folderPath);

                var badgeStyle = "neutral";
                int effectiveMaxItems = tl.MaxItems;
                if (!string.IsNullOrEmpty(tl.HomeSectionSettings) && tl.HomeSectionSettings != "{}")
                {
                    try
                    {
                        var tlSettings = _jsonSerializer.DeserializeFromString<Dictionary<string, string>>(tl.HomeSectionSettings);
                        if (tlSettings != null)
                            badgeStyle = BadgeLook.FromSettings(tlSettings, "neutral");
                        if (effectiveMaxItems <= 0 && tlSettings != null
                            && tlSettings.TryGetValue("MaxItems", out var miStr)
                            && int.TryParse(miStr, out var parsedMax) && parsedMax > 0)
                            effectiveMaxItems = parsedMax;
                    }
                    catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                }

                // The source's titles in list order (TopListMembers); before its first run since 4.5,
                // the titles with its tag sorted by the rank file. Top-list copies are skipped — see
                // PrepareTopListFolderRequest handler.
                var (items, fromList) = TopListMembers.MoviesFor(tl.TagName, _libraryManager, _jsonSerializer, topListsFolder);

                // Its chosen libraries, before Max items. None of them left: it keeps what it has.
                var libraries = TopListLibraries.ForRun(tl, _libraryManager);
                if (libraries.Gone)
                {
                    _log.Warn($"Top-list '{tl.TagName}': none of its chosen libraries exists any more — it keeps its titles until you choose others in its source");
                    continue;
                }
                bool hadItems = items.Count > 0;
                items = items.Where(libraries.Contains).ToList();
                if (hadItems && items.Count == 0) _log.Skip($"Top-list '{tl.TagName}': none of the source's titles are in its chosen libraries");

                var rankFile = Path.Combine(dataPath, "tag_ranks", sanitized + ".json");
                if (!fromList && File.Exists(rankFile))
                {
                    try
                    {
                        var rankIds = _jsonSerializer.DeserializeFromFile<List<string>>(rankFile);
                        if (rankIds?.Count > 0)
                        {
                            var rankMap = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
                            for (int i = 0; i < rankIds.Count; i++)
                                if (!string.IsNullOrEmpty(rankIds[i])) rankMap[rankIds[i]] = i;
                            items = items.OrderBy(item =>
                            {
                                var imdb = item.GetProviderId("Imdb");
                                return (!string.IsNullOrEmpty(imdb) && rankMap.TryGetValue(imdb, out var rank)) ? rank : int.MaxValue;
                            }).ToList();
                        }
                    }
                    catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                }

                // A film in the chosen libraries more than once: its first copy, or with "Prioritize
                // high quality" its best (BestCopy), at the first one's place.
                items = BestCopy.OnePerFilm(items.Where(i => !string.IsNullOrEmpty(i.Path)).ToList());
                var seenKeys = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                // Folder: the film's own ("Title (Year)"); Files: the path of its files there without
                // extension (TopListFiles.Places).
                var chosen = new List<(string Folder, BaseItem Film)>();
                foreach (var item in items)
                {
                    if (effectiveMaxItems > 0 && chosen.Count >= effectiveMaxItems) break;
                    if (string.IsNullOrEmpty(item.Path)) continue;
                    var filmFolder = TopListFiles.FolderName(item);
                    if (!seenKeys.Add(filmFolder)) continue;
                    chosen.Add((filmFolder, item));
                }
                var places = TopListFiles.Places(folderPath, SourceTopLists.TitleOf(tl), chosen,
                    m => _log.Info($"Top-list '{tl.TagName}': {m}"), cancellationToken);
                var selected = chosen.Select(c => (c.Folder, Files: places[c.Folder], Item: c.Film)).ToList();

                int digits = Math.Max(2, selected.Count.ToString().Length);
                int count = 0;
                var rankExtras = TopListHistory.Update(tl.TagName, selected.Select(s => s.Item).ToList(), badgeStyle,
                    _jsonSerializer, _libraryManager, _userManager, _userDataManager, m => _log.Warn(m));
                // The list's library (none yet for a new list: EnsureLibraries makes it below). With one,
                // the run owns the folder until its copies are prepared (TopListCopies): the real-time
                // handler leaves them alone, Emby does not watch the folder, and the library is
                // refreshed once after the writes.
                var tlLib = RankedCollections.LibraryFor(_libraryManager, folderPath);
                long tlLibId = 0;
                bool own = tlLib != null && long.TryParse(tlLib.ItemId, out tlLibId);
                if (own)
                {
                    RankedCollections.UseHscLibraryOptions(_libraryManager, tlLibId, tlLib!.Name, RankedCollections.MovieTypes, "Top-list library", _log, excludeFromSearch: true);
                    TopListCopies.Begin(folderPath);
                }
                try
                {
                // Only files that changed are written (and the ones no longer in the list removed):
                // each changed file is work for Emby's refresh of the library.
                var pendingNew = new List<(string Folder, string Files, BaseItem Item)>();
                // An nfo or .strm changed: Emby has to read the folder again (badge images alone
                // are applied to the copies directly).
                bool metaChanged = false;
                var changedCopies = new HashSet<string>(StringComparer.OrdinalIgnoreCase); // by .strm path
                var tempDir = Path.Combine(Path.GetTempPath(), "hsc_" + Guid.NewGuid().ToString("N"));
                var stageDir = Path.Combine(tempDir, "stage");
                Directory.CreateDirectory(stageDir);
                // What each title's badged images were drawn from (source images, rank, look, extras):
                // unchanged → not drawn again. Remote source images (TMDb) come back as different bytes
                // on every download, so comparing the drawn files alone still rewrote them each sync.
                var renderFile = Path.Combine(dataPath, "toplist_render", sanitized + ".json");
                Dictionary<string, string> renderSigs;
                try { renderSigs = File.Exists(renderFile) ? _jsonSerializer.DeserializeFromFile<Dictionary<string, string>>(renderFile) ?? new Dictionary<string, string>() : new Dictionary<string, string>(); }
                catch { renderSigs = new Dictionary<string, string>(); }
                var newSigs = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                try
                {
                    foreach (var entry in selected)
                    {
                        count++;
                        var sortPrefix = count.ToString().PadLeft(digits, '0');
                        // No rank in the nfo when the run owns the folder: the rank is set as the
                        // copy's SortName (TopListCopies.Prepare), so a reorder rewrites no nfo.
                        // What the film has under an old name (before 4.10.1, or another quality).
                        TopListFiles.MoveOld(folderPath, entry.Folder, entry.Files, strmToo: false);
                        Directory.CreateDirectory(Path.GetDirectoryName(entry.Files)!);
                        bool changed = ShowTopList.WriteIfChanged(entry.Files + ".nfo",
                            HomeScreenCompanionService.BuildTopListNfo(entry.Item, own ? null : sortPrefix));
                        if (changed) metaChanged = true;
                        var rx = rankExtras.TryGetValue(entry.Item.Id, out var _rx) ? _rx : null;
                        var sig = RenderSignature(entry.Item, count, badgeStyle, rx);
                        newSigs[entry.Folder] = sig;
                        bool drawn = renderSigs.TryGetValue(entry.Folder, out var oldSig) && oldSig == sig
                            && File.Exists(entry.Files + ".jpg");
                        if (!drawn)
                        {
                            // Drawn aside first, copied in only when different.
                            var stageBase = Path.Combine(stageDir, entry.Folder);
                            HomeScreenCompanionService.WriteRankedImages(
                                entry.Item, count, stageBase, badgeStyle, tempDir,
                                _httpClient, _providerManager, _libraryManager, _fileSystem, m => _log.Warn(m), rx);
                            foreach (var suffix in new[] { ".jpg", "-thumb.jpg" })
                                if (ShowTopList.CopyIfChanged(stageBase + suffix, entry.Files + suffix)) changed = true;
                        }
                        // .strm last: Emby creates the item the moment it sees the .strm — the nfo and
                        // badged images must already be there. A new title's .strm waits for its
                        // slice (below) when the run owns the folder.
                        var strmFile = entry.Files + ".strm";
                        if (own && !File.Exists(strmFile)) pendingNew.Add(entry);
                        else if (ShowTopList.WriteIfChanged(strmFile, entry.Item.Path)) { changed = true; metaChanged = true; }
                        if (changed) changedCopies.Add(strmFile);
                    }
                }
                finally
                {
                    try { Directory.Delete(tempDir, true); } catch { }
                }
                try
                {
                    Directory.CreateDirectory(Path.GetDirectoryName(renderFile)!);
                    _jsonSerializer.SerializeToFile(newSigs, renderFile);
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                var (removedFiles, removedMeta) = TopListFiles.CleanUp(folderPath, places.Values);
                if (removedMeta) metaChanged = true;

                if (!own)
                {
                    // No library yet (EnsureLibraries makes and scans it), or one HSC did not find.
                    if (changedCopies.Count > 0 || removedFiles > 0)
                    {
                        try { _libraryMonitor?.ReportFileSystemChanged(folderPath); }
                        catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                    }
                }
                else
                {
                    // A new version name can differ in upper and lower case only: another file, except on Windows.
                    var strmPaths = new Dictionary<string, (string Rank, BaseItem Film)>(Path.DirectorySeparatorChar == '/' ? StringComparer.Ordinal : StringComparer.OrdinalIgnoreCase);
                    for (int si = 0; si < selected.Count; si++)
                        strmPaths[selected[si].Files + ".strm"] = ((si + 1).ToString().PadLeft(digits, '0'), selected[si].Item);

                    // Copies of films that left the list go straight away.
                    foreach (var stale in TopListCopiesIn(folderPath).Where(c => !strmPaths.ContainsKey(c.Path)))
                    {
                        try { GentleMode.Timed("top-list copy delete", () => _libraryManager.DeleteItem(stale, new DeleteOptions { DeleteFileLocation = false })); }
                        catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                        GentleMode.Wrote(cancellationToken);
                    }

                    // New titles: their .strm in slices (a few while someone is watching, 25
                    // otherwise), each followed by one refresh of the library (normal priority),
                    // waited for. The first refresh also reads the changed nfo files.
                    int written = selected.Count - pendingNew.Count;
                    bool needRefresh = metaChanged || TopListCopiesIn(folderPath).Count < written;
                    bool timedOut = false;
                    while ((pendingNew.Count > 0 || needRefresh) && !timedOut)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        int take = Math.Min(GentleMode.BatchSize, pendingNew.Count);
                        foreach (var w in pendingNew.Take(take))
                            ShowTopList.WriteIfChanged(w.Files + ".strm", w.Item.Path);
                        pendingNew.RemoveRange(0, take);
                        written += take;
                        needRefresh = false;
                        try
                        {
                            _providerManager.QueueRefresh(tlLibId, new MetadataRefreshOptions(_fileSystem)
                            {
                                Recursive = true,
                                MetadataRefreshMode = MetadataRefreshMode.Default,
                                ImageRefreshMode = MetadataRefreshMode.Default
                            }, RefreshPriority.Normal);
                        }
                        catch (Exception ex) { _log.Warn($"Top-list library '{tlLib!.Name}' could not be refreshed: {ex.Message}"); break; }
                        if (!RankedCollections.WaitForCopiesAsync(_providerManager, _libraryManager, tlLibId, folderPath, written, 0, TimeSpan.FromSeconds(90), cancellationToken).GetAwaiter().GetResult())
                            timedOut = true;
                        if (pendingNew.Count > 0) GentleMode.Wrote(cancellationToken, take);
                    }
                    // Not indexed in time: the rest is written now and Emby adds it later (the
                    // real-time handler prepares those copies).
                    foreach (var w in pendingNew)
                        ShowTopList.WriteIfChanged(w.Files + ".strm", w.Item.Path);
                    if (timedOut)
                    {
                        _log.Warn($"Top-list '{tl.TagName}': Emby is still adding its copies — the next sync finishes them");
                        try { _providerManager.QueueRefresh(tlLibId, new MetadataRefreshOptions(_fileSystem) { Recursive = true }, RefreshPriority.Low); }
                        catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                    }

                    // Every copy: rank, badged images, the film's text, media info and cast, merged
                    // with the film (or not: "Merge top-list movies"). A copy that is already right costs reads only.
                    int preparedWrites = 0;
                    foreach (var li in TopListCopiesIn(folderPath))
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        if (!strmPaths.TryGetValue(li.Path, out var want)) continue;
                        var imdb = li.GetProviderId("Imdb");
                        // Merged with the first film with its IMDb id; with "Prioritize high quality"
                        // with the copy it plays (the best one), so its watched state goes with that file.
                        var mergeWith = !BestCopy.Enabled && !string.IsNullOrEmpty(imdb) && origLookup.TryGetValue(imdb, out var orig) ? orig : want.Film;
                        int writes = TopListCopies.Prepare(li, want.Film, mergeWith, want.Rank,
                            changedCopies.Contains(li.Path),
                            _libraryManager, _providerManager, _fileSystem, m => _log.Warn(m), m => _log.Debug(m), cancellationToken);
                        preparedWrites += writes;
                        if (writes > 0) GentleMode.Wrote(cancellationToken, writes);
                    }
                    if (preparedWrites > 0) _log.Debug($"  Top-list '{tl.TagName}': copies brought in line with their films ({RunLog.Plural(preparedWrites, "write")})");
                }
                }
                finally
                {
                    if (own) TopListCopies.End(folderPath);
                }

                _log.Ok($"Top-list '{tl.TagName}': {RunLog.Plural(count, "movie")} synced to its library folder");
            }

            // A source's new top-list gets its library now that its files are there.
            var newLibIds = SourceTopLists.EnsureLibraries(config, _libraryManager, _userManager, _providerManager, _fileSystem, _log, onlyTag);
            if (newLibIds.Count > 0)
            {
                // Kept out of every other row and out of sight right away (Run Group syncs only the
                // list's own rows, and a show list's run none), else the new list's titles show in
                // Latest, the sources' rows and the other top-lists until the next full sync.
                int keptOut = TopListSyncTask.KeepOutOfOtherRows(config, newLibIds, _libraryManager, _userManager, _jsonSerializer, CancellationToken.None);
                if (keptOut > 0) _log.Info($"    New top-list {(newLibIds.Count == 1 ? "library" : "libraries")} kept out of {RunLog.Plural(keptOut, "other home row")}");
                if (SourceTopLists.LibraryAdded)
                {
                    SourceTopLists.LibraryAdded = false;
                    var hiddenFor = TopListSyncTask.HideLibraries(config, _userManager, _libraryManager, _logger, m => _log.Warn(m));
                    if (hiddenFor > 0)
                        _log.Info($"    HSC libraries {(config.HideTopListLibraries ? "hidden from" : "shown again in")} My Media and Latest for {RunLog.Plural(hiddenFor, "user")}");
                }
                Plugin.Instance.SaveConfiguration();
            }
        }

        // After HSC wrote into a top-list folder: one refresh of its library, at normal priority
        // (Emby does not watch HSC's folders: its monitor refreshes the library at high priority
        // once per changed file). No library found: Emby's monitor is told about the folder.
        private void RefreshTopListFolder(string folderPath)
        {
            try
            {
                var lib = RankedCollections.LibraryFor(_libraryManager, folderPath);
                if (lib != null && long.TryParse(lib.ItemId, out var libId))
                    _providerManager.QueueRefresh(libId, new MetadataRefreshOptions(_fileSystem)
                    {
                        Recursive = true,
                        MetadataRefreshMode = MetadataRefreshMode.Default,
                        ImageRefreshMode = MetadataRefreshMode.Default
                    }, RefreshPriority.Normal);
                else _libraryMonitor?.ReportFileSystemChanged(folderPath);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        // A manual movie list: its files, titles and order are the page's (PrepareManualFolder) and are
        // left as they are, except for their names (TopListFiles.Rename). Its library gets the options every list's library has, and the copies Emby
        // has get their film's details, as a source list's copies (one that is right costs reads only).
        private void SyncManualMovieCopies(TopListHomeSection tl, string topListsPath, Dictionary<string, BaseItem> origLookup, CancellationToken cancellationToken)
        {
            var folderPath = Path.Combine(topListsPath, SanitizeTopListFolderName(tl.TagName));
            if (!UseTopListLibraryOptions(folderPath)) return;
            int writes = 0;
            TopListCopies.Begin(folderPath);
            try
            {
                // Copies with a new name are new items to Emby: the old ones go, the library is read once.
                if (TopListFiles.Rename(folderPath, SourceTopLists.TitleOf(tl), path => _libraryManager.FindByPath(path, false),
                    m => _log.Info($"Top-list '{tl.TagName}': {m}"), cancellationToken))
                {
                    foreach (var stale in TopListCopiesIn(folderPath).Where(c => !File.Exists(c.Path)))
                    {
                        try { GentleMode.Timed("top-list copy delete", () => _libraryManager.DeleteItem(stale, new DeleteOptions { DeleteFileLocation = false })); }
                        catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                        GentleMode.Wrote(cancellationToken);
                    }
                    RefreshTopListFolder(folderPath);
                    var lib = RankedCollections.LibraryFor(_libraryManager, folderPath);
                    if (lib != null && long.TryParse(lib.ItemId, out var libId)
                        && !RankedCollections.WaitForCopiesAsync(_providerManager, _libraryManager, libId, folderPath, TopListFiles.Strms(folderPath).Length, 0, TimeSpan.FromSeconds(90), cancellationToken).GetAwaiter().GetResult())
                        _log.Warn($"Top-list '{tl.TagName}': Emby is still adding its copies — the next sync finishes them");
                }
                foreach (var li in TopListCopiesIn(folderPath))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var film = TopListCopies.FilmOf(li, _libraryManager);
                    if (film == null || !TopListCollectionMirror.IsOriginal(film)) continue;
                    // Merged with the same film as a source list's copy (see SyncTopListFolders).
                    var imdb = li.GetProviderId("Imdb");
                    var mergeWith = !BestCopy.Enabled && !string.IsNullOrEmpty(imdb) && origLookup.TryGetValue(imdb, out var orig) ? orig : film;
                    int n = TopListCopies.Prepare(li, film, mergeWith, TopListFiles.RankIn(li.Path), false,
                        _libraryManager, _providerManager, _fileSystem, m => _log.Warn(m), m => _log.Debug(m), cancellationToken);
                    writes += n;
                    if (n > 0) GentleMode.Wrote(cancellationToken, n);
                }
            }
            catch (OperationCanceledException) { throw; }
            catch (Exception ex) { _log.Warn($"Top-list '{tl.TagName}': its copies could not be brought in line with their films: {ex.Message}"); }
            finally { TopListCopies.End(folderPath); }
            if (writes > 0) _log.Debug($"  Top-list '{tl.TagName}': copies brought in line with their films ({RunLog.Plural(writes, "write")})");
        }

        // The options of a movie list's library (RankedCollections.UseHscLibraryOptions); false when it has none.
        private bool UseTopListLibraryOptions(string folderPath)
        {
            var lib = RankedCollections.LibraryFor(_libraryManager, folderPath);
            if (lib == null || !long.TryParse(lib.ItemId, out var libId)) return false;
            RankedCollections.UseHscLibraryOptions(_libraryManager, libId, lib.Name, RankedCollections.MovieTypes, "Top-list library", _log, excludeFromSearch: true);
            return true;
        }

        // The movie copies Emby has indexed in a top-list folder.
        private List<BaseItem> TopListCopiesIn(string folderPath)
        {
            var prefix = folderPath.TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar;
            return _libraryManager.GetItemList(new InternalItemsQuery
            {
                IncludeItemTypes = new[] { "Movie" },
                Recursive = true,
                IsVirtualItem = false,
                PathStartsWith = prefix
            }).Where(i => !string.IsNullOrEmpty(i.Path) && i.Path.StartsWith(prefix, StringComparison.OrdinalIgnoreCase)).ToList();
        }

        // Show top-lists are rebuilt on every sync, manual ones too: their series get new episodes,
        // and each episode is a file in the list's folder. Tag-based lists also pick up the tag's
        // new members and order. Only changed files are touched (see ShowTopList.WriteFolder).
        private void SyncShowTopListFolders(PluginConfiguration config, string topListsPath, HashSet<string> managedTagNames, string? onlyTag = null)
        {
            var written = new List<string>();
            foreach (var tl in (config.TopLists ?? new List<TopListHomeSection>()).Where(ShowTopList.IsShows))
            {
                if (string.IsNullOrWhiteSpace(tl.TagName)) continue;
                if (onlyTag != null && !string.Equals(tl.TagName, onlyTag, StringComparison.OrdinalIgnoreCase)) continue;
                try
                {
                    var folderPath = Path.Combine(topListsPath, SanitizeTopListFolderName(tl.TagName));
                    var settings = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                    try
                    {
                        if (!string.IsNullOrEmpty(tl.HomeSectionSettings) && tl.HomeSectionSettings != "{}")
                            settings = _jsonSerializer.DeserializeFromString<Dictionary<string, string>>(tl.HomeSectionSettings) ?? settings;
                    }
                    catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                    var badgeStyle = BadgeLook.FromSettings(settings, "neutral");
                    int maxItems = tl.MaxItems;
                    if (maxItems <= 0 && settings.TryGetValue("MaxItems", out var mi) && int.TryParse(mi, out var parsed)) maxItems = parsed;

                    List<BaseItem> series;
                    if (managedTagNames.Contains(tl.TagName))
                    {
                        // Its chosen libraries, before Max items. None of them left: it keeps what it has.
                        var libraries = TopListLibraries.ForRun(tl, _libraryManager);
                        if (libraries.Gone)
                        {
                            _log.Warn($"Top-list '{tl.TagName}': none of its chosen libraries exists any more — it keeps its titles until you choose others in its source");
                            continue;
                        }
                        series = ShowTopList.SeriesForTag(_libraryManager, _jsonSerializer, tl.TagName);
                        bool hadSeries = series.Count > 0;
                        series = series.Where(libraries.Contains).ToList();
                        if (hadSeries && series.Count == 0) _log.Skip($"Top-list '{tl.TagName}': none of the source's titles are in its chosen libraries");
                    }
                    else
                    {
                        // Manual list: its series are the ones in the folder's manifest.
                        var manifest = ShowTopList.ReadManifest(folderPath, _jsonSerializer);
                        if (manifest.Count == 0) { _log.Skip($"Top-list '{tl.TagName}': no shows saved for this list"); continue; }
                        series = ShowTopList.ResolveSeries(_libraryManager, manifest.Select(e => (e.SeriesId, e.ImdbId)));
                    }
                    if (maxItems > 0) series = series.Take(maxItems).ToList();

                    var tlLib = RankedCollections.LibraryFor(_libraryManager, folderPath);
                    if (tlLib != null && long.TryParse(tlLib.ItemId, out var tlLibId))
                        RankedCollections.UseHscLibraryOptions(_libraryManager, tlLibId, tlLib.Name, RankedCollections.ShowTypes, "Top-list library", _log, excludeFromSearch: true);
                    int changesBefore = ShowTopList.Changes;
                    var count = ShowTopList.WriteFolder(folderPath, series, badgeStyle,
                        _libraryManager, _jsonSerializer, _httpClient, _providerManager, _fileSystem, m => _log.Warn(m),
                        ranked => TopListHistory.Update(tl.TagName, ranked, badgeStyle, _jsonSerializer, _libraryManager, _userManager, _userDataManager, m => _log.Warn(m)));
                    // One refresh of the library when a file changed (Emby does not watch the folder).
                    if (ShowTopList.Changes != changesBefore) RefreshTopListFolder(folderPath);
                    ShowTopList.ApplyIndexed(folderPath, _libraryManager, _jsonSerializer);
                    written.Add(folderPath);
                    _log.Ok($"Top-list '{tl.TagName}': {RunLog.Plural(count, "show")} synced to its library folder");
                }
                catch (Exception ex)
                {
                    _log.Warn($"Top-list '{tl.TagName}': shows could not be synced — {ex.Message}");
                }
            }
            // The copies' watched status, once for all lists: it reads every user's data, and a show is
            // often in several lists.
            try { ShowCopyStatus.Reconcile(written); } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        // What a top-list title's badged images are drawn from: its source images (path and date),
        // its rank, the list's look and the extras (movement, weeks, plays).
        internal static string RenderSignature(BaseItem item, int rank, string look, RankExtras? extras)
        {
            var images = item.ImageInfos ?? Array.Empty<ItemImageInfo>();
            string Src(ImageType t) => images.FirstOrDefault(i => i.Type == t) is ItemImageInfo ii ? ii.Path + "@" + ii.DateModified.Ticks : "";
            return string.Join("|", Src(ImageType.Primary), Src(ImageType.Thumb), Src(ImageType.Backdrop), rank, look,
                extras == null ? "" : $"{extras.Move}/{extras.Weeks}/{extras.Plays}/{extras.Show}");
        }

        private static string SanitizeTopListFolderName(string name) => TopListFiles.SafeName(name);
    }
}
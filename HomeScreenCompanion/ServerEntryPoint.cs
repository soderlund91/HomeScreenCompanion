using MediaBrowser.Controller.Collections;
using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Library;
using MediaBrowser.Controller.Persistence;
using MediaBrowser.Controller.Plugins;
using MediaBrowser.Controller.Providers;
using MediaBrowser.Model.Entities;
using MediaBrowser.Model.IO;
using MediaBrowser.Model.Logging;
using MediaBrowser.Model.Serialization;
using MediaBrowser.Model.Tasks;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace HomeScreenCompanion
{
    public class ServerEntryPoint : IServerEntryPoint
    {
        private readonly ILibraryManager _libraryManager;
        private readonly PluginLogger _logger;
        private readonly IJsonSerializer _jsonSerializer;
        private readonly IProviderManager _providerManager;
        private readonly IFileSystem _fileSystem;
        private readonly ICollectionManager _collectionManager;
        private readonly IItemRepository _itemRepository;
        private readonly IMediaSourceManager _mediaSourceManager;
        private readonly ITaskManager _taskManager;
        private readonly IUserDataManager _userDataManager;
        private readonly IUserManager _userManager;
        private NewLibraryWatcher? _libraryWatcher;
        private Timer? _firstScheduleCheck;

        private readonly object _strmLock = new object();
        // Keyed by InternalId, not Id: Emby derives the Guid from the path, so a top-list entry that
        // is deleted and re-created at the same path (list rebuilt / re-created under the same name)
        // keeps its Guid but gets a new InternalId — and must be linked again.
        private readonly HashSet<long> _processedStrmIds = new HashSet<long>();
        private readonly Dictionary<long, (int Count, DateTime Last)> _strmRepairs = new Dictionary<long, (int, DateTime)>();
        private readonly HashSet<long> _strmInFlight = new HashSet<long>();
        private readonly HashSet<long> _showCopiesInFlight = new HashSet<long>();

        public ServerEntryPoint(ILibraryManager libraryManager, ILogManager logManager, IJsonSerializer jsonSerializer, IProviderManager providerManager, IFileSystem fileSystem, ICollectionManager collectionManager, IItemRepository itemRepository, IMediaSourceManager mediaSourceManager, ITaskManager taskManager, IUserDataManager userDataManager, IUserManager userManager, MediaBrowser.Controller.Session.ISessionManager sessionManager,
            MediaBrowser.Controller.Configuration.IServerConfigurationManager serverConfigurationManager)
        {
            // Emby's metadata country: the country TMDb website pages are read for unless Settings name one.
            TmdbWebLinks.Initialize(serverConfigurationManager);
            // Emby's Live TV recording folders, for Hide Live TV recordings (Your Next Watch).
            LiveTvRecordings.Initialize(serverConfigurationManager);
            _libraryManager = libraryManager;
            _logger = PluginLog.Wrap(logManager.GetLogger("HomeScreenCompanion_RealTime"), "Real-time");
            _jsonSerializer = jsonSerializer;
            _providerManager = providerManager;
            _fileSystem = fileSystem;
            _collectionManager = collectionManager;
            _itemRepository = itemRepository;
            _mediaSourceManager = mediaSourceManager;
            _taskManager = taskManager;
            _userDataManager = userDataManager;
            _userManager = userManager;
            GentleMode.Initialize(sessionManager);
        }

        public void Run()
        {
            if (Plugin.Instance == null) return;
            // First, so the plugin's own log file is written (lines from before wait in its queue).
            PluginLog.Initialize(Plugin.Instance.DataFolderPath);
            RunAutoMigration();
            // Old tag top-lists move to their source's Create as top-list (once; see SourceTopLists).
            SourceTopLists.Json = _jsonSerializer;
            try { if (SourceTopLists.Migrate(Plugin.Instance.Configuration)) Plugin.Instance.SaveConfiguration(); }
            catch (Exception ex) { _logger.Warn($"[Migration] Top-lists could not be moved to their sources: {ex.Message}"); }
            TagCacheManager.Instance.Initialize(Plugin.Instance.DataFolderPath, _jsonSerializer);
            TopListCollectionMirror.Initialize(_libraryManager, _collectionManager, _logger);
            TitleRefs.Initialize(_libraryManager);
            RankedCopyGuard.Initialize(_libraryManager, _collectionManager, _logger);
            RealTimeTagger.Initialize(_libraryManager, _logger);
            ShowTopList.Initialize(_itemRepository, _mediaSourceManager);
            FilmFileInfo.Initialize(_libraryManager, _mediaSourceManager, _jsonSerializer);
            ShowCopyStatus.Initialize(_libraryManager, _userManager, _userDataManager, _itemRepository, _jsonSerializer, _logger);

            // Last run logs survive a restart (shown in the log modal and "Last run").
            LogStore.Initialize(Plugin.Instance.DataFolderPath, _jsonSerializer);
            GroupIssues.Initialize(Plugin.Instance.DataFolderPath, _jsonSerializer);
            HomeScreenCompanionTask.RestoreLog();
            HomeSectionSyncTask.RestoreLog();
            TopListSyncTask.RestoreLog();

            TopListCopies.Released += OnTopListFolderReleased;
            _libraryManager.ItemAdded += OnItemChanged;
            _libraryManager.ItemAdded += OnItemAdded;
            _libraryManager.ItemUpdated += OnItemChanged;
            _collectionManager.CollectionCreated += OnCollectionCreated;
            _collectionManager.ItemsAddedToCollection += OnItemsAddedToCollection;
            _collectionManager.ItemsRemovedFromCollection += OnItemsRemovedFromCollection;
            _userDataManager.UserDataSaved += OnUserDataSaved;

            // A library created in Emby later runs the Top-list section sync by itself.
            _libraryWatcher = new NewLibraryWatcher(_libraryManager, _taskManager, _jsonSerializer, _logger, Plugin.Instance.DataFolderPath);
            _libraryWatcher.Start();
            _firstScheduleCheck = ScheduleSwitchTask.StartFirstCheck(_taskManager);

            // "Keep the list in a file" (Missing tab): written again when the library changes.
            MissingTitlesExport.Initialize(_libraryManager, _jsonSerializer);
        }

        private void OnCollectionCreated(object sender, CollectionCreatedEventArgs e) =>
            TopListCollectionMirror.OnCollectionChanged(e.Collection, e.Options?.ItemIdList);

        private void OnItemsAddedToCollection(object sender, CollectionModifiedEventArgs e) =>
            TopListCollectionMirror.OnCollectionChanged(e.Collection, e.ItemsChanged);

        private void OnItemsRemovedFromCollection(object sender, CollectionModifiedEventArgs e)
        {
            TopListCollectionMirror.OnCollectionChanged(e.Collection, e.ItemsChanged);
            // A ranked copy taken out of its collection: RankedCopyGuard checks whether it belongs there.
            try
            {
                foreach (var id in e.ItemsChanged ?? new List<long>())
                {
                    var item = _libraryManager.GetItemById(id);
                    if (item != null && RankedCollections.IsRankedCopy(item)) RankedCopyGuard.QueueCopy(item);
                }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        // Played / marked played: a ranked copy, or a film with ranked copies, is checked once
        // playback has settled (RankedCopyGuard). Progress reports are skipped: the stop follows.
        // A show episode, season or series: its top-list copies and original are kept in step
        // (ShowCopyStatus, Keep top-list shows out of Favorites).
        private void OnUserDataSaved(object sender, UserDataSaveEventArgs e)
        {
            try
            {
                if (e?.Item == null || e.SaveReason == UserDataSaveReason.PlaybackProgress) return;
                RankedCopyGuard.QueueFilm(e.Item);
                ShowCopyStatus.OnUserDataSaved(e);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        private void RunAutoMigration()
        {
            try
            {
                var configDir = Path.GetDirectoryName(Plugin.Instance?.ConfigurationFilePath);
                if (configDir == null) return;
                var oldConfigPath = Path.Combine(configDir, "AutoTag.xml");
                if (!File.Exists(oldConfigPath)) return;

                _logger.Info("[Migration] AutoTag.xml found, starting automatic migration...");

                var oldConfig = Plugin.XmlSerializer.DeserializeFromFile(typeof(PluginConfiguration), oldConfigPath) as PluginConfiguration;
                if (oldConfig == null)
                {
                    _logger.Warn("[Migration] Could not parse AutoTag.xml — skipping migration.");
                    return;
                }

                var cfg = Plugin.Instance!.Configuration;
                cfg.TraktClientId         = oldConfig.TraktClientId;
                cfg.MdblistApiKey         = oldConfig.MdblistApiKey;
                cfg.TmdbApiKey            = oldConfig.TmdbApiKey;
                cfg.ExtendedConsoleOutput = oldConfig.ExtendedConsoleOutput;
                cfg.DryRunMode            = oldConfig.DryRunMode;
                if (oldConfig.Tags?.Count > 0) cfg.Tags = oldConfig.Tags;
                Plugin.Instance.SaveConfiguration();

                var newDataPath = Plugin.Instance.DataFolderPath;
                var oldDataPath = Path.Combine(Path.GetDirectoryName(newDataPath) ?? "", "AutoTag");
                if (Directory.Exists(oldDataPath))
                {
                    Directory.CreateDirectory(newDataPath);
                    var fileRenames = new System.Collections.Generic.Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                    {
                        { "autotag_cache.json",       "homescreencompanion_cache.json" },
                        { "autotag_history.txt",      "homescreencompanion_history.txt" },
                        { "autotag_collections.txt",  "homescreencompanion_collections.txt" }
                    };
                    foreach (var file in Directory.GetFiles(oldDataPath))
                    {
                        var oldName = Path.GetFileName(file);
                        var newName = fileRenames.TryGetValue(oldName, out var renamed) ? renamed : oldName;
                        var dest = Path.Combine(newDataPath, newName);
                        if (!File.Exists(dest)) File.Copy(file, dest);
                    }
                    var oldImages = Path.Combine(oldDataPath, "collection_images");
                    if (Directory.Exists(oldImages))
                    {
                        var newImages = Path.Combine(newDataPath, "collection_images");
                        Directory.CreateDirectory(newImages);
                        foreach (var file in Directory.GetFiles(oldImages))
                        {
                            var dest = Path.Combine(newImages, Path.GetFileName(file));
                            if (!File.Exists(dest)) File.Copy(file, dest);
                        }
                    }
                    Directory.Delete(oldDataPath, true);
                }

                File.Move(oldConfigPath, oldConfigPath + ".old");
                _logger.Info("[Migration] AutoTag migration completed successfully.");
            }
            catch (Exception ex)
            {
                _logger.Error("[Migration] Migration failed: " + ex.Message);
            }
        }

        private void OnItemChanged(object sender, ItemChangeEventArgs e)
        {
            ProcessItem(e.Item);
        }

        // A new ranked-collection copy gets its film's real-poster badge (only on add: copies are
        // saved often, and each rebuild of the badge map reads every movie).
        // A new show copy episode gets its original's watched status (ShowCopyStatus).
        private void OnItemAdded(object sender, ItemChangeEventArgs e)
        {
            if (e.Item is MediaBrowser.Controller.Entities.Movies.Movie && RankedCollections.IsRankedCopy(e.Item))
                RealPosterBadges.RankedCopyAdded();
            if (e.Item is MediaBrowser.Controller.Entities.TV.Episode && !e.Item.IsVirtualItem && ShowTopList.IsCopy(e.Item))
                ShowCopyStatus.QueueCopy(e.Item);
        }

        private void ProcessItem(BaseItem item)
        {
            if (item.IsVirtualItem) return;

            // Show top-list copies (series, seasons, episodes): rank, ranked images and the
            // originals' images, as soon as Emby indexes them.
            if ((item is MediaBrowser.Controller.Entities.TV.Series || item is MediaBrowser.Controller.Entities.TV.Season
                 || item is MediaBrowser.Controller.Entities.TV.Episode) && ShowTopList.IsCopy(item))
            {
                ProcessShowCopy(item);
                return;
            }

            if (!(item is MediaBrowser.Controller.Entities.Movies.Movie) && !(item is MediaBrowser.Controller.Entities.TV.Series))
                return;

            // Items under the top-list folder are .strm virtual copies. Never tag them, but DO
            // bring each one in line with its film (text, media info, cast; merged as a version):
            // without a runtime resume breaks and the movie is marked fully-watched on stop. This
            // fires as soon as Emby indexes the .strm; a sync working on the folder does it itself.
            if (Plugin.Instance != null && !string.IsNullOrEmpty(item.Path))
            {
                var topListsFolder = Path.Combine(Plugin.Instance.DataFolderPath, "toplists") + Path.DirectorySeparatorChar;
                if (item.Path.StartsWith(topListsFolder, StringComparison.OrdinalIgnoreCase))
                {
                    ProcessTopListStrmItem(item);
                    return;
                }
                // Ranked-collection copies: never tagged; the sync links and probes them, and
                // RankedCopyGuard puts back a membership or merge a later save of the copy lost.
                if (RankedCollections.IsRankedPath(item.Path)) { RankedCopyGuard.QueueCopy(item); return; }
            }

            // "Real-time tagging" off: the next sync tags the title (the cache is still filled, so
            // switching it on again works straight away). Copies above are not tagging.
            if (!RealTimeTagger.Enabled) return;

            var ids = item.ProviderIds;
            if (ids == null || ids.Count == 0) return;

            // Only looked up here (in memory, no write): Emby waits for this event during a scan.
            // The save happens in the background (RealTimeTagger), which reads the title again.
            var missing = TagCacheManager.Instance.GetTagsForIds(ids)
                .Where(t => !item.Tags.Contains(t, System.StringComparer.OrdinalIgnoreCase)).ToList();
            if (missing.Count == 0) return;

            // Dry run: said, not done (the next sync tags the title once it is switched off).
            if (DryRun.On)
            {
                foreach (var tag in missing) _logger.Info($"[Real-Time] [Dry run] '{item.Name}' would be tagged with '{tag}'");
                return;
            }
            RealTimeTagger.Queue(item.InternalId);
        }

        // Brings a freshly indexed top-list .strm item in line with its film (TopListCopies.Prepare:
        // text, media info, cast, merged as an alternate version; a probe only when the film has
        // no media info). Runs once per item per server session, on the first event where its IMDb
        // id is resolved (a copy a sync has ranked needs no id: its .strm names the film), one item at
        // a time and paced by gentle mode, and again when a later save took away the copy's rank, its
        // cast or its link to the film (a probe, Emby's or another plugin's, saves the copy as it was
        // before HSC filled it in, sometimes minutes later): at most five times in a row (counted from
        // zero again after six hours). Copies in a folder a sync is working on are left to that sync and
        // looked at when it is done (afterSync): it has prepared them, only what is lost since is put back.
        private void ProcessTopListStrmItem(BaseItem item, bool afterSync = false)
        {
            try
            {
                if (!(item is MediaBrowser.Controller.Entities.Movies.Movie)) return;
                if (TopListCopies.IsBusy(item.Path)) return;

                var imdb = item.GetProviderId("Imdb");
                // Metadata not resolved yet — a later ItemUpdated will carry it. A film without an IMDb id: only
                // a copy a sync has given its rank.
                if (string.IsNullOrEmpty(imdb) && TopListCopies.RankOf(item.Path) == null) return;

                // Dry run: left as it is, and not marked as done, so a later event links it once it is
                // switched off (the merge task does it too).
                if (DryRun.On) { _logger.Debug("[TopList] [Dry run] '" + item.Name + "' would be brought in line with its film"); return; }

                // Process each .strm item once, and again when it has lost something. The events of
                // our own writes while it is being processed are skipped (_strmInFlight).
                var internalId = item.InternalId;
                bool again;
                lock (_strmLock)
                {
                    if (_strmInFlight.Contains(internalId)) return;
                    if (afterSync) _processedStrmIds.Add(internalId);
                    again = _processedStrmIds.Contains(internalId);
                    if (again && _strmRepairs.TryGetValue(internalId, out var done) && done.Count >= 5
                        && DateTime.UtcNow - done.Last < TimeSpan.FromHours(6)) return;
                }
                if (again)
                {
                    var rank = TopListCopies.RankOf(item.Path);
                    if ((rank == null || string.Equals(item.SortName, rank, StringComparison.Ordinal))
                        && TopListCopies.IsLinked(item) == TopListCopies.Merge
                        && !TopListCopies.LostCast(item, _libraryManager)) return;
                }
                lock (_strmLock)
                {
                    if (!_strmInFlight.Add(internalId)) return;
                    if (!_processedStrmIds.Add(internalId))
                    {
                        _strmRepairs.TryGetValue(internalId, out var repairs);
                        _strmRepairs[internalId] = (DateTime.UtcNow - repairs.Last < TimeSpan.FromHours(6) ? repairs.Count + 1 : 1, DateTime.UtcNow);
                    }
                }

                var itemId   = item.Id;
                var itemName = item.Name;

                // Run the library mutations OFF the event thread. Emby raises ItemAdded/ItemUpdated
                // synchronously during a library scan, so calling MergeItems here directly would
                // re-enter the library mid-scan and can hang. A background task keeps this a true
                // "finishing touches in the background" operation.
                Task.Run(async () =>
                {
                    await TopListCopies.Gate.WaitAsync().ConfigureAwait(false);
                    try
                    {
                        var current = _libraryManager.GetItemById(internalId);
                        if (current == null) return;
                        if (TopListCopies.IsBusy(current.Path))
                        {
                            lock (_strmLock) { _processedStrmIds.Remove(current.InternalId); }
                            return;
                        }

                        var topListsFolder = Path.Combine(Plugin.Instance.DataFolderPath, "toplists") + Path.DirectorySeparatorChar;

                        // Find the original (non-top-list) movies that share this IMDb id — several
                        // when versions are separate items; the first is the merge target.
                        // Runs once per indexed .strm, so query by IMDb id rather than loading
                        // every movie; the Where() below keeps the result exact regardless.
                        var originals = string.IsNullOrEmpty(imdb) ? new List<BaseItem>() : _libraryManager.GetItemList(new InternalItemsQuery
                        {
                            IncludeItemTypes = new[] { "Movie" },
                            Recursive = true,
                            IsVirtualItem = false,
                            AnyProviderIdEquals = new List<KeyValuePair<string, string>> { new KeyValuePair<string, string>("Imdb", imdb) }
                        }).Where(m => m.Id != itemId
                            && !string.IsNullOrEmpty(m.Path)
                            && !m.Path.StartsWith(topListsFolder, StringComparison.OrdinalIgnoreCase)
                            && !RankedCollections.IsRankedPath(m.Path)
                            && string.Equals(m.GetProviderId("Imdb"), imdb, StringComparison.OrdinalIgnoreCase))
                          .ToList();

                        // The film the .strm points at; else the first with the IMDb id (merged with that one,
                        // or with "Prioritize high quality" with the film it plays, as the sync does).
                        BaseItem? primary = originals.Count > 0 ? originals[0] : null;
                        var film = TopListCopies.FilmOf(current, _libraryManager) ?? primary;
                        int writes = 0;
                        if (film != null)
                        {
                            writes = TopListCopies.Prepare(current, film, BestCopy.Enabled ? film : primary ?? film, null, false,
                                _libraryManager, _providerManager, _fileSystem, m => _logger.Warn("[TopList] " + m), null, CancellationToken.None, probe: !again);

                            // Optional: same collection memberships as the originals.
                            if (TopListCollectionMirror.Enabled && originals.Count > 0)
                                await TopListCollectionMirror.SyncCopy(_libraryManager.GetItemById(itemId) ?? current, originals);
                        }
                        // No film in the library: Emby probes the copy (low priority), idempotent.
                        else if (MergeTopListVersionsTask.QueueStrmProbe(_providerManager, _fileSystem, current)) writes++;
                        if (writes > 0)
                        {
                            _logger.Info("[TopList] '" + itemName + "' brought in line with its film (" + writes + " write" + (writes == 1 ? "" : "s") + ")");
                            await GentleMode.WroteAsync(CancellationToken.None, writes).ConfigureAwait(false);
                        }
                    }
                    catch (Exception ex)
                    {
                        _logger.Error("[TopList] ProcessTopListStrmItem(bg) error: " + ex.Message);
                    }
                    finally
                    {
                        lock (_strmLock) { _strmInFlight.Remove(internalId); }
                        TopListCopies.Gate.Release();
                    }
                });
            }
            catch (Exception ex)
            {
                _logger.Error("[TopList] ProcessTopListStrmItem error: " + ex.Message);
            }
        }

        // A sync has let go of a list's folder (off its thread: the check reads each copy).
        private void OnTopListFolderReleased(string[] paths) => Task.Run(() =>
        {
            foreach (var path in paths)
            {
                try
                {
                    var item = _libraryManager.FindByPath(path, false);
                    if (item != null) ProcessTopListStrmItem(item, afterSync: true);
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
        });

        // Runs off the event thread (events fire synchronously during a library scan). Our own
        // UpdateItem raises ItemUpdated again; the in-flight set and Refresh's "nothing to do"
        // check keep that from looping.
        private void ProcessShowCopy(BaseItem item)
        {
            // Dry run: a later event (or the next top-list sync) updates it once it is switched off.
            if (DryRun.On) { _logger.Debug("[TopList] [Dry run] Show copy '" + item.Name + "' would be updated"); return; }
            var internalId = item.InternalId;
            lock (_strmLock)
            {
                if (!_showCopiesInFlight.Add(internalId)) return;
            }
            Task.Run(() =>
            {
                try
                {
                    var current = _libraryManager.GetItemById(internalId);
                    if (current != null) ShowTopList.Refresh(current, _libraryManager, _jsonSerializer);
                }
                catch (Exception ex)
                {
                    _logger.Warn("[TopList] Show copy '" + item.Name + "' could not be updated: " + ex.Message);
                }
                finally
                {
                    lock (_strmLock) { _showCopiesInFlight.Remove(internalId); }
                }
            });
        }

        public void Dispose()
        {
            TopListCopies.Released -= OnTopListFolderReleased;
            _libraryManager.ItemAdded -= OnItemChanged;
            _libraryManager.ItemAdded -= OnItemAdded;
            _libraryManager.ItemUpdated -= OnItemChanged;
            _collectionManager.CollectionCreated -= OnCollectionCreated;
            _collectionManager.ItemsAddedToCollection -= OnItemsAddedToCollection;
            _collectionManager.ItemsRemovedFromCollection -= OnItemsRemovedFromCollection;
            _userDataManager.UserDataSaved -= OnUserDataSaved;
            _libraryWatcher?.Dispose();
            _firstScheduleCheck?.Dispose();
            MissingTitlesExport.Dispose();
            PluginLog.Flush();
        }
    }
}
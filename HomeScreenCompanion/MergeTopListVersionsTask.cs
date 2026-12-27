using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Library;
using MediaBrowser.Controller.Providers;
using MediaBrowser.Model.Entities;
using MediaBrowser.Model.IO;
using MediaBrowser.Model.Logging;
using MediaBrowser.Model.Querying;
using MediaBrowser.Model.Tasks;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace HomeScreenCompanion
{
    public class MergeTopListVersionsTask : IScheduledTask, IConfigurableScheduledTask
    {
        private readonly ILibraryManager _libraryManager;
        private readonly IProviderManager _providerManager;
        private readonly IFileSystem _fileSystem;

        public static List<string> ExecutionLog { get; } = new List<string>();
        public static bool IsRunning { get; private set; } = false;
        private static RunLog _log = new RunLog(ExecutionLog, null, "", false);
        public static string LastRunStatus { get; private set; } = "Never";

        private readonly PluginLogger _logger;

        public MergeTopListVersionsTask(ILibraryManager libraryManager, IProviderManager providerManager, IFileSystem fileSystem, ILogManager logManager)
        {
            _libraryManager = libraryManager;
            _providerManager = providerManager;
            _fileSystem = fileSystem;
            _logger = PluginLog.Wrap(logManager.GetLogger("HomeScreenCompanion_TopListMerge"), "Top-list merge");
        }

        // Gives a .strm copy a real RunTimeTicks and MediaStreams. Without them, freshly indexed
        // .strm items have RunTimeTicks = 0, which makes Emby mark the movie fully played (instead
        // of saving a resume point) when stopped mid-playback. With the film it stands for at hand,
        // its media info is copied (no probe, no online lookup, two saves). Otherwise Emby probes
        // the .strm target at low priority (EnableRemoteContentProbe: .strm targets are skipped
        // during a normal library scan). Returns true when it wrote or queued something.
        internal static bool QueueStrmProbe(IProviderManager providerManager, IFileSystem fileSystem, BaseItem li,
            ILibraryManager? libraryManager = null, BaseItem? film = null, bool lostStreams = false)
        {
            if (providerManager == null || fileSystem == null || li == null) return false;
            // Already has a real runtime → nothing to fix. Makes this safe to call repeatedly
            // (e.g. from the post-creation poll loop) without re-probing healthy items.
            // lostStreams: it has a runtime but its streams are gone (ShowTopList.CopyMediaStreams).
            if (!lostStreams && (li.RunTimeTicks ?? 0) > 0) return false;
            if (libraryManager != null && film != null && CopyMediaInfo(libraryManager, li, film)) return true;
            try
            {
                var opts = new MetadataRefreshOptions(fileSystem)
                {
                    MetadataRefreshMode      = MetadataRefreshMode.FullRefresh,
                    EnableRemoteContentProbe = true,
                    ImageRefreshMode         = MetadataRefreshMode.ValidationOnly, // keep our ranked posters
                    ReplaceAllImages         = false,
                    ForceSave                = true
                };
                providerManager.QueueRefresh(li.InternalId, opts, RefreshPriority.Low);
                return true;
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return false; }
        }

        // The film's runtime, size, resolution and streams on the copy. False when the film has no
        // media info itself (not probed yet).
        internal static bool CopyMediaInfo(ILibraryManager libraryManager, BaseItem copy, BaseItem film)
        {
            if ((film.RunTimeTicks ?? 0) <= 0) return false;
            try
            {
                bool changed = ShowTopList.SyncVideoInfo(copy, film);
                if (copy.RunTimeTicks != film.RunTimeTicks) { copy.RunTimeTicks = film.RunTimeTicks; changed = true; }
                if (changed) libraryManager.UpdateItem(copy, copy.Parent, ItemUpdateType.MetadataEdit, null);
                ShowTopList.CopyMediaStreams(copy, film);
                return true;
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return false; }
        }

        public string Key => "MergeTopListVersionsTask";
        public string Name => "Merge top-list versions with library";
        public string Description => "Links each top-list .strm item to its corresponding library movie as an alternate version (like 1080p/4K) to prevent UI duplicates, and syncs their collection memberships when that option is on. With \"Merge top-list movies\" off it unlinks them instead. Run this after a library scan has indexed newly added top-list entries.";
        public string Category => "Home Screen Companion";

        // Not listed in Emby's Scheduled Tasks (copies are merged as Emby adds them; this repair run is in the Run menu). It still runs on its triggers.
        public bool IsHidden => true;
        public bool IsEnabled => true;
        public bool IsLogged => true;

        public IEnumerable<TaskTriggerInfo> GetDefaultTriggers() => Array.Empty<TaskTriggerInfo>();

        public Task Execute(CancellationToken cancellationToken, IProgress<double> progress)
        {
            IsRunning = true;
            lock (ExecutionLog) { ExecutionLog.Clear(); }
            var startTime = DateTime.Now;
            _log = new RunLog(ExecutionLog, _logger, "[Top-list merge]", Plugin.Instance?.Configuration?.ExtendedConsoleOutput ?? false);
            try
            {
                _log.Info($"» Merging top-list versions with library  ·  {startTime:yyyy-MM-dd HH:mm}");
                bool dry = Plugin.Instance?.Configuration?.DryRunMode == true;
                if (dry) _log.Warn(DryRun.Header);
                var merged = MergeAll(_libraryManager, _providerManager, _fileSystem, cancellationToken, dry);
                // Bring collection memberships of all copies in line with the setting (mirror or clear).
                var collChanges = TopListCollectionMirror.SyncAll(cancellationToken, dry).GetAwaiter().GetResult();
                var what = TopListCopies.Merge ? "linked to library movies" : "unlinked from library movies (Merge top-list movies is off)";
                if (dry)
                {
                    LastRunStatus = $"Dry run — {merged} item(s) would be {(TopListCopies.Merge ? "linked" : "unlinked")}.";
                    _log.Ok($"Dry run: {RunLog.Plural(merged, "top-list item")} would be {what}  ·  {RunLog.Elapsed(DateTime.Now - startTime)}");
                    if (collChanges > 0)
                        _log.Ok($"Dry run: {RunLog.Plural(collChanges, "collection membership")} would be updated on top-list items");
                    return Task.CompletedTask;
                }
                LastRunStatus = $"Done — {merged} item(s) {(TopListCopies.Merge ? "linked" : "unlinked")}.";
                _log.Ok($"{RunLog.Plural(merged, "top-list item")} {what}  ·  {RunLog.Elapsed(DateTime.Now - startTime)}");
                if (collChanges > 0)
                    _log.Ok($"{RunLog.Plural(collChanges, "collection membership")} updated on top-list items");
            }
            catch (Exception ex)
            {
                LastRunStatus = $"Error: {ex.Message}";
                _log.Error($"Merge aborted: {ex.Message}");
            }
            finally
            {
                IsRunning = false;
            }
            return Task.CompletedTask;
        }

        // dry: counts (and logs) the copies that are not linked yet, without linking or probing.
        // With "Merge top-list movies" off: unlinks (or counts) the ones that are linked.
        internal static int MergeAll(ILibraryManager libraryManager, IProviderManager providerManager, IFileSystem fileSystem, CancellationToken cancellationToken, bool dry = false)
        {
            var dataPath = Plugin.Instance?.DataFolderPath;
            if (string.IsNullOrEmpty(dataPath)) return 0;

            var topListsFolder = Path.Combine(dataPath, "toplists") + Path.DirectorySeparatorChar;
            if (!Directory.Exists(topListsFolder.TrimEnd(Path.DirectorySeparatorChar))) return 0;

            // Build IMDb → original movie lookup (non-strm items only)
            var origLookup = new Dictionary<string, BaseItem>(StringComparer.OrdinalIgnoreCase);
            foreach (var m in libraryManager.GetItemList(new InternalItemsQuery
            {
                IncludeItemTypes = new[] { "Movie" },
                Recursive = true,
                IsVirtualItem = false
            }))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (string.IsNullOrEmpty(m.Path)) continue;
                if (m.Path.StartsWith(topListsFolder, StringComparison.OrdinalIgnoreCase)) continue;
                if (RankedCollections.IsRankedPath(m.Path)) continue;
                var imdb = m.GetProviderId("Imdb");
                if (!string.IsNullOrEmpty(imdb) && !origLookup.ContainsKey(imdb))
                    origLookup[imdb] = m;
            }

            _log.Debug($"  {origLookup.Count:N0} library movies with IMDb id");

            // Find all indexed STRM items living under any top-list subfolder
            var strmItems = libraryManager.GetItemList(new InternalItemsQuery
            {
                IncludeItemTypes = new[] { "Movie" },
                Recursive = true,
                IsVirtualItem = false
            }).Where(i => !string.IsNullOrEmpty(i.Path)
                       && i.Path.StartsWith(topListsFolder, StringComparison.OrdinalIgnoreCase))
              .ToList();

            _log.Debug($"  {strmItems.Count} indexed top-list items found");

            int merged = 0;

            foreach (var li in strmItems)
            {
                cancellationToken.ThrowIfCancellationRequested();

                if (!TopListCopies.Merge)
                {
                    if (!TopListCopies.IsLinked(li)) continue;
                    try
                    {
                        if (!dry) TopListCopies.Unlink(li, libraryManager);
                        merged++;
                        _log.Debug(dry ? $"  [Dry run] '{li.Name}' would be unlinked" : $"  '{li.Name}' unlinked");
                    }
                    catch (Exception ex) { _log.Warn($"'{li.Name}' could not be unlinked: {ex.Message}"); }
                    continue;
                }

                var imdb = li.GetProviderId("Imdb");
                if (string.IsNullOrEmpty(imdb)) continue;
                if (!origLookup.TryGetValue(imdb, out var primary)) continue;
                // "Prioritize high quality": the film the copy plays (as the sync merges it).
                if (BestCopy.Enabled && TopListCopies.FilmOf(li, libraryManager) is BaseItem plays && TopListCollectionMirror.IsOriginal(plays)) primary = plays;
                if (li.Id == primary.Id) continue;

                if (dry)
                {
                    if (primary is Video pv && pv.GetAlternateVersionIds().Contains(li.InternalId)
                        && !BestCopy.LinkedToOtherFilm(li, primary, libraryManager)) continue;
                    merged++;
                    _log.Debug($"  [Dry run] '{li.Name}' would be linked to '{primary.Name}'");
                    continue;
                }

                try
                {
                    // Still a version of another film: leaves it first (Emby's merge would join the two films).
                    BestCopy.DetachFromOtherFilm(li, primary, libraryManager);
                    libraryManager.MergeItems(new[] { primary, li });
                    QueueStrmProbe(providerManager, fileSystem, li, libraryManager, primary);
                    merged++;
                    _log.Debug($"  '{li.Name}' linked to '{primary.Name}'");
                }
                catch (Exception ex)
                {
                    _log.Warn($"'{li.Name}' could not be linked to '{primary.Name}': {ex.Message}");
                }
            }

            return merged;
        }

        // Merges + probes only the STRM items living under a single top-list folder.
        // Used right after a top-list is created (post library-scan) so RunTimeTicks is filled in
        // automatically without waiting for the daily task. Returns how many STRM items are indexed
        // under the folder and how many were mergeable, so the caller can poll until the async scan
        // has fully indexed the new items. "Merge top-list movies" off: probed only (and unlinked).
        internal static (int indexed, int merged) MergeAndProbeFolder(
            ILibraryManager libraryManager, IProviderManager providerManager, IFileSystem fileSystem,
            string folderPath, CancellationToken cancellationToken)
        {
            if (string.IsNullOrEmpty(folderPath)) return (0, 0);
            var folderPrefix = folderPath.TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar;

            var dataPath = Plugin.Instance?.DataFolderPath;
            var topListsFolder = string.IsNullOrEmpty(dataPath)
                ? null
                : Path.Combine(dataPath, "toplists") + Path.DirectorySeparatorChar;

            var allMovies = libraryManager.GetItemList(new InternalItemsQuery
            {
                IncludeItemTypes = new[] { "Movie" },
                Recursive = true,
                IsVirtualItem = false
            });

            // IMDb → original (non-strm) movie lookup
            var origLookup = new Dictionary<string, BaseItem>(StringComparer.OrdinalIgnoreCase);
            foreach (var m in allMovies)
            {
                if (string.IsNullOrEmpty(m.Path)) continue;
                if (topListsFolder != null && m.Path.StartsWith(topListsFolder, StringComparison.OrdinalIgnoreCase)) continue;
                if (RankedCollections.IsRankedPath(m.Path)) continue;
                var imdb = m.GetProviderId("Imdb");
                if (!string.IsNullOrEmpty(imdb) && !origLookup.ContainsKey(imdb))
                    origLookup[imdb] = m;
            }

            var strmItems = allMovies
                .Where(i => !string.IsNullOrEmpty(i.Path)
                         && i.Path.StartsWith(folderPrefix, StringComparison.OrdinalIgnoreCase))
                .ToList();

            int merged = 0;
            foreach (var li in strmItems)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var imdb = li.GetProviderId("Imdb");
                if (string.IsNullOrEmpty(imdb)) continue;
                if (!origLookup.TryGetValue(imdb, out var primary)) continue;
                // "Prioritize high quality": the film the copy plays (as the sync merges it).
                if (BestCopy.Enabled && TopListCopies.FilmOf(li, libraryManager) is BaseItem plays && TopListCollectionMirror.IsOriginal(plays)) primary = plays;
                if (li.Id == primary.Id) continue;
                try
                {
                    // Already a version of it (the real-time handler links new copies too). Still a
                    // version of another film: leaves it first (Emby's merge would join the two films).
                    if (!TopListCopies.Merge) TopListCopies.Unlink(li, libraryManager);
                    else
                    {
                        bool detached = BestCopy.DetachFromOtherFilm(li, primary, libraryManager);
                        if (detached || !TopListCopies.IsMerged(li, primary)) libraryManager.MergeItems(new[] { primary, li });
                    }
                    QueueStrmProbe(providerManager, fileSystem, li, libraryManager, primary);
                    merged++;
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }

            return (strmItems.Count, merged);
        }
    }
}

using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Entities.TV;
using MediaBrowser.Controller.Library;
using MediaBrowser.Controller.Persistence;
using MediaBrowser.Model.Entities;
using MediaBrowser.Model.Querying;
using MediaBrowser.Model.Serialization;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace HomeScreenCompanion
{
    /// <summary>
    /// Keep top-list shows out of Favorites (TopListShowsOutOfFavorites, on by default, owner
    /// 2026-12-15). Emby keeps a user's data (favorite, rating, watched, resume point) under a key
    /// that a series takes from its TVDb id, else its IMDb id, else "tmdb-series-" + its TMDb id;
    /// a season adds its number and an episode its season and episode number. A show copy that
    /// carries the original's ids therefore shares every one of those with the original, so a
    /// favorite show or episode showed up once per top-list in Favorites (Emby's Favorites view
    /// asks every library the user can open, hidden ones too, and cannot leave one out).
    ///
    /// With the setting on, a copy series keeps only its TMDb id (no id at all when the original
    /// has neither a TVDb nor an IMDb id, since "tmdb-series-" would be the original's key too),
    /// which gives the copy, its seasons and its episodes keys of their own. This class then keeps
    /// what should be shared in step:
    ///  * watched status (played, play count, last played, resume point) of each episode, both
    ///    ways: the newest wins (PlaystateLastModified, which Emby sets on every change including
    ///    "mark unplayed", then LastPlayedDate, then the original);
    ///  * a favorite or rating set on a copy (series, season or episode) moves to the original and
    ///    is cleared on the copy, so it outlives the copy and Favorites shows the original only.
    ///
    /// Emby stores the key on each item when the item is saved (MediaItems.UserDataKeyId), not when
    /// it is read, so a copy series whose ids change must have its seasons and episodes saved again
    /// (SyncChildren) before they use the new key. The series' PresentationUniqueKey follows the ids
    /// too, and its seasons and episodes are listed by it: SyncPresentationKey and SyncChildren keep
    /// the two in line, whatever the setting.
    ///
    /// Triggers: a user's data saved on an episode, season or series (not playback progress, the
    /// stop follows), a new copy episode indexed, and a copy series whose ids changed. They are
    /// collected and handled once they go quiet. Every top-list run fills in the copies of the list
    /// it wrote (Reconcile, after ShowTopList.ApplyIndexed). Writes are compared first, so the
    /// events our own saves raise end in a check that changes nothing.
    ///
    /// Dry run: nothing is carried over, the log says what would be (owner, 2026-12-15); the next
    /// top-list run after it catches up. A disabled Emby user is left alone (rule 10).
    /// </summary>
    internal static class ShowCopyStatus
    {
        private static ILibraryManager? _libraryManager;
        private static IUserManager? _userManager;
        private static IUserDataManager? _userDataManager;
        private static IItemRepository? _itemRepository;
        private static IJsonSerializer? _json;
        private static PluginLogger? _logger;

        private static readonly TimeSpan QuietDelay = TimeSpan.FromSeconds(3);
        private static readonly object _lock = new object();
        // (user InternalId, item InternalId) from user data events, in the order they came: the
        // last change to an item wins.
        private static readonly List<(long User, long Item)> _pendingItems = new List<(long, long)>();
        // Copy items to fill in for every user: new copy episodes, copy series whose ids changed.
        private static readonly HashSet<long> _pendingCopies = new HashSet<long>();
        private static Timer? _timer;
        private static int _running;

        // Set while this class saves user data: the event that save raises is ours.
        [ThreadStatic] private static bool _writing;

        private static readonly string[] KeyIds = { "Tvdb", "Imdb", "Tmdb" };

        internal static void Initialize(ILibraryManager libraryManager, IUserManager userManager, IUserDataManager userDataManager,
            IItemRepository itemRepository, IJsonSerializer json, PluginLogger logger)
        {
            _libraryManager = libraryManager;
            _userManager = userManager;
            _userDataManager = userDataManager;
            _itemRepository = itemRepository;
            _json = json;
            _logger = logger;
        }

        internal static bool Enabled => Plugin.Instance?.Configuration?.TopListShowsOutOfFavorites != false;

        // ── Which ids a copy series carries ─────────────────────────────────────────────────

        /// <summary>
        /// The ids a copy of this series carries: all three with the setting off (the copy shares
        /// the original's user data), only TMDb with it on, none when the original has no TVDb or
        /// IMDb id. Used for the nfo (ShowTopList.BuildSeriesNfo) and the indexed copy (SyncIds).
        /// </summary>
        internal static string[] IdsForCopy(BaseItem original)
        {
            if (!Enabled) return KeyIds;
            bool ownKeyWithTmdb = !string.IsNullOrEmpty(original.GetProviderId("Tvdb")) || !string.IsNullOrEmpty(original.GetProviderId("Imdb"));
            return ownKeyWithTmdb ? new[] { "Tmdb" } : Array.Empty<string>();
        }

        /// <summary>Gives an indexed copy series the ids IdsForCopy says. True when they changed.</summary>
        internal static bool SyncIds(BaseItem copy, BaseItem original)
        {
            var keep = IdsForCopy(original);
            bool changed = false;
            foreach (var name in KeyIds)
            {
                var want = keep.Contains(name) ? original.GetProviderId(name) : null;
                var have = copy.GetProviderId(name);
                if (string.Equals(want ?? "", have ?? "", StringComparison.Ordinal)) continue;
                copy.SetProviderId(name, want);
                changed = true;
            }
            return changed;
        }

        /// <summary>
        /// Gives a copy series the PresentationUniqueKey Emby would work out for it now. Emby builds
        /// it from the user data key (so from the ids), the language and the library, and works it
        /// out again only when it refreshes the series (MetadataService). True when it changed.
        /// </summary>
        internal static bool SyncPresentationKey(BaseItem copySeries, ILibraryManager libraryManager)
        {
            var folders = libraryManager.GetCollectionFolders(copySeries);
            var key = copySeries.CreatePresentationUniqueKey(folders, libraryManager.GetLibraryOptions(copySeries), null, CancellationToken.None);
            if (string.IsNullOrEmpty(key) || string.Equals(copySeries.PresentationUniqueKey, key, StringComparison.Ordinal)) return false;
            copySeries.PresentationUniqueKey = key;
            return true;
        }

        /// <summary>
        /// Brings the seasons and episodes of a copy series in line with it, after the series
        /// itself was saved. Emby lists a series' seasons and episodes by its PresentationUniqueKey
        /// (their SeriesPresentationUniqueKey), and works theirs out only when it refreshes them, so
        /// after a change to the series' key the copy showed no episodes at all (LAN 2026-12-15).
        /// idsChanged: the series has new ids, so every child is saved again to take the user data
        /// key they give (Emby works that key out when an item is saved), and they are filled in
        /// for every user. Saved straight to the repository: no ItemUpdated storm.
        /// </summary>
        internal static void SyncChildren(BaseItem copySeries, bool idsChanged)
        {
            if (_libraryManager == null || _itemRepository == null) return;
            var seriesKey = copySeries.PresentationUniqueKey;
            var children = ShowTopList.ItemsBelow(_libraryManager, copySeries)
                .Where(i => (i is Season || i is Episode) && ShowTopList.IsCopy(i)).ToList();
            var save = new List<BaseItem>();
            foreach (var child in children)
            {
                bool keyChanged = !string.IsNullOrEmpty(seriesKey) && !string.Equals(child.SeriesPresentationUniqueKey, seriesKey, StringComparison.Ordinal);
                if (keyChanged) child.SeriesPresentationUniqueKey = seriesKey;
                if (keyChanged || idsChanged) save.Add(child);
            }
            if (save.Count > 0)
            {
                _itemRepository.SaveItems(save, CancellationToken.None);
                _logger?.Debug($"[TopList] Show copy '{copySeries.Name}': {RunLog.Plural(save.Count, "season or episode", "seasons and episodes")} saved again ({(idsChanged ? "new ids" : "series key")})");
            }
            if (idsChanged) QueueCopy(copySeries);
        }

        // ── Events ──────────────────────────────────────────────────────────────────────────

        /// <summary>A user's data was saved (ServerEntryPoint). Progress reports are skipped: the stop follows.</summary>
        internal static void OnUserDataSaved(UserDataSaveEventArgs? e)
        {
            if (_writing || e?.Item == null || e.User == null || e.SaveReason == UserDataSaveReason.PlaybackProgress) return;
            if (!(e.Item is Episode || e.Item is Season || e.Item is Series) || !Enabled) return;
            lock (_lock)
            {
                var k = (e.User.InternalId, e.Item.InternalId);
                _pendingItems.Remove(k);
                _pendingItems.Add(k);
                Arm();
            }
        }

        /// <summary>A copy (episode, season or series) to fill in for every user.</summary>
        internal static void QueueCopy(BaseItem? copy)
        {
            if (copy == null || !ShowTopList.IsCopy(copy) || !Enabled) return;
            lock (_lock) { _pendingCopies.Add(copy.InternalId); Arm(); }
        }

        // Caller holds _lock.
        private static void Arm()
        {
            if (_timer == null) _timer = new Timer(_ => Flush(), null, QuietDelay, Timeout.InfiniteTimeSpan);
            else _timer.Change(QuietDelay, Timeout.InfiniteTimeSpan);
        }

        private static void Flush()
        {
            if (_libraryManager == null || _userManager == null || _userDataManager == null) return;
            if (Interlocked.CompareExchange(ref _running, 1, 0) != 0) { lock (_lock) Arm(); return; }
            (long User, long Item)[] items; long[] copies;
            lock (_lock)
            {
                items = _pendingItems.ToArray(); _pendingItems.Clear();
                copies = _pendingCopies.ToArray(); _pendingCopies.Clear();
            }
            Task.Run(() =>
            {
                try
                {
                    if (!Enabled) return;
                    var map = Map.Read();
                    bool dry = DryRun.On;
                    var counts = new Counts();
                    var users = new Dictionary<long, User?>();
                    User? UserOf(long id)
                    {
                        if (!users.TryGetValue(id, out var u)) users[id] = u = _userManager!.GetUserById(id);
                        return u;
                    }
                    foreach (var (userId, itemId) in items)
                    {
                        var user = UserOf(userId);
                        var item = _libraryManager!.GetItemById(itemId);
                        if (user == null || item == null) continue;
                        try { SyncItem(user, item, map, dry, counts, source: item); }
                        catch (Exception ex) { _logger?.Warn($"[TopList] Watched status of '{item.Name}' could not be carried over to or from its top-list copies: {ex.Message}"); }
                    }
                    if (copies.Length > 0)
                    {
                        var all = ActiveUsers();
                        foreach (var id in copies)
                        {
                            var copy = _libraryManager!.GetItemById(id);
                            if (copy == null) continue;
                            try
                            {
                                var series = copy as Series ?? (copy as Season)?.Series ?? (copy as Episode)?.Series;
                                if (series == null) continue;
                                if (copy is Series) SyncSeries(series, map, dry, counts, (_, __) => all);
                                else foreach (var u in all) SyncItem(u, copy, map, dry, counts, source: null);
                            }
                            catch (Exception ex) { _logger?.Warn($"[TopList] Watched status of top-list copy '{copy.Name}' could not be filled in: {ex.Message}"); }
                        }
                    }
                    counts.Log(dry, null, routine: copies.Length == 0);
                }
                catch (Exception ex) { _logger?.Warn($"[TopList] Watched status of top-list show copies could not be carried over: {ex.Message}"); }
                finally { Interlocked.Exchange(ref _running, 0); }
            });
        }

        /// <summary>
        /// Fills in every copy series in these show list folders for every user, both ways. Called
        /// once per run (full sync, Run Group, the page's top-list buttons), after every list's
        /// ShowTopList.ApplyIndexed: the copies need their ids. Each show is compared once with all
        /// its copies, whichever lists they are in, and only for the users who have saved data for
        /// one of them. A run in dry run never gets here (SyncTopListFolders stops first).
        /// </summary>
        internal static void Reconcile(ICollection<string> folderPaths)
        {
            if (folderPaths.Count == 0 || !Enabled || _libraryManager == null || _userManager == null || _userDataManager == null || _json == null) return;
            var map = Map.Read();
            var prefixes = folderPaths.Select(f => f.TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar).ToList();
            // One copy of each show is enough: SyncSeries takes the original and all its copies.
            var shows = map.OriginalToCopies.Values
                .Select(copies => copies.FirstOrDefault(c => prefixes.Any(p => c.Path.StartsWith(p, StringComparison.OrdinalIgnoreCase))))
                .Where(c => c != null).ToList();
            if (shows.Count == 0) return;
            bool dry = DryRun.On;
            var counts = new Counts();
            // Which users have saved data under each key: a title nobody has any for is skipped unread.
            var usersByKey = new Dictionary<string, List<User>>(StringComparer.Ordinal);
            foreach (var user in ActiveUsers())
                foreach (var key in _userDataManager.GetAllUserData(user.InternalId).Select(d => d.Key))
                {
                    if (string.IsNullOrEmpty(key)) continue;
                    if (!usersByKey.TryGetValue(key, out var list)) usersByKey[key] = list = new List<User>(1);
                    if (list.Count == 0 || list[list.Count - 1] != user) list.Add(user);
                }
            if (usersByKey.Count == 0) return;
            IEnumerable<User> UsersFor(BaseItem original, List<BaseItem> copies)
            {
                List<User>? found = null;
                foreach (var item in copies.Concat(new[] { original }))
                {
                    if (!usersByKey.TryGetValue(item.GetUserDataKey(null) ?? "", out var list) || list == found) continue;
                    found = found == null ? list : found.Union(list).ToList(); // each user once
                }
                return found ?? Enumerable.Empty<User>();
            }
            foreach (var show in shows)
            {
                try { SyncSeries(show!, map, dry, counts, UsersFor); }
                catch (Exception ex) { _logger?.Warn($"[TopList] Watched status of top-list copy '{show!.Name}' could not be filled in: {ex.Message}"); }
                map.Forget(show!); // its episodes and its copies' are not needed again
            }
            counts.Log(dry, folderPaths.Count == 1 ? Path.GetFileName(folderPaths.First().TrimEnd(Path.DirectorySeparatorChar)) : null);
        }

        private static List<User> ActiveUsers() =>
            _userManager!.GetUserList(new UserQuery { IsDisabled = false }).ToList();

        // ── Matching copies and originals ───────────────────────────────────────────────────

        // Copy series ↔ original series, from the show lists' manifests (hsc_shows.json).
        private sealed class Map
        {
            public readonly Dictionary<long, BaseItem> CopyToOriginal = new Dictionary<long, BaseItem>();
            public readonly Dictionary<long, List<BaseItem>> OriginalToCopies = new Dictionary<long, List<BaseItem>>();
            // Episodes and seasons of a series by number, read once per pass.
            private readonly Dictionary<long, Dictionary<(int, int), BaseItem>> _episodes = new Dictionary<long, Dictionary<(int, int), BaseItem>>();
            private readonly Dictionary<long, Dictionary<int, BaseItem>> _seasons = new Dictionary<long, Dictionary<int, BaseItem>>();

            internal static Map Read()
            {
                var map = new Map();
                var root = ShowTopList.TopListsFolder;
                if (root == null || !Directory.Exists(root) || _libraryManager == null || _json == null) return map;
                // Every copy series in one query: looking each one up by its path took far longer.
                var copiesByPath = new Dictionary<string, BaseItem>(StringComparer.Ordinal);
                foreach (var s in _libraryManager.GetItemList(new InternalItemsQuery
                {
                    IncludeItemTypes = new[] { "Series" },
                    Recursive = true,
                    PathStartsWith = root
                }))
                    if (ShowTopList.IsCopy(s)) copiesByPath[s.Path.TrimEnd(Path.DirectorySeparatorChar)] = s;
                if (copiesByPath.Count == 0) return map;
                foreach (var dir in Directory.GetDirectories(root))
                {
                    if (!ShowTopList.IsShowFolder(dir)) continue;
                    foreach (var entry in ShowTopList.ReadManifest(dir, _json))
                    {
                        var original = ShowTopList.OriginalOf(entry, _libraryManager);
                        if (!(original is Series) || ShowTopList.IsCopy(original)
                            || !copiesByPath.TryGetValue(Path.Combine(dir, entry.Folder), out var copy)) continue;
                        map.CopyToOriginal[copy.InternalId] = original;
                        if (!map.OriginalToCopies.TryGetValue(original.InternalId, out var list))
                            map.OriginalToCopies[original.InternalId] = list = new List<BaseItem>();
                        list.Add(copy);
                    }
                }
                return map;
            }

            // Drops the episodes and seasons read for a show (its original and all its copies).
            internal void Forget(BaseItem copySeries)
            {
                if (!CopyToOriginal.TryGetValue(copySeries.InternalId, out var original)) return;
                foreach (var s in OriginalToCopies[original.InternalId].Concat(new[] { original }))
                {
                    _episodes.Remove(s.InternalId);
                    _seasons.Remove(s.InternalId);
                }
            }

            internal BaseItem? Episode(BaseItem series, int season, int number)
            {
                Load(series);
                return _episodes[series.InternalId].TryGetValue((season, number), out var e) ? e : null;
            }

            private void Load(BaseItem series)
            {
                if (_episodes.ContainsKey(series.InternalId)) return;
                var episodes = new Dictionary<(int, int), BaseItem>();
                var seasons = new Dictionary<int, BaseItem>();
                bool isCopy = ShowTopList.IsCopy(series);
                foreach (var item in ShowTopList.ItemsBelow(_libraryManager!, series))
                {
                    if (!item.IndexNumber.HasValue || ShowTopList.IsCopy(item) != isCopy) continue;
                    if (item is Episode && !item.IsVirtualItem)
                    {
                        var k = (item.ParentIndexNumber ?? 1, item.IndexNumber.Value);
                        if (!episodes.ContainsKey(k)) episodes[k] = item;
                    }
                    else if (item is Season && !seasons.ContainsKey(item.IndexNumber.Value)) seasons[item.IndexNumber.Value] = item;
                }
                _episodes[series.InternalId] = episodes;
                _seasons[series.InternalId] = seasons;
            }

            internal IEnumerable<BaseItem> Episodes(BaseItem series)
            {
                Load(series);
                return _episodes[series.InternalId].Values;
            }

            internal BaseItem? Season(BaseItem series, int number)
            {
                Load(series);
                return _seasons[series.InternalId].TryGetValue(number, out var x) ? x : null;
            }

            internal IEnumerable<BaseItem> Seasons(BaseItem series)
            {
                Load(series);
                return _seasons[series.InternalId].Values;
            }
        }

        // One item from an event (or a new copy episode): its original and the original's copies.
        // source: the item the user just changed, whose watched status wins; null = the newest wins.
        private static void SyncItem(User user, BaseItem item, Map map, bool dry, Counts counts, BaseItem? source)
        {
            var series = item as Series ?? (item as Season)?.Series ?? (item as Episode)?.Series;
            if (series == null) return;
            BaseItem? originalSeries = ShowTopList.IsCopy(series)
                ? (map.CopyToOriginal.TryGetValue(series.InternalId, out var o) ? o : null)
                : series;
            if (originalSeries == null || !map.OriginalToCopies.TryGetValue(originalSeries.InternalId, out var copySeries)) return;

            if (item is Series)
            {
                Sync(user, originalSeries, copySeries, playstate: false, dry, counts, source);
            }
            else if (item is Season && item.IndexNumber.HasValue)
            {
                var original = map.Season(originalSeries, item.IndexNumber.Value);
                if (original == null) return;
                Sync(user, original, copySeries.Select(c => map.Season(c, item.IndexNumber.Value)).Where(x => x != null).ToList()!, playstate: false, dry, counts, source);
            }
            else if (item is Episode && item.IndexNumber.HasValue)
            {
                int season = item.ParentIndexNumber ?? 1, number = item.IndexNumber.Value;
                var original = map.Episode(originalSeries, season, number);
                if (original == null) return;
                Sync(user, original, copySeries.Select(c => map.Episode(c, season, number)).Where(x => x != null).ToList()!, playstate: true, dry, counts, source);
            }
        }

        // A whole copy series (and so its original and the original's other copies). usersFor: the
        // users to compare an item and its copies for.
        private static void SyncSeries(BaseItem copySeries, Map map, bool dry, Counts counts, Func<BaseItem, List<BaseItem>, IEnumerable<User>> usersFor)
        {
            if (!map.CopyToOriginal.TryGetValue(copySeries.InternalId, out var originalSeries)) return;
            var copies = map.OriginalToCopies[originalSeries.InternalId];
            void Each(BaseItem original, List<BaseItem> others, bool playstate)
            {
                if (others.Count == 0) return;
                foreach (var user in usersFor(original, others)) Sync(user, original, others, playstate, dry, counts, null);
            }

            Each(originalSeries, copies, playstate: false);
            foreach (var season in map.Seasons(originalSeries))
                Each(season, copies.Select(c => map.Season(c, season.IndexNumber!.Value)).Where(x => x != null).ToList()!, playstate: false);
            foreach (var ep in map.Episodes(originalSeries))
                Each(ep, copies.Select(c => map.Episode(c, ep.ParentIndexNumber ?? 1, ep.IndexNumber!.Value)).Where(x => x != null).ToList()!, playstate: true);
        }

        // ── Carrying over ───────────────────────────────────────────────────────────────────

        // One original item and its copies (same series level, same numbers) for one user.
        // playstate: episodes only; a series' or season's watched status comes from its episodes.
        // source: the item a user just changed (an event); its watched status wins. Without one
        // (filling in, catching up after dry run) the newest wins (owner, 2026-12-15).
        private static void Sync(User user, BaseItem original, List<BaseItem> copies, bool playstate, bool dry, Counts counts, BaseItem? source)
        {
            var udm = _userDataManager!;
            var originalKey = original.GetUserDataKey(null);
            // Only copies with a key of their own: one that still shares the original's (setting
            // just switched on, ids not changed yet) must not lose a favorite that is the original's.
            // Two copies of one show in two lists can share a key (both "tmdb-series-…"): once is enough.
            var own = copies
                .Select(c => (Item: c, Key: c.GetUserDataKey(null)))
                .Where(c => !string.IsNullOrEmpty(c.Key) && !string.Equals(c.Key, originalKey, StringComparison.Ordinal))
                .GroupBy(c => c.Key, StringComparer.Ordinal).Select(g => g.First().Item)
                .ToList();
            if (own.Count == 0) return;

            // Dry run works on copies of the data, so nothing Emby holds is changed.
            UserItemData Read(BaseItem item)
            {
                var d = udm.GetUserData(user, item);
                return !dry ? d : new UserItemData
                {
                    Key = d.Key, Rating = d.Rating, PlaybackPositionTicks = d.PlaybackPositionTicks, PlayCount = d.PlayCount,
                    IsFavorite = d.IsFavorite, HideFromResume = d.HideFromResume, LastPlayedDate = d.LastPlayedDate, Played = d.Played,
                    AudioStreamIndex = d.AudioStreamIndex, SubtitleStreamIndex = d.SubtitleStreamIndex,
                    RatingLastModified = d.RatingLastModified, PlaystateLastModified = d.PlaystateLastModified
                };
            }
            var od = Read(original);
            var members = new List<(BaseItem Item, UserItemData Data, bool IsOriginal)> { (original, od, true) };
            members.AddRange(own.Select(c => (c, Read(c), false)));

            bool originalChanged = false;
            var changed = new HashSet<int>();

            // A favorite or rating on a copy belongs to the original.
            for (int i = 1; i < members.Count; i++)
            {
                var d = members[i].Data;
                if (!d.IsFavorite && !d.Rating.HasValue) continue;
                if (d.IsFavorite && !od.IsFavorite) { od.IsFavorite = true; originalChanged = true; }
                if (d.Rating.HasValue && od.Rating != d.Rating)
                {
                    od.Rating = d.Rating;
                    od.RatingLastModified = d.RatingLastModified ?? DateTimeOffset.UtcNow;
                    originalChanged = true;
                }
                d.IsFavorite = false;
                d.Rating = null;
                changed.Add(i);
                counts.Favorites++;
            }

            if (playstate)
            {
                // The item the user just changed wins. Otherwise the newest: PlaystateLastModified
                // (Emby sets it on every change, "mark unplayed" too), then LastPlayedDate, then
                // the original. A source sharing its key with another member is found by key.
                var sourceKey = source?.GetUserDataKey(null);
                var winner = source == null ? null : members.Where(m => m.Item.InternalId == source.InternalId
                        || (!string.IsNullOrEmpty(sourceKey) && string.Equals(m.Item.GetUserDataKey(null), sourceKey, StringComparison.Ordinal)))
                    .Select(m => m.Data).FirstOrDefault();
                winner ??= members
                    .OrderByDescending(m => m.Data.PlaystateLastModified ?? DateTimeOffset.MinValue)
                    .ThenByDescending(m => m.Data.LastPlayedDate ?? DateTimeOffset.MinValue)
                    .ThenByDescending(m => m.IsOriginal)
                    .First().Data;
                var w = (winner.Played, winner.PlayCount, winner.LastPlayedDate, winner.PlaybackPositionTicks, winner.PlaystateLastModified);
                for (int i = 0; i < members.Count; i++)
                {
                    var d = members[i].Data;
                    if (d.Played == w.Played && d.PlayCount == w.PlayCount && d.LastPlayedDate == w.LastPlayedDate
                        && d.PlaybackPositionTicks == w.PlaybackPositionTicks) continue;
                    d.Played = w.Played;
                    d.PlayCount = w.PlayCount;
                    d.LastPlayedDate = w.LastPlayedDate;
                    d.PlaybackPositionTicks = w.PlaybackPositionTicks;
                    d.PlaystateLastModified = w.PlaystateLastModified;
                    if (i == 0) originalChanged = true; else changed.Add(i);
                    counts.Playstate++;
                }
            }

            if (originalChanged) changed.Add(0);
            if (changed.Count == 0) return;
            foreach (var i in changed.OrderByDescending(i => i))
            {
                var (item, data, isOriginal) = members[i];
                var what = $"'{Describe(item)}' ({(isOriginal ? "original" : "top-list copy")}) for {user.Name}";
                if (dry) { _logger?.Debug($"[TopList] [Dry run] Would carry watched status / favorite over to {what}"); continue; }
                _writing = true;
                try { udm.SaveUserData(user, item, data, UserDataSaveReason.Import, CancellationToken.None); }
                finally { _writing = false; }
                _logger?.Debug($"[TopList] Watched status / favorite carried over to {what}");
            }
            counts.Users.Add(user.Name);
        }

        private static string Describe(BaseItem item) =>
            item is Episode ep ? $"{ep.SeriesName} S{ep.ParentIndexNumber ?? 1:00}E{ep.IndexNumber ?? 0:00}"
            : item is Season s ? $"{s.SeriesName} season {s.IndexNumber}"
            : item.Name ?? "";

        private sealed class Counts
        {
            public int Playstate, Favorites;
            public readonly HashSet<string> Users = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

            // One line per kind. Watched status carried over as users watch (an event) is routine:
            // debug. Filling in during a run or for new copies, and moved favorites: info.
            public void Log(bool dry, string? list, bool routine = false)
            {
                var where = list == null ? "" : $"Top-list '{list}': ";
                var users = Users.Count == 0 ? "" : $" ({string.Join(", ", Users.OrderBy(u => u, StringComparer.OrdinalIgnoreCase))})";
                var would = dry ? "[Dry run] " : "";
                if (Playstate > 0)
                {
                    var line = dry
                        ? $"[TopList] {would}{where}watched status of {RunLog.Plural(Playstate, "episode")} would be carried over between show copies and originals{users}"
                        : $"[TopList] {where}watched status of {RunLog.Plural(Playstate, "episode")} carried over between show copies and originals{users}";
                    if (routine && !dry) _logger?.Debug(line); else _logger?.Info(line);
                }
                if (Favorites > 0)
                    _logger?.Info(dry
                        ? $"[TopList] {would}{where}{RunLog.Plural(Favorites, "favorite or rating", "favorites or ratings")} on show copies would be moved to the original{users}"
                        : $"[TopList] {where}{RunLog.Plural(Favorites, "favorite or rating", "favorites or ratings")} on show copies moved to the original{users}");
            }
        }
    }
}

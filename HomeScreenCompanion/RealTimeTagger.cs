using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Entities.Movies;
using MediaBrowser.Controller.Entities.TV;
using MediaBrowser.Controller.Library;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace HomeScreenCompanion
{
    /// <summary>
    /// Writes the real-time tags (ServerEntryPoint, "Real-time tagging") in the background instead
    /// of inside Emby's ItemAdded / ItemUpdated event. Emby raises those events synchronously
    /// during a library scan and waits for every handler, so a save there held the scan up
    /// (issue #52: a library of ~1.7 million items scanned every 20-30 seconds).
    ///
    /// The event only notes the title (Queue). A little later the queue reads every title again
    /// and saves it only when a tag from the cache is still missing, so a save never puts back an
    /// object that was read before another change. It waits while a sync runs (the sync sets the
    /// same tags from objects it read at its start, and would undo a save made in between), and
    /// its saves are paced by Gentle mode.
    ///
    /// Guard: a title that keeps losing a tag (something else removes it again, e.g. a metadata
    /// refresh that replaces the tags) gets it back at most <see cref="MaxWrites"/> times in
    /// <see cref="Window"/>; then a warning is logged once and the title is left to the next sync.
    /// The count starts over at every full sync (ForgetHistory).
    /// </summary>
    internal static class RealTimeTagger
    {
        private static ILibraryManager? _libraryManager;
        private static PluginLogger? _logger;

        // From the first queued title, never pushed back by later ones: Autoscan raises events all
        // the time and would otherwise keep the queue from ever being written.
        private static readonly TimeSpan FirstDelay = TimeSpan.FromSeconds(5);
        private static readonly TimeSpan BusyDelay = TimeSpan.FromSeconds(30);
        internal static readonly TimeSpan Window = TimeSpan.FromHours(6);
        internal const int MaxWrites = 3;   // the first tag + put back twice

        private static readonly object _lock = new object();
        private static readonly HashSet<long> _pending = new HashSet<long>();
        // "<InternalId>|<tag>" → when real-time saved that tag on that title (within Window).
        private static readonly Dictionary<string, List<DateTime>> _writes = new Dictionary<string, List<DateTime>>(StringComparer.Ordinal);
        private static readonly HashSet<string> _warned = new HashSet<string>(StringComparer.Ordinal);
        private static Timer? _timer;
        private static bool _armed;
        private static int _running;

        internal static void Initialize(ILibraryManager libraryManager, PluginLogger logger)
        {
            _libraryManager = libraryManager;
            _logger = logger;
        }

        internal static bool Enabled => Plugin.Instance?.Configuration?.RealTimeTaggingEnabled != false;

        /// <summary>A title that lacks a tag from the cache (checked by the caller).</summary>
        internal static void Queue(long internalId)
        {
            lock (_lock)
            {
                _pending.Add(internalId);
                if (!_armed) Arm(FirstDelay);
            }
        }

        /// <summary>Full sync start: every title may be put back again (the guard starts over).</summary>
        internal static void ForgetHistory()
        {
            lock (_lock) { _writes.Clear(); _warned.Clear(); }
        }

        // Caller holds _lock.
        private static void Arm(TimeSpan delay)
        {
            _armed = true;
            if (_timer == null) _timer = new Timer(_ => Flush(), null, delay, Timeout.InfiniteTimeSpan);
            else _timer.Change(delay, Timeout.InfiniteTimeSpan);
        }

        private static void Flush()
        {
            lock (_lock) _armed = false;
            if (_libraryManager == null) return;
            // A sync running: it sets the tags itself. Look again after it.
            if (RunGate.Busy || Interlocked.CompareExchange(ref _running, 1, 0) != 0)
            {
                lock (_lock) if (_pending.Count > 0 && !_armed) Arm(BusyDelay);
                return;
            }
            Task.Run(async () =>
            {
                try
                {
                    Prune();
                    while (true)
                    {
                        long[] ids;
                        lock (_lock) { ids = _pending.ToArray(); _pending.Clear(); }
                        if (ids.Length == 0) break;
                        for (int i = 0; i < ids.Length; i++)
                        {
                            // Switched off, or dry run switched on, after the titles were queued: they
                            // are left to the next sync (the event logs "would be tagged" in dry run).
                            if (!Enabled || DryRun.On) return;
                            if (RunGate.Busy)
                            {
                                lock (_lock)
                                {
                                    for (int j = i; j < ids.Length; j++) _pending.Add(ids[j]);
                                    if (!_armed) Arm(BusyDelay);
                                }
                                return;
                            }
                            int writes = 0;
                            try { writes = TagOne(ids[i]); }
                            catch (Exception ex) { _logger?.Warn($"[Real-Time] Title {ids[i]} could not be tagged: {ex.Message}"); }
                            if (writes > 0) await GentleMode.WroteAsync(CancellationToken.None, writes).ConfigureAwait(false);
                        }
                    }
                }
                catch (Exception ex) { _logger?.Warn($"[Real-Time] Tagging new titles failed: {ex.Message}"); }
                finally
                {
                    Interlocked.Exchange(ref _running, 0);
                    lock (_lock) if (_pending.Count > 0 && !_armed) Arm(FirstDelay);
                }
            });
        }

        // Reads the title again and saves the tags from the cache it still lacks. 1 when it saved.
        private static int TagOne(long internalId)
        {
            var item = _libraryManager!.GetItemById(internalId);
            if (item == null || item.IsVirtualItem || !(item is Movie || item is Series)) return 0;
            var ids = item.ProviderIds;
            if (ids == null || ids.Count == 0) return 0;

            var missing = TagCacheManager.Instance.GetTagsForIds(ids)
                .Where(t => !item.Tags.Contains(t, StringComparer.OrdinalIgnoreCase)).ToList();
            if (missing.Count == 0) return 0;

            var add = new List<string>();
            var now = DateTime.UtcNow;
            lock (_lock)
            {
                foreach (var tag in missing)
                {
                    var key = internalId + "|" + tag.ToLowerInvariant();
                    if (!_writes.TryGetValue(key, out var times)) _writes[key] = times = new List<DateTime>();
                    times.RemoveAll(t => now - t > Window);
                    if (times.Count >= MaxWrites)
                    {
                        if (_warned.Add(key))
                            _logger?.Warn($"[Real-Time] '{item.Name}' lost the tag '{tag}' again after it was put back {MaxWrites - 1} times in {Window.TotalHours:0} hours. "
                                + "Something else removes it, for example a metadata refresh that replaces the tags (NFO files, \"Replace all metadata\") or another plugin or script that sets tags. "
                                + "Real-time tagging leaves this title alone for now; the next sync sets the tag again.");
                        continue;
                    }
                    _warned.Remove(key);
                    times.Add(now);
                    add.Add(tag);
                }
            }
            if (add.Count == 0) return 0;

            foreach (var tag in add) item.AddTag(tag);
            GentleMode.Timed("tag save", () => _libraryManager.UpdateItem(item, item.Parent, ItemUpdateType.MetadataEdit, null));
            foreach (var tag in add) _logger?.Info($"[Real-Time] Automatically tagged '{item.Name}' with '{tag}'");
            return 1;
        }

        // Titles whose real-time saves are all older than Window.
        private static void Prune()
        {
            var now = DateTime.UtcNow;
            lock (_lock)
            {
                foreach (var key in _writes.Where(kv => kv.Value.All(t => now - t > Window)).Select(kv => kv.Key).ToList())
                {
                    _writes.Remove(key);
                    _warned.Remove(key);
                }
            }
        }
    }
}

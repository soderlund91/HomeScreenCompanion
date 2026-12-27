using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Library;
using MediaBrowser.Controller.Providers;
using MediaBrowser.Model.Entities;
using MediaBrowser.Model.IO;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;

namespace HomeScreenCompanion
{
    /// <summary>
    /// Movie top-list copies (.strm in &lt;plugin data&gt;/toplists/&lt;list&gt;/&lt;film&gt;/, see TopListFiles) are made like ranked copies:
    /// their library reads the nfo only (no online metadata or images), and each copy takes its
    /// film's text, runtime, media streams and cast (in steps while someone is watching) and is
    /// merged with it as a version (not with "Merge top-list movies" off, <see cref="Merge"/>). A copy
    /// is only probed when its film has no media info itself.
    /// Every write is timed for gentle mode and the run summary ("top-list …").
    ///
    /// A sync that rewrites a list's folder owns it (<see cref="Begin"/>/<see cref="End"/>) and
    /// prepares its copies itself, after one explicit refresh of the library; the real-time
    /// handler (ServerEntryPoint) leaves copies in an owned folder alone and prepares the others
    /// (a list made or saved on the Top-Lists page) one at a time (<see cref="Gate"/>).
    /// </summary>
    internal static class TopListCopies
    {
        private static readonly object Sync = new object();
        private static readonly Dictionary<string, int> Busy = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);

        /// <summary>One copy prepared at a time by the real-time handler (each may pause for gentle mode).</summary>
        internal static readonly SemaphoreSlim Gate = new SemaphoreSlim(1, 1);

        // "Merge top-list movies" (Settings > Advanced Settings, on by default). A run uses the value
        // from when it started, as with BestCopy.Enabled.
        private static volatile bool _runMerge = true;
        internal static bool Merge => RunGate.Busy ? _runMerge : MergeSetting;
        private static bool MergeSetting => Plugin.Instance?.Configuration?.MergeTopListMovies != false;

        /// <summary>A run starts (RunGate).</summary>
        internal static void RunStarted() => _runMerge = MergeSetting;

        /// <summary>The copy is a version of another item (its film, or a copy on another list).</summary>
        internal static bool IsLinked(BaseItem copy) =>
            copy is Video v && v.GetAlternateVersionIds().Any(id => id != copy.InternalId);

        /// <summary>
        /// "Merge top-list movies" off: a copy that is a version of something is given a version key of
        /// its own (like Emby's own merge key, a new id + "_", which Emby never replaces when it reads
        /// the file again). Only the copy is changed: Emby's own split takes every version of the film
        /// apart, a user's 4K and 1080p too. True when it was unlinked.
        /// </summary>
        internal static bool Unlink(BaseItem copy, ILibraryManager libraryManager)
        {
            if (!IsLinked(copy)) return false;
            copy.PresentationUniqueKey = Guid.NewGuid().ToString("N") + "_";
            GentleMode.Timed("top-list unlink", () => libraryManager.UpdateItem(copy, copy.Parent, ItemUpdateType.MetadataEdit, null));
            return true;
        }

        private static string Key(string folderPath) => folderPath.TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar;

        internal static void Begin(string folderPath)
        {
            lock (Sync) { Busy.TryGetValue(Key(folderPath), out var n); Busy[Key(folderPath)] = n + 1; }
        }

        internal static void End(string folderPath)
        {
            string[] changed;
            lock (Sync)
            {
                var key = Key(folderPath);
                if (!Busy.TryGetValue(key, out var n)) return;
                if (n > 1) { Busy[key] = n - 1; return; }
                Busy.Remove(key);
                changed = ChangedWhileBusy.Where(p => p.StartsWith(key, StringComparison.OrdinalIgnoreCase)).ToArray();
                ChangedWhileBusy.ExceptWith(changed);
            }
            if (changed.Length > 0) Released?.Invoke(changed);
        }

        // Copies saved while a sync worked on their folder (by path): most by the sync itself, but a probe
        // may have finished after the sync was done with the copy. Checked once the folder is let go.
        private static readonly HashSet<string> ChangedWhileBusy = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        /// <summary>A sync let go of a folder: the copies in it that were saved meanwhile (paths).</summary>
        internal static event Action<string[]>? Released;

        // The rank each copy was last given (by path), for the real-time handler: another plugin
        // that probes new .strm items (StrmCompanion) can save a copy it read before the sync set
        // the rank, which puts the title back as its SortName. Lost on restart; the next sync sets
        // every rank again.
        private static readonly Dictionary<string, string> Ranks = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        internal static string? RankOf(string? path)
        {
            if (string.IsNullOrEmpty(path)) return null;
            lock (Sync) return Ranks.TryGetValue(path!, out var r) ? r : null;
        }

        // The copies that were given a cast (by path), for the real-time handler: when Emby probes a
        // copy whose film has no media info, or another plugin saves it, its cast is read from the nfo
        // again, which has none. Lost on restart, as the ranks.
        private static readonly HashSet<string> WithCast = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        /// <summary>The copy was given a cast and has none any more.</summary>
        internal static bool LostCast(BaseItem copy, ILibraryManager libraryManager)
        {
            lock (Sync) if (!WithCast.Contains(copy.Path ?? "")) return false;
            try { return (libraryManager.GetItemPeople(copy)?.Count ?? 0) == 0; }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return false; }
        }

        /// <summary>The path is in a folder a sync is working on (remembered for <see cref="Released"/>).</summary>
        internal static bool IsBusy(string? path)
        {
            if (string.IsNullOrEmpty(path)) return false;
            lock (Sync)
            {
                if (!Busy.Keys.Any(k => path!.StartsWith(k, StringComparison.OrdinalIgnoreCase))) return false;
                ChangedWhileBusy.Add(path!);
                return true;
            }
        }

        private static readonly ImageType[] FilmImageTypes = { ImageType.Backdrop, ImageType.Logo };

        /// <summary>
        /// Brings one copy in line with its film. rank: its SortName (null: the rank a sync last gave
        /// it this session, else left as it is); imagesRedrawn:
        /// its badged images were written again (their date must change, or Emby serves the old ones);
        /// mergeWith: the film version it is merged with (default the film); probe: Emby may probe it when
        /// its film has no media info (not when a probe is what it is being repaired after). Returns how
        /// many writes it made (for GentleMode); 0 when the copy was already right (reads only).
        /// </summary>
        internal static int Prepare(BaseItem copy, BaseItem film, BaseItem? mergeWith, string? rank, bool imagesRedrawn,
            ILibraryManager libraryManager, IProviderManager providerManager, IFileSystem fileSystem,
            Action<string> warn, Action<string>? debug, CancellationToken cancellationToken, bool probe = true)
        {
            int writes = 0;
            bool changed = false;
            var folder = Path.GetDirectoryName(copy.Path) ?? "";
            if (rank != null) lock (Sync) Ranks[copy.Path ?? ""] = rank;
            else rank = RankOf(copy.Path);
            if (rank != null && !string.Equals(copy.SortName, rank, StringComparison.Ordinal))
            {
                copy.SortName = rank;
                changed = true;
            }
            // Poster and thumb: the list's badged images next to the .strm.
            if ((imagesRedrawn || !HomeScreenCompanionService.RankedImagesApplied(copy, folder))
                && HomeScreenCompanionService.ApplyRankedImages(copy, folder)) changed = true;
            // Backdrop and logo: the film's own, when the copy has none (its library fetches none).
            if (AddFilmImages(copy, film)) changed = true;
            // Text, runtime and video info: the film's (the library reads only the nfo, and Emby
            // never probes a .strm during a scan; a copy without a runtime is marked played when
            // stopped instead of getting a resume point).
            changed |= ShowTopList.SyncMetadata(copy, film, isSeries: true);
            changed |= ShowTopList.SyncVideoInfo(copy, film);
            if (changed)
            {
                try { GentleMode.Timed("top-list copy save", () => libraryManager.UpdateItem(copy, copy.Parent, ItemUpdateType.MetadataEdit, null)); writes++; }
                catch (Exception ex) { warn($"Top-list copy '{copy.Name}' could not be updated: {ex.Message}"); }
            }
            bool lostStreams = false;
            try
            {
                if (GentleMode.TimedIfWrote("top-list media streams", () => ShowTopList.CopyMediaStreams(copy, film, out lostStreams))) writes++;
            }
            catch (Exception ex) { warn($"Top-list copy '{copy.Name}': media info could not be copied: {ex.Message}"); }
            try
            {
                if (RankedCollections.CopyPeople(copy, film, libraryManager, cancellationToken, "top-list cast", debug)) writes++;
                if ((libraryManager.GetItemPeople(copy)?.Count ?? 0) > 0) lock (Sync) WithCast.Add(copy.Path ?? "");
            }
            catch (OperationCanceledException) { throw; }
            catch (Exception ex) { debug?.Invoke($"  Top-list copy '{copy.Name}': cast could not be copied: {ex.Message}"); }

            // Merged once as a version of the film (one entry in search, shared watched state). A copy
            // still merged with another film (the one it was merged with before "Prioritize high
            // quality" chose another copy) leaves it first: Emby's merge would join the two films.
            var target = mergeWith ?? film;
            if (!Merge)
            {
                try { if (Unlink(copy, libraryManager)) writes++; }
                catch (Exception ex) { warn($"Top-list copy '{copy.Name}' could not be unlinked from its film: {ex.Message}"); }
            }
            else try
            {
                bool detached = BestCopy.DetachFromOtherFilm(copy, target, libraryManager);
                if (detached) writes++;
                if (copy.Id != target.Id && (detached || !IsMerged(copy, target)))
                {
                    GentleMode.Timed("top-list merge", () => libraryManager.MergeItems(new[] { target, copy }));
                    writes += 2;
                }
            }
            catch (Exception ex) { warn($"Top-list copy '{copy.Name}' could not be merged with '{target.Name}': {ex.Message}"); }

            // Its film has no media info to copy (never probed): Emby probes the copy, at low priority. Also
            // when the copy lost its own to a downloaded subtitle.
            if (probe && ((copy.RunTimeTicks ?? 0) <= 0 || lostStreams) && MergeTopListVersionsTask.QueueStrmProbe(providerManager, fileSystem, copy, lostStreams: true)) writes++;
            return writes;
        }

        internal static bool IsMerged(BaseItem copy, BaseItem film) =>
            (film is Video fv && fv.GetAlternateVersionIds().Contains(copy.InternalId))
            || (copy is Video cv && cv.GetAlternateVersionIds().Contains(film.InternalId));

        private static bool AddFilmImages(BaseItem copy, BaseItem film)
        {
            var copyImages = (copy.ImageInfos ?? Array.Empty<ItemImageInfo>()).ToList();
            bool changed = false;
            foreach (var type in FilmImageTypes)
            {
                if (copyImages.Any(i => i.Type == type)) continue;
                var theirs = (film.ImageInfos ?? Array.Empty<ItemImageInfo>()).Where(i => i.Type == type).ToList();
                if (theirs.Count == 0) continue;
                copyImages.AddRange(theirs.Select(f => new ItemImageInfo { Path = f.Path, Type = f.Type, DateModified = f.DateModified, Width = f.Width, Height = f.Height }));
                changed = true;
            }
            if (changed) copy.ImageInfos = copyImages.ToArray();
            return changed;
        }

        /// <summary>The film a copy's .strm points at (its first line), when it is in the library.</summary>
        internal static BaseItem? FilmOf(BaseItem copy, ILibraryManager libraryManager)
        {
            try
            {
                if (string.IsNullOrEmpty(copy.Path) || !File.Exists(copy.Path)) return null;
                var target = File.ReadAllText(copy.Path).Trim();
                return target.Length == 0 ? null : libraryManager.FindByPath(target, false);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return null; }
        }
    }
}

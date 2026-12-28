using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Library;
using MediaBrowser.Model.Entities;
using MediaBrowser.Model.Serialization;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace HomeScreenCompanion
{
    /// <summary>
    /// The quality, HDR, video and audio of films Emby has not read, for a top-list copy's version name
    /// (<see cref="TopListVersionName"/>). Emby reads an .mkv when it is added, but a .strm only when it is
    /// played, so for a library of .strm files the variables would stay empty (owner 2026-12-28: both kinds
    /// have to work the same).
    ///
    /// The file is read the way Emby does it when it is played, in memory: nothing is saved on the film.
    /// Only the films of a top-list, only when the template has a variable that is not known yet, and once:
    /// what was found is kept in toplist_files.json until the file changes. A file that could not be read
    /// is tried again after <see cref="RetryAfter"/>. A name already given stays meanwhile (CouldBe).
    /// </summary>
    internal static class FilmFileInfo
    {
        private static readonly TimeSpan PerFile = TimeSpan.FromSeconds(20);
        // A whole list: servers that do not answer must not hold up a sync, or the page's Save.
        private static readonly TimeSpan PerListInRun = TimeSpan.FromMinutes(3);
        private static readonly TimeSpan PerListOnPage = TimeSpan.FromSeconds(40);
        // This many without one that could be read: the server they are on is down, the rest waits for the next sync.
        private const int GiveUpAfter = 12;
        // Less than a day, so the nightly sync tries again.
        private static readonly TimeSpan RetryAfter = TimeSpan.FromHours(20);
        private static readonly TimeSpan DropAfter = TimeSpan.FromDays(60);

        internal sealed class Entry
        {
            public string File { get; set; } = "";       // what was read (a hash: a .strm's address can hold a password)
            public bool Read { get; set; }
            public string Quality { get; set; } = "";
            public string Hdr { get; set; } = "";
            public string Video { get; set; } = "";
            public string Audio { get; set; } = "";
            public DateTime TriedUtc { get; set; }
            public DateTime UsedUtc { get; set; }
        }

        public sealed class CacheFile
        {
            public Dictionary<string, Entry> Films { get; set; } = new Dictionary<string, Entry>();
        }

        private static readonly object _lock = new object();
        private static Dictionary<string, Entry>? _films;     // by the film's path; under _lock
        private static bool _dirty;
        private static ILibraryManager? _libraryManager;
        private static IMediaSourceManager? _mediaSourceManager;
        private static IJsonSerializer? _json;

        internal static void Initialize(ILibraryManager libraryManager, IMediaSourceManager mediaSourceManager, IJsonSerializer json)
        {
            _libraryManager = libraryManager;
            _mediaSourceManager = mediaSourceManager;
            _json = json;
        }

        private static string FilePath => Path.Combine(Plugin.Instance!.DataFolderPath, "toplist_files.json");

        private static Dictionary<string, Entry> Films
        {
            get
            {
                if (_films != null) return _films;
                _films = new Dictionary<string, Entry>(StringComparer.Ordinal);
                try
                {
                    if (File.Exists(FilePath) && _json?.DeserializeFromFile<CacheFile>(FilePath)?.Films is Dictionary<string, Entry> saved)
                        foreach (var kv in saved) if (kv.Value != null) _films[kv.Key] = kv.Value;
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                return _films;
            }
        }

        // Which file it is: the address in a .strm, else the file's own time and size.
        private static string Stamp(BaseItem film)
        {
            try
            {
                var file = new FileInfo(film.Path);
                if (!file.Exists) return "";
                var what = film.Path.EndsWith(".strm", StringComparison.OrdinalIgnoreCase)
                    ? File.ReadAllText(film.Path).Trim() : file.LastWriteTimeUtc.Ticks + "|" + file.Length;
                using var sha = SHA256.Create();
                return Convert.ToBase64String(sha.ComputeHash(Encoding.UTF8.GetBytes(what)), 0, 12);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return ""; }
        }

        /// <summary>What was found in a film's file earlier; false when nothing is known.</summary>
        internal static bool Fill(BaseItem film, TopListVersionName.Values values)
        {
            Entry? found;
            lock (_lock) if (!Films.TryGetValue(film.Path ?? "", out found) || !found.Read) return false;
            if (found.File != Stamp(film)) return false;
            values.Quality = found.Quality;
            values.Hdr = found.Hdr;
            values.Video = found.Video;
            values.Audio = found.Audio;
            values.FileRead = true;
            return true;
        }

        /// <summary>
        /// Reads the files of the films whose name needs it (see the class). Never fails: what could not be
        /// read is left out of the name.
        /// </summary>
        internal static void Read(IEnumerable<BaseItem> films, string template, Action<string>? log, CancellationToken cancellationToken)
        {
            if (_mediaSourceManager == null || _libraryManager == null) return;
            var now = DateTime.UtcNow;
            var toRead = new List<(BaseItem Film, string Stamp)>();
            foreach (var film in films)
            {
                if (string.IsNullOrEmpty(film.Path) || !TopListVersionName.NeedsFile(film, template)) continue;
                var stamp = Stamp(film);
                if (stamp.Length == 0) continue;
                lock (_lock)
                {
                    if (Films.TryGetValue(film.Path, out var known) && known.File == stamp)
                    {
                        if (now - known.UsedUtc > TimeSpan.FromDays(7)) { known.UsedUtc = now; _dirty = true; }
                        if (known.Read || now - known.TriedUtc < RetryAfter) continue;
                    }
                }
                toRead.Add((film, stamp));
            }
            if (toRead.Count > 0) ReadAll(toRead, log, cancellationToken);
            Save();
        }

        private static void ReadAll(List<(BaseItem Film, string Stamp)> toRead, Action<string>? log, CancellationToken cancellationToken)
        {
            var clock = Stopwatch.StartNew();
            int read = 0, failed = 0, next = -1;
            using var all = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            all.CancelAfter(RunGate.Busy ? PerListInRun : PerListOnPage);

            async Task Worker()
            {
                while (!all.IsCancellationRequested)
                {
                    if (Volatile.Read(ref read) == 0 && Volatile.Read(ref failed) >= GiveUpAfter) return;
                    int at = Interlocked.Increment(ref next);
                    if (at >= toRead.Count) return;
                    var (film, stamp) = toRead[at];
                    TopListVersionName.Values? values = null;
                    try { values = await ReadOne(film, all.Token).ConfigureAwait(false); }
                    catch (Exception ex)
                    {
                        // Out of time or stopped: not this file's fault, so the next sync takes it.
                        if (all.IsCancellationRequested) return;
                        PluginLog.Swallowed(ex);
                    }
                    if (values != null) Interlocked.Increment(ref read); else Interlocked.Increment(ref failed);
                    lock (_lock)
                    {
                        Films[film.Path] = new Entry
                        {
                            File = stamp, Read = values != null, TriedUtc = DateTime.UtcNow, UsedUtc = DateTime.UtcNow,
                            Quality = values?.Quality ?? "", Hdr = values?.Hdr ?? "", Video = values?.Video ?? "", Audio = values?.Audio ?? ""
                        };
                        _dirty = true;
                    }
                }
            }

            // Few at a time, fewer while someone is watching: they come from the same disk or address.
            int parallel = Math.Min(GentleMode.Streaming ? 2 : 4, toRead.Count);
            Task.WhenAll(Enumerable.Range(0, parallel).Select(_ => Task.Run(Worker))).GetAwaiter().GetResult();
            Save();
            cancellationToken.ThrowIfCancellationRequested();

            int left = toRead.Count - read - failed;
            log?.Invoke($"read the files of {read} movie(s) for their version name ({clock.Elapsed.TotalSeconds:0.0} s)"
                + (failed > 0 ? $", {failed} could not be read and are tried again tomorrow" : "")
                + (left > 0 ? $", {left} left for the next sync" : ""));
        }

        // As Emby does before playback (MediaSourceManager.GetPlayackMediaSources): the film's own file, or
        // what its .strm points to.
        private static async Task<TopListVersionName.Values?> ReadOne(BaseItem film, CancellationToken cancellationToken)
        {
            using var one = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            one.CancelAfter(PerFile);
            var folders = _libraryManager!.GetCollectionFolders(film, one.Token).ToArray<BaseItem>();
            var source = _mediaSourceManager!.GetStaticMediaSources(film, false, false, false, false, folders,
                _libraryManager.GetLibraryOptions(film, folders, one.Token), null, null, one.Token).FirstOrDefault();
            if (source == null || !source.SupportsTranscoding) return null;
            var probe = _mediaSourceManager.AddMediaInfoWithProbe(source, false, false, one.Token);
            // Emby does not always stop at once when asked to.
            if (await Task.WhenAny(probe, Task.Delay(PerFile + TimeSpan.FromSeconds(2), cancellationToken)).ConfigureAwait(false) != probe)
            {
                _ = probe.ContinueWith(t => t.Exception, TaskScheduler.Default);
                cancellationToken.ThrowIfCancellationRequested();
                return null;
            }
            await probe.ConfigureAwait(false);
            var values = TopListVersionName.FromStreams(source.MediaStreams);
            return values.FileRead ? values : null;
        }

        private static void Save()
        {
            lock (_lock)
            {
                if (!_dirty || _json == null) return;
                try
                {
                    var old = DateTime.UtcNow - DropAfter;
                    foreach (var path in Films.Where(f => f.Value.UsedUtc < old).Select(f => f.Key).ToList()) Films.Remove(path);
                    var temp = FilePath + ".tmp";
                    _json.SerializeToFile(new CacheFile { Films = Films }, temp);
                    if (File.Exists(FilePath)) File.Delete(FilePath);
                    File.Move(temp, FilePath);
                    _dirty = false;
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
        }
    }
}

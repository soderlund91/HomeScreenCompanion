using MediaBrowser.Common.Net;
using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Entities.Movies;
using MediaBrowser.Controller.Entities.TV;
using MediaBrowser.Model.Entities;
using MediaBrowser.Model.Serialization;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace HomeScreenCompanion
{
    /// <summary>
    /// The filter rules TMDb Rating and TMDb Votes (owner 2026-12-14): TMDb's own vote_average and
    /// vote_count, read from TMDb (Emby has no TMDb rating of its own: Community Rating is whatever the
    /// library's metadata provider gave). Movies by their TMDb id, shows by theirs; a season or an
    /// episode has its show's. A title with no votes on TMDb has no rating (it matches no TMDb Rating
    /// rule, not even a "not" one); its vote count is 0.
    ///
    /// Only read when a source has one of the rules, and only for the titles the rule is checked on
    /// (the other rules of a group are checked first, see CheapFirst). Kept in tmdb_ratings.json and
    /// read again after 7 days. One per run (HomeScreenCompanionTask._tmdb): made when the run starts,
    /// saved and dropped in ReleaseRunState. A rating that cannot be read (no key, TMDb unreachable,
    /// key refused) while a rule needs it makes the source fail (Failure): it is left as it is, like a
    /// list that could not be read (rule 5). A title TMDb does not know (404) just has no rating.
    /// </summary>
    internal sealed class TmdbRatings
    {
        internal const string RatingProp = "TmdbRating";
        internal const string VotesProp = "TmdbVotes";
        private static readonly TimeSpan FreshFor = TimeSpan.FromDays(7);
        private static readonly TimeSpan DropAfter = TimeSpan.FromDays(60);
        private const int MaxParallel = 12;

        internal sealed class Entry
        {
            public double Rating { get; set; }
            public int Votes { get; set; }
            public bool Unknown { get; set; }        // TMDb does not have the title (404)
            public DateTime FetchedUtc { get; set; }
        }

        public sealed class CacheFile
        {
            public Dictionary<string, Entry> Titles { get; set; } = new Dictionary<string, Entry>();
        }

        private sealed class TmdbVotesDto
        {
            public double? vote_average { get; set; }
            public int? vote_count { get; set; }
        }

        private readonly string _key;
        private readonly IHttpClient _http;
        private readonly IJsonSerializer _json;
        private ConcurrentDictionary<string, Entry>? _titles;
        private readonly ConcurrentDictionary<long, string?> _keyOf = new ConcurrentDictionary<long, string?>();
        private readonly ConcurrentDictionary<string, byte> _triedThisRun = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        private bool _dirty;
        private string? _down;                       // why TMDb cannot be read this run (no further tries)
        private HashSet<string>? _probe;             // Probe: the titles whose rating a filter asked for

        internal TmdbRatings(string? key, IHttpClient http, IJsonSerializer json)
        {
            _key = (key ?? "").Trim();
            _http = http;
            _json = json;
        }

        /// <summary>Why the current source's rule could not be answered (null when it could).</summary>
        internal string? Failure { get; private set; }

        internal int Fetched { get; private set; }

        internal void BeginSource() => Failure = null;

        private static string FilePath => Path.Combine(Plugin.Instance!.DataFolderPath, "tmdb_ratings.json");

        internal static bool IsRule(string criterion)
        {
            var c = criterion.TrimStart('!');
            return c.StartsWith(RatingProp + ":", StringComparison.Ordinal) || c.StartsWith(VotesProp + ":", StringComparison.Ordinal);
        }

        internal static bool Uses(TagConfig t) =>
            (t.MediaInfoFilters?.Any(f => f?.Criteria?.Any(IsRule) == true) == true)
            || (t.MediaInfoConditions?.Any(IsRule) == true);

        /// <summary>The TMDb title an item's rating comes from: "movie/{id}" or "tv/{id}" (a season's and an
        /// episode's show), null when it has none.</summary>
        internal string? KeyOf(BaseItem item) => _keyOf.GetOrAdd(item.InternalId, _ =>
        {
            try
            {
                switch (item)
                {
                    case Movie m: return Make("movie", m.GetProviderId("Tmdb"));
                    case Series s: return Make("tv", s.GetProviderId("Tmdb"));
                    case Season se: return se.Series is Series ss ? Make("tv", ss.GetProviderId("Tmdb")) : null;
                    case Episode e: return e.Series is Series es ? Make("tv", es.GetProviderId("Tmdb")) : null;
                    default: return null;
                }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return null; }
        });

        private static string? Make(string kind, string? id)
        {
            id = (id ?? "").Trim();
            return id.Length > 0 && id.All(char.IsDigit) ? kind + "/" + id : null;
        }

        private ConcurrentDictionary<string, Entry> Titles
        {
            get
            {
                if (_titles != null) return _titles;
                var loaded = new ConcurrentDictionary<string, Entry>(StringComparer.Ordinal);
                try
                {
                    if (File.Exists(FilePath) && _json.DeserializeFromFile<CacheFile>(FilePath)?.Titles is Dictionary<string, Entry> d)
                        foreach (var kv in d) if (kv.Value != null) loaded[kv.Key] = kv.Value;
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                return _titles = loaded;
            }
        }

        private bool Fresh(Entry e) => DateTime.UtcNow - e.FetchedUtc < FreshFor;

        // Read now, or not again this run (a failed read is tried once per run; an old value stands in).
        private bool NeedsRead(string key) =>
            !_triedThisRun.ContainsKey(key) && !(Titles.TryGetValue(key, out var e) && Fresh(e));

        /// <summary>The value a rule compares: the TMDb rating (null without votes) or the vote count.
        /// Null when it is not known: then the rule does not match (not a "not" rule either).</summary>
        internal double? Value(BaseItem item, bool votes)
        {
            var key = KeyOf(item);
            if (key == null) return null;
            if (NeedsRead(key))
            {
                if (_probe != null) { lock (_probe) _probe.Add(key); return null; }
                ReadNow(new[] { key });
            }
            if (!Titles.TryGetValue(key, out var e))
            {
                // Not read (TMDb could not be reached, or no key): the rule cannot be answered.
                Failure ??= _down ?? "TMDb could not be read";
                return null;
            }
            if (e.Unknown) return null;
            if (votes) return e.Votes;
            return e.Votes > 0 ? Math.Round(e.Rating, 3) : (double?)null;
        }

        /// <summary>Reads, several at a time, the ratings a filter will ask for: the filter runs once over the
        /// items with the rule answering "no" (Probe), which gives exactly the titles that reach a TMDb rule
        /// (everything checked before it gives the same answer both times).</summary>
        internal async Task PrefetchAsync(IEnumerable<BaseItem> items, Func<BaseItem, bool> matches, CancellationToken cancellationToken)
        {
            var list = items as IList<BaseItem> ?? items.ToList();
            if (!list.Any(i => KeyOf(i) is string k && NeedsRead(k))) return;
            var wanted = new HashSet<string>(StringComparer.Ordinal);
            _probe = wanted;
            try
            {
                foreach (var item in list)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    matches(item);
                }
            }
            finally { _probe = null; }
            await ReadAsync(wanted.ToList(), cancellationToken).ConfigureAwait(false);
        }

        private void ReadNow(IList<string> keys) =>
            Task.Run(() => ReadAsync(keys, CancellationToken.None)).GetAwaiter().GetResult();

        private async Task ReadAsync(IList<string> keys, CancellationToken cancellationToken)
        {
            keys = keys.Where(k => _triedThisRun.TryAdd(k, 0)).ToList();
            if (keys.Count == 0) return;
            if (_key.Length == 0) { _down ??= "the TMDb Rating and TMDb Votes rules need a TMDb API key (Settings)"; return; }
            if (_down != null) return;

            using (var throttle = new SemaphoreSlim(MaxParallel))
                await Task.WhenAll(keys.Select(async key =>
                {
                    await throttle.WaitAsync(cancellationToken).ConfigureAwait(false);
                    try { await ReadOneAsync(key, cancellationToken).ConfigureAwait(false); }
                    finally { throttle.Release(); }
                })).ConfigureAwait(false);
        }

        private async Task ReadOneAsync(string key, CancellationToken cancellationToken)
        {
            for (int attempt = 1; ; attempt++)
            {
                if (_down != null) return;
                try
                {
                    await PaceAsync(cancellationToken).ConfigureAwait(false);
                    var r = await GetAsync(key, cancellationToken).ConfigureAwait(false);
                    Titles[key] = new Entry { Rating = r?.vote_average ?? 0, Votes = r?.vote_count ?? 0, FetchedUtc = DateTime.UtcNow };
                    _dirty = true;
                    lock (this) Fetched++;
                    return;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
                catch (Exception ex)
                {
                    int? status = StatusCode(ex);
                    if (status == 404)
                    {
                        Titles[key] = new Entry { Unknown = true, FetchedUtc = DateTime.UtcNow };
                        _dirty = true;
                        return;
                    }
                    // Too many requests, a server error, a timeout or a dropped connection: tried again
                    // (a slow answer among thousands must not stop the run).
                    if ((status == null || status == 429 || status >= 500) && attempt < 4)
                    {
                        await Task.Delay(TimeSpan.FromSeconds(2 * attempt), cancellationToken).ConfigureAwait(false);
                        continue;
                    }
                    // Anything else stops TMDb for the rest of the run; a title read before keeps its old value.
                    _down ??= status == 401 ? "TMDb did not accept the API key (HTTP 401)"
                        : status.HasValue ? $"TMDb could not be read (HTTP {status})"
                        : $"TMDb could not be read ({ex.GetBaseException().Message})";
                    return;
                }
            }
        }

        // As MissingTitles.TmdbGet, with a short timeout: one title that hangs is tried again (above).
        private async Task<TmdbVotesDto?> GetAsync(string path, CancellationToken cancellationToken)
        {
            bool isToken = _key.Length > 100 || _key.Contains(".");
            var url = "https://api.themoviedb.org/3/" + path;
            if (!isToken) url += "?api_key=" + Uri.EscapeDataString(_key);
            var options = new HttpRequestOptions { Url = url, CancellationToken = cancellationToken, TimeoutMs = 15000 };
            if (isToken) options.RequestHeaders.Add("Authorization", "Bearer " + _key);
            using (var stream = await _http.Get(options).ConfigureAwait(false))
                return _json.DeserializeFromStream<TmdbVotesDto>(stream);
        }

        // TMDb allows about 50 requests a second from one address: at most 30 here, shared by all threads.
        private static readonly object PaceLock = new object();
        private static DateTime _nextStartUtc = DateTime.MinValue;
        private static readonly TimeSpan PaceStep = TimeSpan.FromMilliseconds(1000.0 / 30);

        private static Task PaceAsync(CancellationToken cancellationToken)
        {
            TimeSpan wait;
            lock (PaceLock)
            {
                var now = DateTime.UtcNow;
                var start = _nextStartUtc > now ? _nextStartUtc : now;
                _nextStartUtc = start + PaceStep;
                wait = start - now;
            }
            return wait > TimeSpan.Zero ? Task.Delay(wait, cancellationToken) : Task.CompletedTask;
        }

        private static int? StatusCode(Exception ex)
        {
            for (var e = ex; e != null; e = e.InnerException)
            {
                try
                {
                    var code = e.GetType().GetProperty("StatusCode")?.GetValue(e);
                    if (code != null) return Convert.ToInt32(code);
                }
                catch { }
            }
            return null;
        }

        /// <summary>Saves what was read (also in dry run and Preview: the plugin's own cache, like the
        /// original-language cache) and forgets titles not read for 60 days.</summary>
        internal void Save()
        {
            if (!_dirty || _titles == null) return;
            try
            {
                var file = new CacheFile();
                foreach (var kv in _titles)
                    if (DateTime.UtcNow - kv.Value.FetchedUtc < DropAfter) file.Titles[kv.Key] = kv.Value;
                Directory.CreateDirectory(Path.GetDirectoryName(FilePath)!);
                var tmp = FilePath + ".tmp";
                _json.SerializeToFile(file, tmp);
                if (File.Exists(FilePath)) File.Delete(FilePath);
                File.Move(tmp, FilePath);
                _dirty = false;
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        /// <summary>No source has the rules any more: the file goes (full sync, not dry run).</summary>
        internal static void DeleteFile()
        {
            try { if (File.Exists(FilePath)) File.Delete(FilePath); }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        internal sealed class UnavailableException : Exception
        {
            internal UnavailableException(string reason)
                : base($"{reason} — the source was left as it is (TMDb Rating / TMDb Votes filter rule)") { }
        }

        /// <summary>After a source was matched: its rule could not be answered → it fails as a whole.</summary>
        internal void ThrowIfFailed()
        {
            if (Failure != null) throw new UnavailableException(Failure);
        }
    }
}

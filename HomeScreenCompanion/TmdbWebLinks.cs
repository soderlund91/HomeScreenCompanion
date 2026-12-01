using MediaBrowser.Controller.Configuration;
using System;
using System.Collections.Generic;
using System.Linq;

namespace HomeScreenCompanion
{
    // A page on the TMDb website (themoviedb.org/movie, /tv/on-the-air, /keyword/207317-christmas/movie,
    // /movie?discover_preset=hidden-gems, /movie?with_genres=16 …) read as the website shows it: the same
    // titles in the same order as in a browser (PR #51, owner 2026-11-30). Every list page on the website is
    // TMDb's discover search with settings of its own; these were read from the website's own requests and
    // checked title for title against its first page on 2026-11-30. The address's own filters go on top of
    // the page's settings and win; only the website's page number and an api_key are left out.
    //
    // The website shows lists for the visitor's country (cinema releases, what can be watched there). A server
    // has no browser, so the country is TmdbCountry in Settings, else Emby's metadata country, else US.
    // Two website faults are not copied: "Load more" drops a keyword or a streaming service from the search,
    // so its page 2 shows other titles; here the filters hold on every page.
    internal static class TmdbWebLinks
    {
        private static IServerConfigurationManager? _serverConfig;

        internal static void Initialize(IServerConfigurationManager serverConfig) => _serverConfig = serverConfig;

        /// <summary>The country TMDb website pages are read for: Settings, else Emby's metadata country, else US.</summary>
        internal static string Country(PluginConfiguration? config)
        {
            var c = (config?.TmdbCountry ?? "").Trim();
            if (c.Length == 0)
            {
                try { c = (_serverConfig?.Configuration?.MetadataCountryCode ?? "").Trim(); }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
            return c.Length == 2 ? c.ToUpperInvariant() : "US";
        }

        private const string AllWaysToWatch = "flatrate%7Cfree%7Cads%7Crent%7Cbuy";

        /// <summary>
        /// The TMDb API address that gives what a website page shows, or null when the address is not a
        /// list page of the website (a list or collection page is read elsewhere; a single title's page is no list).
        /// error is set instead when it is a list page HSC cannot read (an unknown preset).
        /// </summary>
        internal static string? DiscoverUrl(Uri uri, DateTime today, string country, out string mediaType, out string? error)
        {
            mediaType = "movie";
            error = null;
            var seg = uri.Segments.Select(s => s.Trim('/').ToLowerInvariant()).Where(s => s.Length > 0).ToList();
            if (seg.Count == 0) return null;

            var query = ReadQuery(uri.Query);
            string? preset = null;
            string? with = null, withId = null;     // a keyword, genre, company or network page

            switch (seg[0])
            {
                case "movie":
                case "tv":
                    mediaType = seg[0];
                    if (seg.Count > 2) return null;
                    preset = seg.Count == 2 ? seg[1].Replace('_', '-') : null;
                    break;
                case "keyword":
                case "genre":
                case "company":
                case "network":
                    if (seg.Count < 2) return null;
                    withId = new string(seg[1].TakeWhile(char.IsDigit).ToArray());
                    if (withId.Length == 0) return null;
                    with = seg[0] == "keyword" ? "with_keywords" : seg[0] == "genre" ? "with_genres"
                         : seg[0] == "company" ? "with_companies" : "with_networks";
                    mediaType = seg[0] == "network" ? "tv" : seg.Count > 2 && seg[2] == "tv" ? "tv" : "movie";
                    if (seg.Count > 2 && seg[2] != "movie" && seg[2] != "tv") return null;
                    break;
                default:
                    return null;
            }

            // A preset in the address (?discover_preset=hidden-gems) goes before the page's own.
            var named = query.FirstOrDefault(p => p.Key == "discover_preset").Value;
            if (!string.IsNullOrEmpty(named)) preset = Uri.UnescapeDataString(named).Trim().ToLowerInvariant();

            bool tv = mediaType == "tv";
            string Day(int days) => today.AddDays(days).ToString("yyyy-MM-dd");
            var p = new List<KeyValuePair<string, string>>();
            void Set(string k, string v)
            {
                p.RemoveAll(x => string.Equals(x.Key, k, StringComparison.OrdinalIgnoreCase));
                p.Add(new KeyValuePair<string, string>(k, v));
            }

            // What every list page on the website starts from.
            Set("sort_by", "popularity.desc");
            Set(tv ? "air_date.lte" : "release_date.lte", today.AddMonths(6).ToString("yyyy-MM-dd"));
            Set("with_runtime.gte", "0");
            Set("with_runtime.lte", "400");
            Set("watch_region", country);
            Set("certification_country", country);
            // The website's TV pages show only shows that can be watched in the country, any way.
            if (tv && with == null) Set("with_watch_monetization_types", AllWaysToWatch);
            if (with != null) Set(with, withId!);

            switch (preset)
            {
                case null:
                case "":
                case "popular":
                    break;
                case "top-rated":
                    Set("sort_by", "vote_average.desc");
                    Set("vote_count.gte", tv ? "200" : "300");
                    break;
                case "now-playing" when !tv:
                    Set("release_date.gte", Day(-40)); Set("release_date.lte", Day(2));
                    Set("with_release_type", "3"); Set("region", country);
                    break;
                case "upcoming" when !tv:
                    Set("release_date.gte", Day(2)); Set("release_date.lte", Day(23));
                    Set("with_release_type", "3"); Set("region", country);
                    break;
                case "on-the-air" when tv:
                case "returning-this-week" when tv:
                    Set("air_date.gte", Day(0)); Set("air_date.lte", Day(7));
                    break;
                case "airing-today" when tv:
                    Set("air_date.gte", Day(0)); Set("air_date.lte", Day(0));
                    break;
                case "new-series" when tv:
                    Set("sort_by", "first_air_date.desc");
                    Set("first_air_date.gte", Day(-90)); Set("first_air_date.lte", Day(0));
                    break;
                case "for-rent" when !tv:
                    Set("with_watch_monetization_types", "rent");
                    break;
                case "free-to-watch" when !tv:
                    Set("with_watch_monetization_types", "free%7Cads");
                    break;
                case "hidden-gems" when !tv:
                    Set("sort_by", "vote_average.desc");
                    Set("vote_average.gte", "7"); Set("vote_count.gte", "50"); Set("vote_count.lte", "200");
                    break;
                case "critically-acclaimed" when !tv:
                    Set("sort_by", "vote_average.desc");
                    Set("vote_average.gte", "8"); Set("vote_count.gte", "500");
                    break;
                case "new-on-streaming" when !tv:
                case "new-on-netflix" when !tv:
                case "new-on-prime" when !tv:
                case "new-on-disney-plus" when !tv:
                    Set("primary_release_date.gte", Day(-60));
                    Set("with_watch_monetization_types", "flatrate");
                    // Prime Video has id 9 in some countries and 119 in others; either counts.
                    if (preset == "new-on-netflix") Set("with_watch_providers", "8");
                    else if (preset == "new-on-prime") Set("with_watch_providers", "9%7C119");
                    else if (preset == "new-on-disney-plus") Set("with_watch_providers", "337");
                    break;
                default:
                    // A category page that does not exist (/movie/550-fight-club is one film): not a list.
                    if (string.IsNullOrEmpty(named)) return null;
                    error = $"the TMDb preset '{preset}' is not one HSC knows";
                    return null;
            }

            // The address's own filters, as written.
            foreach (var kv in query)
            {
                if (kv.Key == "page" || kv.Key == "api_key" || kv.Key == "discover_preset") continue;
                Set(kv.Key, kv.Value);
            }

            return $"https://api.themoviedb.org/3/discover/{mediaType}?" + string.Join("&", p.Select(x => x.Key + "=" + x.Value));
        }

        // The address's parameters, still escaped, without empty ones (the website's pager writes "sort_by=",
        // which means its default, not "no order").
        private static List<KeyValuePair<string, string>> ReadQuery(string query)
        {
            var list = new List<KeyValuePair<string, string>>();
            foreach (var part in (query ?? "").TrimStart('?').Split('&'))
            {
                int eq = part.IndexOf('=');
                if (eq <= 0 || eq == part.Length - 1) continue;
                list.Add(new KeyValuePair<string, string>(part.Substring(0, eq).ToLowerInvariant(), part.Substring(eq + 1)));
            }
            return list;
        }
    }
}

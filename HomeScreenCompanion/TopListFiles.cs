using MediaBrowser.Controller.Entities;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;

namespace HomeScreenCompanion
{
    /// <summary>
    /// The files of a movie top-list's copies (.strm + .nfo, .jpg, -thumb.jpg, subtitle links), under
    /// &lt;plugin data&gt;/toplists/&lt;list&gt;/. A copy is a version of its film, and Emby shows a version under
    /// its file name, so that name is what the version list says. Two layouts:
    ///
    /// No version name in the settings (default, owner 2026-12-28: nothing changes for who comes from
    /// 4.10.0.0): side by side as "Title (Year).strm", as they always were.
    ///
    /// A version name (TopListVersionName): one folder per film, "Title (Year)/4K - top-list.strm", as the
    /// name can be the same for every film.
    ///
    /// Both are read (<see cref="Strms"/>); <see cref="MoveOld"/> takes the files of the other one over,
    /// so the badged images are not drawn again.
    /// </summary>
    internal static class TopListFiles
    {
        internal const string Word = "top-list";

        private static readonly string[] Extensions = { ".strm", ".nfo", ".jpg" };
        private static readonly string[] Images = { ".jpg", "-thumb.jpg" };

        // A resolution in the film's file name, used when the file has not been read ("Film - 4K.strm").
        private static readonly Regex NamedResolution = new Regex(
            @"(?<![\p{L}\p{N}])(4320p|8k|2160p|4k|uhd|1440p|1080[pi]|720[pi]|576[pi]|480[pi])(?![\p{L}\p{N}])",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

        /// <summary>The film's folder in the list's folder: "Title (Year)". Two films with the same one: the first is kept.</summary>
        internal static string FolderName(BaseItem film)
        {
            // "|": Emby puts it between the images it saves for an item, so a poster in such a folder is lost.
            return InFolder(SafeName(film.Name).Replace('|', '_') + (film.ProductionYear > 0 ? $" ({film.ProductionYear})" : ""));
        }

        private static string InFolder(string name)
        {
            name = name.TrimEnd(' ', '.');   // Windows drops them, and the paths would not match
            if (SkippedByEmby.Contains(name)) name += " (film)";
            return name.Length == 0 ? "unknown" : name;
        }

        // Folder names Emby never looks in (4.10.2, tested 2026-12-28): a film called that, without a
        // year, would never get its copy, and every sync would wait for it.
        private static readonly HashSet<string> SkippedByEmby = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "trailers", "backdrops", "metadata", "theme-music", "extrafanart", "extrathumbs", "ps3_update", "ps3_vprm", "system volume information", "#recycle", "@eadir", "@recycle", "@recently-snapshot"
        };

        /// <summary>
        /// Where the files of a list's copies go: the film's folder name → their path without extension.
        /// Can take a while the first time: the files Emby has not read are read for the name (FilmFileInfo).
        /// </summary>
        internal static Dictionary<string, string> Places(string listFolder, string listName, IEnumerable<(string Folder, BaseItem Film)> films,
            Action<string>? log = null, CancellationToken cancellationToken = default) =>
            PlacesFor(listFolder, listName, films.Select(f => (f.Folder, (BaseItem?)f.Film, f.Film.Path)).ToList(), log, cancellationToken);

        private static Dictionary<string, string> PlacesFor(string listFolder, string listName, List<(string Folder, BaseItem? Film, string FilmPath)> films,
            Action<string>? log, CancellationToken cancellationToken)
        {
            var places = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            if (TopListVersionName.IsPlain(TopListVersionName.Template))
            {
                // Emby makes one film of files side by side that differ only in a part number ("Larva Part 2
                // (2016)", "Larva Part 3 (2016)"): those get a folder each.
                var named = films.Select(f => (f.Folder, Name: PlainName(f.Folder, f.Film))).ToList();
                var parts = named.GroupBy(n => RankedCollections.PartNumber.Replace(n.Name, "#"), StringComparer.OrdinalIgnoreCase).ToDictionary(g => g.Key, g => g.Count(), StringComparer.OrdinalIgnoreCase);
                foreach (var n in named)
                    places[n.Folder] = parts[RankedCollections.PartNumber.Replace(n.Name, "#")] > 1
                        ? Path.Combine(listFolder, n.Folder, n.Name) : Path.Combine(listFolder, n.Name);
            }
            else
            {
                FilmFileInfo.Read(films.Where(f => f.Film != null).Select(f => f.Film!), TopListVersionName.Template, log, cancellationToken);
                foreach (var f in films) places[f.Folder] = Path.Combine(listFolder, f.Folder, NameFor(f.Film, f.FilmPath, listFolder, f.Folder, listName));
            }
            return places;
        }

        // "Title (Year)" exactly as 4.10.0.0 wrote it, except for what never worked there: a "|" lost the
        // poster (see FolderName) and Emby never adds a file with the word "sample" in its name.
        private static string PlainName(string folderName, BaseItem? film)
        {
            var name = film == null ? folderName : SafeName(film.Name) + (film.ProductionYear > 0 ? $" ({film.ProductionYear})" : "");
            return RankedCollections.SampleWord.Replace(name, "$1-$2").Replace('|', '_');
        }

        // The name the template in the settings gives. A copy keeps the name it has while the file's details
        // cannot be read, so it is not made again back and forth.
        private static string NameFor(BaseItem? film, string filmPath, string listFolder, string folderName, string listName)
        {
            var template = TopListVersionName.Template;
            var values = TopListVersionName.FromFilm(film);
            if (values.Quality.Length == 0) values.Quality = QualityInName(filmPath);
            values.List = listName;
            try { values.FilmFile = Path.GetFileNameWithoutExtension(filmPath) ?? ""; } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            // A film that left the library: its folder still says what it is called.
            var named = film == null ? TitleAndYear.Match(folderName) : null;
            values.Title = film != null ? film.Name ?? "" : named!.Success ? named.Groups[1].Value : folderName;
            values.Year = film != null ? (film.ProductionYear > 0 ? film.ProductionYear.ToString()! : "") : named!.Groups[2].Value;

            var name = TopListVersionName.FileName(template, values);
            if (values.FileRead) return name;
            try
            {
                var folder = Path.Combine(listFolder, folderName);
                if (Directory.Exists(folder))
                    foreach (var strm in Directory.GetFiles(folder, "*.strm"))
                    {
                        var has = Path.GetFileNameWithoutExtension(strm);
                        if (has != name && TopListVersionName.CouldBe(has, template, values) && File.ReadAllText(strm).Trim() == filmPath) return has;
                    }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return name;
        }

        private static readonly Regex TitleAndYear = new Regex(@"^(.+) \((\d{4})\)$", RegexOptions.CultureInvariant);

        internal static string QualityInName(string path)
        {
            string name;
            try { name = Path.GetFileNameWithoutExtension(path) ?? ""; } catch { return ""; }
            var found = NamedResolution.Matches(name);
            if (found.Count == 0) return "";
            switch (found[found.Count - 1].Value.ToLowerInvariant())
            {
                case "4320p": case "8k": return "8K";
                case "2160p": case "4k": case "uhd": return "4K";
                case "1440p": return "1440p";
                case "1080p": case "1080i": return "1080p";
                case "720p": case "720i": return "720p";
                default: return "SD";
            }
        }

        // The names the copies in a film's folder have (the files next to a .strm are called the same).
        private static List<string> NamesIn(string folder) =>
            Directory.GetFiles(folder, "*.strm").Select(f => Path.GetFileNameWithoutExtension(f)).ToList();

        /// <summary>The .strm files of a movie list, in both layouts.</summary>
        internal static string[] Strms(string listFolder)
        {
            try { return Directory.Exists(listFolder) ? Directory.GetFiles(listFolder, "*.strm", SearchOption.AllDirectories) : Array.Empty<string>(); }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return Array.Empty<string>(); }
        }

        /// <summary>The rank in the nfo next to a .strm, as written ("07"); null when it has none (a source's list has it on the copy only).</summary>
        internal static string? RankIn(string strm)
        {
            try
            {
                var nfo = Path.ChangeExtension(strm, ".nfo");
                if (!File.Exists(nfo)) return null;
                var match = Regex.Match(File.ReadAllText(nfo), @"<sorttitle>(\d+)</sorttitle>");
                return match.Success ? match.Groups[1].Value : null;
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return null; }
        }

        /// <summary>
        /// Takes over what a film has under another name (the other layout, another quality or template): its
        /// images, its nfo and the subtitles a user downloaded to the copy; with strmToo the .strm
        /// as well. to: its place now (<see cref="Places"/>). A file that is already there is kept. HSC's own
        /// subtitle links are made again for the new copy, the old ones go with <see cref="CleanUp"/>.
        /// </summary>
        internal static bool MoveOld(string listFolder, string folderName, string to, bool strmToo)
        {
            var folder = Path.Combine(listFolder, folderName);
            bool moved = false;
            try
            {
                var old = new List<string>();
                if (Directory.Exists(folder)) old.AddRange(NamesIn(folder).Select(n => Path.Combine(folder, n)));
                old.Add(Path.Combine(listFolder, folderName));
                // The other layout writes some titles differently ("sample").
                old.Add(Path.Combine(listFolder, PlainName(folderName, null)));
                foreach (var from in old.Distinct().Where(o => o != to))
                {
                    // Only upper and lower case differs: on Windows the .strm is the same file, so it goes along.
                    foreach (var suffix in Images.Concat(new[] { ".nfo" }).Concat(strmToo || CaseOnly(from, to) ? new[] { ".strm" } : Array.Empty<string>()))
                        moved |= Move(from + suffix, to + suffix);
                    var dir = Path.GetDirectoryName(from)!;
                    var start = Path.GetFileName(from) + ".";
                    foreach (var file in Directory.GetFiles(dir))
                        if (Path.GetFileName(file).StartsWith(start, StringComparison.OrdinalIgnoreCase) && CopyTracks.IsDownloaded(file)
                            && !file.StartsWith(to + ".", StringComparison.Ordinal))
                            moved |= Move(file, to + "." + Path.GetFileName(file).Substring(start.Length));
                }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return moved;
        }

        private static bool CaseOnly(string from, string to) =>
            Path.DirectorySeparatorChar == '\\' && string.Equals(from, to, StringComparison.OrdinalIgnoreCase);

        private static bool Move(string from, string to)
        {
            try
            {
                if (!File.Exists(from) || (File.Exists(to) && !CaseOnly(from, to))) return false;
                Directory.CreateDirectory(Path.GetDirectoryName(to)!);
                File.Move(from, to);
                return true;
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return false; }
        }

        /// <summary>
        /// Removes the files HSC wrote that are not one of the wanted copies (their places, <see cref="Places"/>),
        /// and the folders that are empty afterwards. Someone else's file stays. Returns how many went, and
        /// whether one of them was a .strm or .nfo (Emby has to read the folder again).
        /// </summary>
        internal static (int Removed, bool Meta) CleanUp(string listFolder, IEnumerable<string> wanted)
        {
            int removed = 0;
            bool meta = false;
            if (!Directory.Exists(listFolder)) return (0, false);
            // Folder → the names wanted there. The folders of a list are named by HSC, so on Windows only the case can differ.
            var names = wanted.GroupBy(w => Path.GetDirectoryName(w)!, StringComparer.OrdinalIgnoreCase)
                .ToDictionary(g => g.Key, g => new HashSet<string>(g.Select(w => Path.GetFileName(w)), StringComparer.Ordinal), StringComparer.OrdinalIgnoreCase);
            var none = new HashSet<string>();

            void Clean(string dir)
            {
                var keep = names.TryGetValue(dir, out var here) ? here : none;
                foreach (var file in Directory.GetFiles(dir))
                {
                    var name = Path.GetFileName(file);
                    var ext = Path.GetExtension(file);
                    bool written = Extensions.Contains(ext, StringComparer.OrdinalIgnoreCase);
                    if (written)
                    {
                        if (keep.Contains(name.Substring(0, name.Length - ext.Length))
                            || (name.EndsWith("-thumb.jpg", StringComparison.Ordinal) && keep.Contains(name.Substring(0, name.Length - "-thumb.jpg".Length)))) continue;
                    }
                    else if (!CopyTracks.IsOurs(file) || CopyTracks.BelongsTo(file, keep)) continue;
                    try
                    {
                        File.Delete(file);
                        if (!written) continue;
                        removed++;
                        if (!ext.Equals(".jpg", StringComparison.OrdinalIgnoreCase)) meta = true;
                    }
                    catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
                }
            }

            listFolder = listFolder.TrimEnd(Path.DirectorySeparatorChar);
            Clean(listFolder);
            foreach (var dir in Directory.GetDirectories(listFolder))
            {
                Clean(dir);
                try { if (!Directory.EnumerateFileSystemEntries(dir).Any()) Directory.Delete(dir); }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
            return (removed, meta);
        }

        /// <summary>
        /// Gives a manual list's copies their current names (its files are otherwise only written by the
        /// page): when the template or a film's quality changed. filmAt: the film at a path.
        /// True when a file was renamed (Emby has to read the folder again).
        /// </summary>
        internal static bool Rename(string listFolder, string listName, Func<string, BaseItem?> filmAt,
            Action<string>? log = null, CancellationToken cancellationToken = default)
        {
            listFolder = listFolder.TrimEnd(Path.DirectorySeparatorChar);
            var films = new List<(string Folder, BaseItem? Film, string FilmPath)>();
            var has = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var strm in Strms(listFolder))
            {
                try
                {
                    var dir = Path.GetDirectoryName(strm)!;
                    var name = Path.GetFileNameWithoutExtension(strm);
                    bool flat = string.Equals(dir, listFolder, StringComparison.OrdinalIgnoreCase);
                    var folderName = flat ? (InFolder(name)) : Path.GetFileName(dir);
                    if (has.ContainsKey(folderName)) continue;
                    var target = File.ReadAllText(strm).Trim();
                    has[folderName] = Path.Combine(dir, name);
                    films.Add((folderName, filmAt(target), target));
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
            bool renamed = false;
            var places = PlacesFor(listFolder, listName, films, log, cancellationToken);
            foreach (var kv in places)
                if (has[kv.Key] != kv.Value) renamed |= MoveOld(listFolder, kv.Key, kv.Value, strmToo: true);
            if (renamed) CleanUp(listFolder, places.Values);
            return renamed;
        }

        /// <summary>Removes a movie copy's files from a folder that is now a show's (the same title on a list that changed from movies to shows).</summary>
        internal static void RemoveFrom(string showFolder)
        {
            try
            {
                // A show has no .strm of its own there (its episodes lie in the season folders).
                foreach (var name in NamesIn(showFolder))
                    foreach (var file in Directory.GetFiles(showFolder))
                        if (Path.GetFileName(file).StartsWith(name + ".", StringComparison.Ordinal) || Path.GetFileName(file) == name + "-thumb.jpg") File.Delete(file);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
        }

        /// <summary>A title as a file or folder name (as a list's folder name is made).</summary>
        internal static string SafeName(string? name)
        {
            var invalid = Path.GetInvalidFileNameChars();
            var safe = new string((name ?? "unknown").Select(c => Array.IndexOf(invalid, c) >= 0 ? '_' : c).ToArray()).Trim('.');
            return string.IsNullOrWhiteSpace(safe) ? "unknown" : safe;
        }
    }
}

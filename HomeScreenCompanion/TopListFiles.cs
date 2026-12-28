using MediaBrowser.Controller.Entities;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;

namespace HomeScreenCompanion
{
    /// <summary>
    /// The files of a movie top-list's copies: one folder per film, named after it, with the files
    /// named after the film's quality:
    /// &lt;plugin data&gt;/toplists/&lt;list&gt;/Title (Year)/4K - top-list.strm (+ .nfo, .jpg, -thumb.jpg, subtitle links).
    ///
    /// A copy is a version of its film, and Emby shows a version under its file name, so this name
    /// is what the version list says (owner 2026-12-27: the quality and the plain word "top-list",
    /// not the list's name: a film on several lists would look like different films). The name is
    /// the same on every list, hence a folder of its own for each film.
    ///
    /// Until 4.10.0.x the files lay side by side in the list's folder as "Title (Year).strm". Both
    /// layouts are read (<see cref="Strms"/>); <see cref="MoveOld"/> takes the old files over, so
    /// the badged images are not drawn again.
    /// </summary>
    internal static class TopListFiles
    {
        internal const string Word = "top-list";

        private static readonly string[] Extensions = { ".strm", ".nfo", ".jpg" };
        private static readonly string[] Images = { ".jpg", "-thumb.jpg" };

        // A resolution in the film's file name, used when Emby has not read the file ("Film - 4K.strm").
        private static readonly Regex NamedResolution = new Regex(
            @"(?<![\p{L}\p{N}])(4320p|8k|2160p|4k|uhd|1440p|1080[pi]|720[pi]|576[pi]|480[pi])(?![\p{L}\p{N}])",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

        /// <summary>The film's folder in the list's folder: "Title (Year)". Two films with the same one: the first is kept.</summary>
        internal static string FolderName(BaseItem film)
        {
            // "|": Emby puts it between the images it saves for an item, so a poster in such a folder is lost.
            var name = SafeName(film.Name).Replace('|', '_');
            if (film.ProductionYear.HasValue && film.ProductionYear > 0) name += $" ({film.ProductionYear})";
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
        /// The copy's file name without extension: "4K - top-list", or "top-list" when the quality is
        /// not known. A copy that already carries a quality of the same file keeps it while the file's
        /// quality cannot be read, so it is not made again back and forth.
        /// </summary>
        internal static string Label(BaseItem film, string listFolder, string folderName) => LabelFor(film, film.Path, Path.Combine(listFolder, folderName));

        private static string LabelFor(BaseItem? film, string filmPath, string filmFolder)
        {
            var quality = film == null ? "" : HomeScreenCompanionTask.ResolutionName(film);
            if (quality.Length == 0) quality = QualityInName(filmPath);
            if (quality.Length > 0) return quality + " - " + Word;
            try
            {
                if (Directory.Exists(filmFolder))
                    foreach (var strm in Directory.GetFiles(filmFolder, "*.strm"))
                        if (IsLabel(Path.GetFileNameWithoutExtension(strm)) && File.ReadAllText(strm).Trim() == filmPath)
                            return Path.GetFileNameWithoutExtension(strm);
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return Word;
        }

        private static string QualityInName(string path)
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

        private static bool IsLabel(string baseName) =>
            baseName == Word || baseName.EndsWith(" - " + Word, StringComparison.Ordinal);

        /// <summary>The path of a copy's files without extension.</summary>
        internal static string FileBase(string listFolder, string folderName, string label) => Path.Combine(listFolder, folderName, label);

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
        /// Takes over what a film has under an old name (the flat layout, or another quality): its
        /// images, its nfo and the subtitles a user downloaded to the copy; with strmToo the .strm
        /// as well. A file that is already there under the new name is kept. HSC's own subtitle
        /// links are made again for the new copy, the old ones go with <see cref="CleanUp"/>.
        /// </summary>
        internal static bool MoveOld(string listFolder, string folderName, string label, bool strmToo)
        {
            var folder = Path.Combine(listFolder, folderName);
            bool moved = false;
            try
            {
                var old = new List<string>();
                if (Directory.Exists(folder))
                    old.AddRange(Directory.GetFiles(folder).Select(BaseOf).Where(b => b != label && IsLabel(b)).Distinct().Select(b => Path.Combine(folder, b)));
                old.Add(Path.Combine(listFolder, folderName));
                foreach (var from in old)
                {
                    var to = Path.Combine(folder, label);
                    foreach (var suffix in Images.Concat(new[] { ".nfo" }).Concat(strmToo ? new[] { ".strm" } : Array.Empty<string>()))
                        moved |= Move(from + suffix, to + suffix);
                    var dir = Path.GetDirectoryName(from)!;
                    if (!Directory.Exists(dir)) continue;
                    var start = Path.GetFileName(from) + ".";
                    foreach (var file in Directory.GetFiles(dir))
                        if (Path.GetFileName(file).StartsWith(start, StringComparison.OrdinalIgnoreCase) && CopyTracks.IsDownloaded(file))
                            moved |= Move(file, to + "." + Path.GetFileName(file).Substring(start.Length));
                }
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            return moved;
        }

        private static string BaseOf(string file)
        {
            var name = Path.GetFileName(file);
            int at = name.IndexOf(Word, StringComparison.Ordinal);
            return at < 0 ? "" : name.Substring(0, at + Word.Length);
        }

        private static bool Move(string from, string to)
        {
            try
            {
                if (!File.Exists(from) || File.Exists(to)) return false;
                Directory.CreateDirectory(Path.GetDirectoryName(to)!);
                File.Move(from, to);
                return true;
            }
            catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return false; }
        }

        /// <summary>
        /// Removes the files HSC wrote that are not one of the wanted copies (folder name → label), and the
        /// folders that are empty afterwards. Someone else's file stays. Returns how many went, and
        /// whether one of them was a .strm or .nfo (Emby has to read the folder again).
        /// </summary>
        internal static (int Removed, bool Meta) CleanUp(string listFolder, IDictionary<string, string> wanted)
        {
            int removed = 0;
            bool meta = false;
            if (!Directory.Exists(listFolder)) return (0, false);

            void Clean(string dir, string? label)
            {
                foreach (var file in Directory.GetFiles(dir))
                {
                    var name = Path.GetFileName(file);
                    var ext = Path.GetExtension(file);
                    bool written = Extensions.Contains(ext, StringComparer.OrdinalIgnoreCase);
                    if (label != null && (written ? Extensions.Any(e => name == label + e) || name == label + "-thumb.jpg"
                                                  : name.StartsWith(label + ".", StringComparison.Ordinal))) continue;
                    if (!written && !CopyTracks.IsOurs(file)) continue;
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

            Clean(listFolder, null);
            foreach (var dir in Directory.GetDirectories(listFolder))
            {
                Clean(dir, wanted.TryGetValue(Path.GetFileName(dir), out var label) ? label : null);
                try { if (!Directory.EnumerateFileSystemEntries(dir).Any()) Directory.Delete(dir); }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
            return (removed, meta);
        }

        /// <summary>
        /// Gives a manual list's copies their current names (its files are otherwise only written by the
        /// page): from the flat layout, or when a film's quality changed. filmAt: the film at a path.
        /// True when a file was renamed (Emby has to read the folder again).
        /// </summary>
        internal static bool Rename(string listFolder, Func<string, BaseItem?> filmAt)
        {
            bool renamed = false;
            var wanted = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var strm in Strms(listFolder))
            {
                try
                {
                    var dir = Path.GetDirectoryName(strm)!;
                    bool flat = string.Equals(dir, listFolder.TrimEnd(Path.DirectorySeparatorChar), StringComparison.OrdinalIgnoreCase);
                    var folderName = (flat ? Path.GetFileNameWithoutExtension(strm) : Path.GetFileName(dir)).TrimEnd(' ', '.');
                    if (wanted.ContainsKey(folderName)) continue;
                    var target = File.ReadAllText(strm).Trim();
                    var label = LabelFor(filmAt(target), target, Path.Combine(listFolder, folderName));
                    wanted[folderName] = label;
                    if (flat || Path.GetFileNameWithoutExtension(strm) != label)
                        renamed |= MoveOld(listFolder, folderName, label, strmToo: true);
                }
                catch (Exception swallowed) { PluginLog.Swallowed(swallowed); }
            }
            if (renamed) CleanUp(listFolder, wanted);
            return renamed;
        }

        /// <summary>Removes a movie copy's files from a folder that is now a show's (the same title on a list that changed from movies to shows).</summary>
        internal static void RemoveFrom(string showFolder)
        {
            try
            {
                foreach (var file in Directory.GetFiles(showFolder))
                    if (IsLabel(BaseOf(file))) File.Delete(file);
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

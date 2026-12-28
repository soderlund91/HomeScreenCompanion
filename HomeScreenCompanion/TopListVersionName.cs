using MediaBrowser.Controller.Entities;
using MediaBrowser.Model.Entities;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;

namespace HomeScreenCompanion
{
    /// <summary>
    /// The version name of a movie top-list's copies (owner 2026-12-28): Settings > Advanced Settings >
    /// Top-lists, a text with variables such as "{quality} - top-list". Empty (default) = "Title (Year)", in the
    /// files 4.10.0.0 had (<see cref="IsPlain"/>), so an update changes nothing.
    /// The name is the copy's file name (<see cref="TopListFiles"/>), which Emby shows as it is. A variable
    /// without a value goes together with the brackets or the separator around it.
    /// The settings page's example comes from here too (<see cref="Preview"/>): one set of rules.
    /// </summary>
    internal static class TopListVersionName
    {
        /// <summary>What no template at all gives; written out it is the same thing.</summary>
        private const string Plain = "{title} ({year})";

        internal static bool IsPlain(string template)
        {
            template = Clean(template);
            return template.Length == 0 || string.Equals(template, Plain, StringComparison.OrdinalIgnoreCase);
        }

        internal static readonly string[] Names = { "title", "year", "quality", "hdr", "video", "audio", "list" };
        // The ones read from the film's file. Emby has read an .mkv, but not a .strm: FilmFileInfo does that.
        private static readonly string[] FromFile = { "quality", "hdr", "video", "audio" };

        private static readonly string[] Qualities = { "8K", "4K", "1440p", "1080p", "720p", "SD" };
        private static readonly string[] HdrNames = { "Dolby Vision", "HDR10+", "HDR10", "HLG" };
        private static readonly string[] VideoNames = { "HEVC", "H264", "AV1", "VP9", "VC1", "MPEG2", "MPEG4" };
        // Best first: a film with several audio tracks is called after its best one.
        private static readonly string[] AudioNames = { "Atmos", "DTS-X", "TrueHD", "DTS-HD MA", "DTS-HD", "DTS", "FLAC", "PCM", "EAC3", "AC3", "AAC", "OPUS", "MP3" };

        private static readonly Regex Variable = new Regex(@"\{\s*([\p{L}]+)\s*\}", RegexOptions.CultureInvariant);

        // A run uses the template from when it started, as with TopListCopies.Merge.
        private static volatile string _runTemplate = "";
        internal static string Template => RunGate.Busy ? _runTemplate : Setting;
        private static string Setting => Plugin.Instance?.Configuration?.TopListVersionName ?? "";

        /// <summary>A run starts (RunGate).</summary>
        internal static void RunStarted() => _runTemplate = Setting;

        /// <summary>What a name is made of. Empty = not known.</summary>
        internal sealed class Values
        {
            public string Title = "", Year = "", Quality = "", Hdr = "", Video = "", Audio = "", List = "";
            /// <summary>The film's own file name (see <see cref="ShownWhole"/>).</summary>
            public string FilmFile = "";
            /// <summary>The file has been read: an empty HDR then means there is none, not that it is unknown.</summary>
            public bool FileRead;

            internal string Get(string name)
            {
                switch (name)
                {
                    case "title": return Title;
                    case "year": return Year;
                    case "quality": return Quality;
                    case "hdr": return Hdr;
                    case "video": return Video;
                    case "audio": return Audio;
                    case "list": return List;
                    default: return "";
                }
            }

            internal Values With(string name, string value)
            {
                var copy = (Values)MemberwiseClone();
                if (name == "quality") copy.Quality = value;
                else if (name == "hdr") copy.Hdr = value;
                else if (name == "video") copy.Video = value;
                else if (name == "audio") copy.Audio = value;
                return copy;
            }
        }

        /// <summary>What is known about the film's file: from Emby, else what HSC read itself (<see cref="FilmFileInfo"/>).</summary>
        internal static Values FromFilm(BaseItem? film)
        {
            if (film == null) return new Values();
            var values = FromStreams(StreamsOf(film));
            if (!values.FileRead) FilmFileInfo.Fill(film, values);
            return values;
        }

        private static List<MediaStream>? StreamsOf(BaseItem film)
        {
            try { return film.GetMediaStreams(); } catch (Exception swallowed) { PluginLog.Swallowed(swallowed); return null; }
        }

        /// <summary>
        /// Whether a name from this template needs the film's file read: Emby has not done it, and a variable
        /// is not known. The quality alone can be in the file name ("Film - 4K.strm").
        /// </summary>
        internal static bool NeedsFile(BaseItem film, string template)
        {
            var used = Variable.Matches(template ?? "").Cast<Match>().Select(m => m.Groups[1].Value.ToLowerInvariant())
                .Where(n => FromFile.Contains(n)).Distinct().ToList();
            if (used.Count == 0) return false;
            if (used.Count == 1 && used[0] == "quality" && TopListFiles.QualityInName(film.Path).Length > 0) return false;
            return !FromStreams(StreamsOf(film)).FileRead;
        }

        internal static Values FromStreams(List<MediaStream>? streams)
        {
            var values = new Values();
            if (streams == null) return values;
            // The main one, as for the resolution rules: the default stream if one is marked, else the first.
            var videos = streams.Where(s => s.Type == MediaStreamType.Video).ToList();
            var video = videos.FirstOrDefault(s => s.IsDefault) ?? videos.FirstOrDefault();
            if (video == null) return values;
            values.FileRead = true;
            values.Quality = HomeScreenCompanionTask.ResolutionName(video.DisplayTitle);
            values.Hdr = HdrOf(video);
            values.Video = VideoOf(video.Codec);
            values.Audio = streams.Where(s => s.Type == MediaStreamType.Audio).Select(AudioOf).Where(a => a.Length > 0)
                .OrderBy(a => { int at = Array.IndexOf(AudioNames, a); return at < 0 ? int.MaxValue : at; }).FirstOrDefault() ?? "";
            return values;
        }

        private static string HdrOf(MediaStream video)
        {
            switch (video.ExtendedVideoType)
            {
                case ExtendedVideoTypes.DolbyVision: return "Dolby Vision";
                case ExtendedVideoTypes.Hdr10Plus: return "HDR10+";
                case ExtendedVideoTypes.Hdr10: return "HDR10";
                case ExtendedVideoTypes.HyperLogGamma: return "HLG";
                default: return "";
            }
        }

        private static string VideoOf(string? codec)
        {
            var c = (codec ?? "").Trim().ToLowerInvariant();
            switch (c)
            {
                case "h265": return "HEVC";
                case "avc": case "avc1": return "H264";
                case "mpeg2video": return "MPEG2";
                default: return c.ToUpperInvariant();
            }
        }

        private static string AudioOf(MediaStream audio)
        {
            var codec = (audio.Codec ?? "").Trim().ToLowerInvariant();
            var profile = (audio.Profile ?? "").ToLowerInvariant();
            if (profile.Contains("atmos")) return "Atmos";
            if (codec.StartsWith("dts", StringComparison.Ordinal) || codec == "dca")
            {
                if (profile.Contains("dts:x") || profile.Contains("dts-x")) return "DTS-X";
                if (profile.Contains("ma")) return "DTS-HD MA";
                return profile.Contains("hd") ? "DTS-HD" : "DTS";
            }
            if (codec.StartsWith("pcm", StringComparison.Ordinal)) return "PCM";
            return codec == "truehd" ? "TrueHD" : codec.ToUpperInvariant();
        }

        /// <summary>
        /// The name for these values. Not a file name's limits: see <see cref="FileName"/>.
        /// An unknown variable is left as it is written (the settings page says so).
        /// </summary>
        private static string Render(string template, Values values)
        {
            // A variable without a value is a mark at first, so what stands around it can go with it.
            // The values go in last: what is in a title ("Mr.", "HDR10+") is never a separator.
            var found = new List<string>();
            var text = Variable.Replace(template, m =>
            {
                var name = m.Groups[1].Value.ToLowerInvariant();
                if (!Names.Contains(name)) return m.Value;
                var value = Clean(values.Get(name));
                if (value.Length == 0) return Mark;
                found.Add(value);
                return Place;
            });
            int next = 0;
            return string.Concat(DropEmpty(text).Select(c => c == Place[0] ? found[next++] : c.ToString()));
        }

        private const string Mark = "\u0001", Place = "\u0002";
        private const string Separators = @"[\s\-–—,;:·•_+&/|.]";
        private static readonly Regex EmptyBrackets = new Regex(@"[(\[{]\s*" + Mark + @"\s*[)\]}]", RegexOptions.CultureInvariant);
        private static readonly Regex MarkAround = new Regex("(?<left>" + Separators + "*)" + Mark + "(?<right>" + Separators + "*)", RegexOptions.CultureInvariant);

        private static string DropEmpty(string text)
        {
            while (text.Contains(Mark))
            {
                var inBrackets = EmptyBrackets.Replace(text, Mark, 1);
                if (inBrackets != text) { text = inBrackets; continue; }
                text = MarkAround.Replace(text, m =>
                {
                    string left = m.Groups["left"].Value, right = m.Groups["right"].Value;
                    int end = m.Index + m.Length;
                    // First, or first in brackets: what follows goes. Last: what comes before.
                    bool first = m.Index == 0 || "([{".IndexOf(text[m.Index - 1]) >= 0;
                    bool last = end == text.Length || ")]}".IndexOf(text[end]) >= 0;
                    if (first && left.Trim().Length == 0) return "";
                    if (last) return "";
                    if (right.Length == 0 || left.Length == 0) return left + right;
                    // Between two parts one separator is enough: the stronger (" - " before a space).
                    return left.Trim().Length >= right.Trim().Length && left.Trim().Length > 0 ? left : right;
                }, 1);
            }
            return text;
        }

        // Line breaks and other control characters never belong in a name ("|" splits Emby's image list).
        private static string Clean(string? text) =>
            Regex.Replace(new string((text ?? "").Select(c => char.IsControl(c) ? ' ' : c).ToArray()), @"\s{2,}", " ").Trim();

        /// <summary>The copy's file name without extension; the plain word when nothing in the template has a value.</summary>
        internal static string FileName(string template, Values values)
        {
            template = Clean(template);
            if (template.Length == 0) template = Plain;
            var name = ForFile(Render(template, values));
            // The images and subtitles add to it, and 255 bytes is all a file name can be: a very long
            // title is cut, so what comes after it stays.
            const int max = 200;
            int over = Bytes(name) - max;
            if (over > 0)
            {
                var shorter = values.With("", "");
                shorter.Title = Cut(values.Title, Math.Max(20, Bytes(values.Title) - over));
                name = ForFile(Cut(ForFile(Render(template, shorter)), max));
            }
            if (name.Length == 0) return TopListFiles.Word;
            return ShownWhole(name, values.FilmFile);
        }

        /// <summary>
        /// Emby (4.10.2, tested 2026-12-28) leaves the words out that all versions of a film start with:
        /// "Top Gun - 1080p" next to "Top Gun (1986) - 4K" is shown as "1080p", and the user's own file as
        /// "(1986) - 4K". With a space first the names no longer start with the same word, so all of them
        /// are shown as they are.
        /// </summary>
        private static string ShownWhole(string name, string filmFile) =>
            string.Equals(FirstWord(name), FirstWord(filmFile), StringComparison.OrdinalIgnoreCase) ? " " + name : name;

        private static string FirstWord(string text) => text.Trim().Split(' ')[0];

        private static string ForFile(string name)
        {
            name = Clean(name).Trim(' ', '.');
            if (name.Length == 0) return "";
            // Emby never adds a file with the word "sample" in its name (tested on 4.10.2).
            name = RankedCollections.SampleWord.Replace(name, "$1-$2");
            return TopListFiles.SafeName(name).Replace('|', '_').Replace('\\', '_').Trim(' ', '.');
        }

        private static int Bytes(string text) => Encoding.UTF8.GetByteCount(text);

        private static string Cut(string text, int bytes)
        {
            while (Bytes(text) > bytes)
                text = text.Substring(0, text.Length - (text.Length > 1 && char.IsLowSurrogate(text[text.Length - 1]) ? 2 : 1));
            return text.TrimEnd();
        }

        /// <summary>
        /// The film's file could not be read (or Emby lost what it read), so parts of the name are not known:
        /// whether the name a copy already has is the same one with those parts filled in. Such a copy
        /// keeps it, so it is not made again back and forth.
        /// </summary>
        internal static bool CouldBe(string existing, string template, Values values)
        {
            if (values.FileRead) return false;
            var used = Variable.Matches(template).Cast<Match>()
                .Select(m => m.Groups[1].Value.ToLowerInvariant()).Distinct()
                .Where(n => FromFile.Contains(n) && values.Get(n).Length == 0).ToList();
            var tries = new List<Values> { values };
            foreach (var name in used)
            {
                var known = name == "quality" ? Qualities : name == "hdr" ? HdrNames : name == "video" ? VideoNames : AudioNames;
                tries.AddRange(tries.ToList().SelectMany(t => known.Where(k => existing.Contains(k)).Select(k => t.With(name, k))));
            }
            return tries.Any(t => FileName(template, t) == existing);
        }

        /// <summary>The words in braces that are not a variable, as written.</summary>
        internal static List<string> Unknown(string template) =>
            Regex.Matches(template ?? "", @"\{[^{}]*\}").Cast<Match>().Select(m => m.Value)
                .Where(v => { var m = Variable.Match(v); return !m.Success || m.Value != v || !Names.Contains(m.Groups[1].Value.ToLowerInvariant()); })
                .Distinct().ToList();

        /// <summary>The settings page's example: a film whose file can be read, and one that cannot.</summary>
        internal static (string Known, string Unknown) Preview(string template) => (
            FileName(template, new Values { Title = "Top Gun", Year = "1986", Quality = "4K", Hdr = "Dolby Vision", Video = "HEVC", Audio = "Atmos", List = "Top 10 Movies", FileRead = true }),
            FileName(template, new Values { Title = "Top Gun", Year = "1986", List = "Top 10 Movies" }));
    }
}

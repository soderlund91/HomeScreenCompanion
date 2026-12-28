# 🎬 Home Screen Companion for Emby

**Your Emby home screen, on autopilot.**

https://github.com/user-attachments/assets/74f6d998-6b59-42b6-b335-261ca6cc6645

**Home Screen Companion** (HSC) turns lists of movies and shows into home screen rows for your Emby users, and keeps them up to date by itself. Trending on Trakt, your own 4K HDR picks, an AI-written "90s sci-fi" list, or a Netflix-style Top 10 with numbered posters: you set it up once, and every sync refreshes it.

- **Rows that fill themselves.** Pull lists from Trakt, MDBList, TMDb or any JSON list, build them from your own files, pick titles by hand, or let an AI write them.
- **Every user gets something personal.** *Your Next Watch* builds each user a private playlist of unwatched titles like the ones they love, worked out on your server, with no AI and no internet.
- **The right rows at the right time.** Christmas movies in December, horror around Halloween, a weekend binge row on Fridays. The rows appear and disappear on their own.
- **A home screen that stays fresh.** Rows can take turns on the top spots, show a new collection every week, or pick new random titles every hour, day or week.
- **Top 10 like the streaming services.** Ranked rows with big numbered tiles, and optional TOP 10 badges on the real posters.
- **One layout for everyone.** Design the home screen once, then copy all of it, or just some rows, to other users.

---

## 📑 Contents

- [Installation](#-installation)
- [Features at a glance](#-features-at-a-glance)
- [Features in depth](#-features-in-depth)
  - [Sources](#sources-where-your-lists-come-from)
  - [Your Next Watch](#your-next-watch-personal-recommendations)
  - [Fine-tuning a source](#fine-tuning-a-source)
  - [What each source produces](#what-each-source-produces)
  - [Home screen rows](#home-screen-rows)
  - [Row Shuffle](#row-shuffle)
  - [Copy & Sync](#copy--sync)
  - [Scheduling](#scheduling)
  - [Top-lists](#top-lists)
  - [Generated artwork](#generated-artwork)
  - [Home Screen Tweaks](#home-screen-tweaks)
  - [Missing titles](#missing-titles)
  - [Safety, logs and tools](#safety-logs-and-tools)
  - [When things run](#when-things-run)
- [Settings reference](#-settings-reference)
- [Screenshots](#-screenshots)
- [Help and troubleshooting](#-help-and-troubleshooting)
- [License and disclaimer](#-license-and-disclaimer)

---

## 🚀 Installation

### From the Emby plugin catalog (recommended)

1. In Emby, open **Settings → Plugins → Catalog**.
2. Find **Home Screen Companion** and click **Install**.
3. Restart Emby Server when asked.
4. Open **Home Screen Companion** from the sidebar under Plugins.

### Manual install

> [!IMPORTANT]
> Check each release for the Emby Server version it needs.

1. Download the latest `.dll` from the [Releases](../../releases) page.
2. Stop Emby Server.
3. Copy the `.dll` into Emby's `plugins` folder.
4. Start Emby Server and open **Home Screen Companion** from the sidebar.

### Your first row in three steps

A short **welcome tour** shows you around the first time you open the plugin. You can take it again from **Help → Tour**.

1. **Add a source.** On the **Tag & Collection** tab, click **+ Add New Source** and pick a source type. No ideas yet? **Help → Quick Start** has ready-made **starter sources**, such as "Popular on this server" and "Recently added movies", that need no API keys.
2. **Put it on the home screen.** In the source's **Home Screen** tab, tick **Add as home screen section** and choose the users who should see it.
3. **Save and run.** Click **Save Settings**, then **Run → Full sync**. After that, your sources are synced every night at 04:00.

> [!TIP]
> Don't see the row? Refresh the Emby app, or sign out and back in. Apps keep the old home screen until then.

### Basic or Advanced?

The **Settings level** at the top right of the page decides how much you see. **Basic** hides the settings most people never need, and **Advanced** shows everything. A setting you already use stays visible in Basic, and hiding a setting never turns it off.

### API keys (only for the services you use)

Enter keys in the **Settings** tab. Smart Playlists, Manual Lists, Local sources, Your Next Watch, JSON lists and public MDBList lists need no keys.

| Service | Needed for | Where to get it |
| --- | --- | --- |
| Trakt | Every Trakt list | Create an app at [trakt.tv/oauth/applications](https://trakt.tv/oauth/applications) with Redirect URI `http://localhost`, then copy the **Client ID** |
| MDBList | Private lists only | **API Access** at [mdblist.com/preferences](https://mdblist.com/preferences) |
| TMDb | Every TMDb list, the TMDb Rating and TMDb Votes rules, missing episodes and original-language posters | The long **API Read Access Token** (not the short API Key) at [themoviedb.org/settings/api](https://www.themoviedb.org/settings/api) |
| Anthropic Claude | AI lists | [console.anthropic.com](https://console.anthropic.com) |
| Google Gemini | AI lists | Google AI Studio |
| OpenAI | AI lists | [platform.openai.com/api-keys](https://platform.openai.com/api-keys) |
| OpenAI-compatible | AI lists from Groq, OpenRouter, Mistral, DeepSeek, LM Studio, vLLM and similar | The service's own key (most local ones need none) and its URL |
| Ollama | AI lists, run on your own machine | No key needed, just the URL, e.g. `http://192.168.1.100:11434` |

---

## ✨ Features at a glance

Everything starts with a **source**, a list of movies or shows. The plugin finds those titles in your library and turns them into a **tag**, an **Emby collection** and/or a **playlist per user**. Any of them can become a **home screen row**, shown always or only on the dates you choose.

| Feature | What it gives you |
| --- | --- |
| **External lists** | Trakt, MDBList, TMDb and JSON lists, matched to your library and kept in sync |
| **Smart Playlists** | Lists built from your own files: 4K HDR, Atmos, genre, actor, TMDb rating, watch status, "popular on this server" and more |
| **Manual lists** | Your own hand-picked titles, in your order |
| **AI lists** | Describe a list in plain words; Claude, Gemini, ChatGPT, an OpenAI-compatible service or a local Ollama model writes it |
| **Local sources** | Reuse an existing Emby collection or playlist as a source |
| **Your Next Watch** | A private playlist per user with unwatched titles like what they watch, worked out on your server |
| **Rotating from existing** | One row that shows one of your collections, tags or playlists, and the next one every few days |
| **Pinned titles and Random pick** | Titles that are always in the list, and a new random mix every hour, day or week |
| **Timed runs** | Lists that change during the day are updated every 1 to 24 hours, between the nightly syncs |
| **Home screen rows** | Rows created, updated and cleaned up for the users you pick, with full control over look and sorting |
| **Row Shuffle** | Rows take turns on their places, so each one gets its time near the top |
| **Copy & Sync** | Copy one user's home screen, or just some of its rows, to other users |
| **Scheduling** | Seasonal and weekly rows: dates, weekdays, Easter, Advent, time of day, holiday presets |
| **Top-lists** | Netflix-style ranked rows with numbered tiles, and optional TOP 10 badges on the real posters |
| **Generated artwork** | Posters and backgrounds for collections, tags and playlists, drawn from the titles in them |
| **Continue Watching bump** | A show jumps to the front of Continue Watching when a new episode or season arrives |
| **Original-language posters** | A Danish series gets its Danish poster, a Japanese movie its Japanese one |
| **Missing titles** | See which movies, shows and episodes on your lists you don't have yet |
| **Safety and tools** | Dry run, protection against failed downloads, gentle syncs while someone is watching, logs, cleanup, backup and restore, copy to another server |

---

## 🔍 Features in depth

### Sources: where your lists come from

Each source becomes one list. Several sources can feed the same tag, and every source can be switched off, duplicated, previewed or run on its own. With many sources, sort them into **folders**, and use search and filters to find the right one.

#### 🌐 External lists (Trakt, MDBList, TMDb, JSON)

Paste a list URL and the plugin downloads it, matches the titles to your library by IMDb id, and keeps the result in sync.

- **Trakt:** public user lists and Trakt's own lists, such as `trakt.tv/movies/trending` or `/shows/popular`.
- **MDBList:** public and official lists without a key; private lists with your API key.
- **TMDb:** your own lists, API endpoints, and list pages copied straight from the website: Popular, Top Rated, In Theatres, Coming Soon, the TV pages, and keyword, genre, company and network pages. The filters in the link are used too.
- **JSON lists:** a JSON list from any other site, as long as each entry has an IMDb or TMDb id.
- **Several URLs in one source** are combined under one tag, collection and playlist. Each URL has its own **Max**, which counts titles you actually have: Max 10 on a top-100 list gives the 10 highest-ranked titles in your library.
- **Test** checks that a URL can be read. **Preview** shows which titles you have and which are missing.

#### 🎛️ Smart Playlists

Build a list from the properties of your own files, like a saved search that updates itself. Titles that start or stop matching are added or removed on the next sync.

- **Rules** check one property each and combine with AND, OR and NOT, in as many groups as you need.
- **Video:** resolution (SD to 8K), codec (H.264, HEVC, AV1), HDR10, Dolby Vision, HLG.
- **Audio:** Atmos, TrueHD, DTS-HD MA, DTS, AC3, AAC, channels, audio language.
- **Content:** movies, shows or episodes, genre, actor, director, writer, studio, title, plot keywords, content rating, existing tags, collections, playlists, IMDb id.
- **Metrics:** community rating, TMDb rating, TMDb votes, year, runtime, file size, and date added or modified (a date, or a number of days ago).
- **Activity:** watched or unwatched (for anyone, everyone or one user), last played, play count, watched-by count.
- **Popular on this server:** the titles most users watched in the last 7 days up to all time, listed most viewed first.
- **Music:** artist, album, bit rate, sample rate and more for songs and music videos.
- **Premade filters** and **saved filters** give you a head start and reuse your own rule sets.

Examples: *"All unwatched 4K Dolby Vision action movies"*, *"Series rated 7.5+ added this year that someone started but nobody finished"*.

#### ✍️ Manual lists

Search your library, click titles to add them, and order them with the arrow buttons. The order is kept in playlists and top-lists. If you replace a file or move a folder and Emby makes the title a new item, the list finds it again by its IMDb, TMDb or TVDb id.

#### 🤖 AI lists

Write what you want, such as *"Feel-good comedies from the 80s"*, and the AI answers with a list that the plugin matches to your library.

- **Providers:** Anthropic Claude, Google Gemini, OpenAI (ChatGPT), any OpenAI-compatible service, or Ollama on your own machine (experimental).
- **Personal:** optionally send a user's recently watched titles for "recommended for you" lists.
- **Refresh every N days** keeps the last answer between refreshes, which saves paid calls and keeps the list steady.
- The AI is asked for up to twice as many titles as you need, since some won't be in your library.

#### 📚 Local collections and playlists

Use a collection or playlist that already exists in Emby as the source. This is handy for giving a hand-made collection a home row, generated art or a schedule. You can also show **collections themselves** as a row, instead of the movies inside them.

#### 🔄 Rotating from existing

One home row that shows one of your collections, tags or playlists, and the next one every few days. Mix all three in one list, choose how often it changes and on which weekday, and go in list order or shuffled. The title follows along: `Now Showing: {name}` becomes "Now Showing: Marvel". A user who may not see the one whose turn it is gets the next one they may see.

### Your Next Watch: personal recommendations

Every user you pick gets a private playlist of the unwatched movies and shows most like what they have been watching. It is refreshed on every sync and worked out entirely on your server, with no AI and no internet.

- **Learns from** what each user finished in the last 90 days (or their last 50 titles), plus their favourites and high ratings. Recent titles weigh more, and low-rated ones are left out.
- **Scores** titles on shared genres, actors, directors, writers, studios and keywords, a similar year and a good rating, plus a "people like you" bonus from users with similar taste.
- **Prefers strong matches:** several kinds of match beat a single shared actor, and the next film of a franchise the user is watching always ranks high.
- **Stays varied:** a few titles per franchise and genre at most, and a movie and show mix that follows the user's habits.
- **Respects access:** only titles the user can open, within their parental rating.
- **New users** with little history get a personal mix of the server's most-watched titles, changing daily.
- **Live TV recordings** can be left out.
- Shown on the home screen, every user sees **their own** playlist in the same row. **Preview** shows any user's list with the reason for each pick.

### Fine-tuning a source

- **Filters on any source:** every source type except Manual List and Rotating from existing can use the Smart Playlist rules as extra filters. Examples are a Trakt trending list with only unwatched titles, or an AI list limited to 4K. Max counts only the titles that pass.
- **Pinned titles:** movies or shows that are always in the list, whatever the source and its filters say.
- **Random pick:** instead of the first titles, fill the list with a random pick from everything the source finds, new every hour, day or week.
- **Timed runs:** update a source on its own every 1, 3, 6, 12 or 24 hours, on top of the nightly sync. Made for lists that change during the day, such as trending lists.
- **Blacklist:** IMDb ids that this source never includes.

Pinned titles, Timed runs and Blacklist are Advanced settings: set the **Settings level** to **Advanced** to see them.

### What each source produces

Every source is set up in tabs, so you only turn on what you need.

| Tab | What it does |
| --- | --- |
| **Source** | Where the titles come from, with filters, Max, Pinned titles, Random pick and Timed runs. |
| **Tag** | An invisible label on every matched item, or several if you like. Old tags are cleaned up when you rename or delete a source. For shows, choose series, season or episode level. |
| **Collection** | An Emby collection with your own name, description, sort title, artwork and tag. One version per film. |
| **Playlist** | A playlist per chosen user, in the source's order, with an optional shared poster, background, description and tag. |
| **Schedule** | When the source is active. |
| **Blacklist** | IMDb ids that this source never includes. |
| **Home Screen** | The source as a row for the users you tick, or as a top-list. |

- **Collections you already have are safe.** If Emby already has a collection with the same name that the plugin didn't make, the plugin only adds the source's titles and only takes out titles it added itself. It never deletes that collection or changes its art, description or sort title.
- **Real-time tagging:** a new movie or show that is on one of your External or AI lists gets its tag as soon as Emby adds it, without waiting for the next sync.
- **Prioritize high quality:** if you have the same movie in several versions or libraries, collections, playlists and top-lists can use the best copy.
- **Keep the list order (experimental):** collections normally use Emby's own sort order. With this on, a movie collection opens in the order of the list.

### Home screen rows

Turn any source into a home screen row for the users you choose. The plugin creates the row, keeps it up to date and removes it when it is no longer needed.

- **Row types:** a collection, a tag row (dynamic media), or each user's own playlist.
- **Look:** custom title or no title at all (**Hide row title**), cards or Emby's large Spotlight banner, poster or landscape images, card size, horizontal or grid layout.
- **Position:** at the top, at the bottom, or before or after a chosen row.
- **Sorting:** Emby's own order (a playlist row keeps the list's order), rating, date added, release date, year, name, runtime or random (a new mix on every load).
- **Who sees it:** tick users one by one, or use **Unrestricted** and **Restricted** to give adults and kids different rows. A coloured chip shows each user's parental rating limit.
- **User groups:** save users you often pick together, such as Family or Kids, and tick them all with one click.
- **TV or phone:** show a row only in TV apps, only on phones and browsers, or always.
- **Manage:** see each user's rows in one place, and move them around.
- **Take over existing rows:** a row you made by hand in Emby that shows a source's tag or collection can become that source's row, with the same title, look and place.
- **How the plugin knows its rows:** by each row's id in Emby. If that id is lost, for example when Copy & Sync makes a user's rows again, the row is found by what it shows: its tag, collection or playlist. A row you made yourself in Emby that shows exactly the same tag or collection as a source's row is therefore taken over as that row.

### Row Shuffle

Rows far down the home screen are easy to miss. Put some of the plugin's rows in a set, and they take turns on the places they already have, so each one gets its time near the top. All other rows stay exactly where they are.

- **Rolling:** every row moves up one place, and the top one goes to the bottom. **Random:** a new order each time, never with the same row on top twice in a row.
- **Changes** every hour, day, week or every few days.
- **The preview** shows the order now, the next changes, and how a user's home screen will look.

### Copy & Sync

Set up one user's home screen in Emby, then copy it to other users. Make several **profiles** if you want one layout for the adults and another for the kids.

- **Everything**, which replaces the target users' home screens. By default, rows from sources and top-lists they are selected on themselves stay; turn that off for an exact copy.
- **Selected rows only**, which adds and updates the rows you tick and leaves the rest of the home screen alone.
- You can also copy the library order in the sidebar.
- Per-user rows such as Your Next Watch point to each user's own playlist.
- It runs when you choose **Run → Full sync** or **Run → Sync home screen**. It is not part of the nightly sync; to run it automatically, give the task **Home Screen Sync** a schedule under Emby's Scheduled Tasks.

> [!WARNING]
> With **Everything**, changes the target users made to their own home screens are replaced each time it runs.

### Scheduling

Limit when a source is active. Outside its schedule, its tag, collection and playlists are removed, and its rows disappear from the home screen. They come back when the schedule starts again. The switch happens within 15 minutes.

- **Specific dates** for one-time events.
- **Recurring dates every year**, such as 1 to 26 December, even across New Year.
- **Weekdays**, such as Friday and Saturday.
- **Yearly weekday**, such as the last Friday of November plus 3 days.
- **Moving holidays:** Easter, Advent and every Friday the 13th, with days before and after.
- **Time of day**, such as 22:00 to 02:00 on Fridays.
- **Holiday presets:** Christmas, New Year, Valentine's Day, Star Wars Day, Halloween, Easter, Advent, Friday the 13th.
- **Priority Override:** a seasonal source takes over a shared tag while it is active. For example, "Spotlight Halloween" replaces the regular "Spotlight" row during October.

A row that shows a tag keeps its place while it waits. It is empty, so Emby doesn't show it, and in Emby's home screen settings its title starts with **[INACTIVE]**. If you'd rather keep the title as it is, choose **Schedule status → Keep title** in the Settings tab.

### Top-lists

A top-list is a ranked row, like "Top 10 Movies This Week", where each poster shows its position. It works for movies and TV shows alike.

- **From a source:** tick **Create as top-list** in the source's Home Screen tab.
- **By hand:** pick and order the titles yourself in the **Top-Lists** tab.
- **Badge styles:** a number badge in six colours, no number, or the **Top 10 tile**, a big outlined number beside the poster like on Netflix.
- **Customise the tile:** font, colours, position, medal colours for 1 to 3, a special look for number 1, and extras such as rank movement, weeks in the list, play count and a TOP 10 logo.
- **Badges on the real posters:** optionally put a red TOP 10 badge on each title's own poster, everywhere in Emby. It disappears when the title leaves the list.
- **Choose libraries:** take the titles from all your libraries, or only the ones you pick.
- **Show lists** share watched status and resume points with the real show, and new episodes are added on every sync.
- **No clutter:** the titles in a top-list are kept out of search and your other tag rows. The shows in it are also kept out of Favorites and More Like This.

Each top-list has its own hidden Emby library made of shortcuts. No media files are copied or moved.

> [!WARNING]
> Every user you show a top-list to gets access to its library, and can play all titles in it, even titles from libraries they can't open otherwise. Only pick users who may see everything the list can hold.

### Generated artwork

Collections, tag pages and playlists can get a poster and background drawn from their own titles, and redrawn when the titles change.

- **Styles:** Collage, Grid, Fan, Wall, Hero strip, Spotlight split and Ranked (Top 10). You can also upload your own image.
- **Customise:** tilt, rows, number of posters, darkening, and a title in your choice of font, position, size and colour. Themed fonts cover horror, Christmas, sci-fi, western, kids and romance.
- **Dynamic titles:** `{name}` and `{week}` give titles like "Top Movies for the Week 41".
- **Preview art** shows the result with your real titles before you save.

### Home Screen Tweaks

#### Continue Watching bump

You finish a season finale, and the next season arrives a year later. By then the show is buried deep in Continue Watching. With the bump on, the show jumps to the front of Continue Watching and Next Up as soon as a new episode or season is added.

- Choose whether it applies to new seasons only, or to every new episode.
- It happens once per new arrival. If the user doesn't watch, the show moves down again as usual.
- Watched status is never changed.

#### Original-language posters

Choose one or more languages, and movies and series made in them get their poster in that language, for example a Danish series its Danish poster. Season posters and episode images can follow along. The original posters are kept, so you can put back one or all of them at any time.

### Missing titles

Turn on **Show missing titles** to get a **Missing** tab with the movies and shows on your External and AI lists that are not in your library, and the episodes your shows lack.

- Browse posters or a compact list, and sort by name, year or how many lists a title is on.
- Pick one list to see what is missing from it, in the list's own order.
- Click a title for its lists, links to IMDb and TMDb, and its missing episodes.
- Export everything to JSON or CSV, once or as a file that is kept up to date.

### Safety, logs and tools

- **Protection against failed downloads:** if a list can't be downloaded, its tags and collections are kept instead of being wiped.
- **Dry run:** syncs and tasks change nothing and log what they would do.
- **Gentle mode:** while someone is watching, syncs pause briefly after their heavier changes, so playback is not held up.
- **Live logs:** follow every run from the settings page, with a clear result per source.
- **Download logs:** one zip with the plugin's 7-day log, recent runs, settings and a server snapshot. API keys are always hidden, and user names can be anonymised.
- **Cleanup tab:** see every tag, collection and playlist in Emby, and remove the ones you no longer need.
- **Backup and restore:** export settings, sources, filters, top-lists and Copy & Sync to a file, and restore any part of it.
- **Copy and paste:** move a single source or top-list to another Emby server.
- **Import collection:** let the plugin take over collections made by hand or by another plugin, without breaking links or rows.
- **Unsaved changes are kept** if you leave the page, and two admins can't overwrite each other's changes.

### When things run

| What | When |
| --- | --- |
| **Tag & Collection Sync** | Every day at 04:00. Change the time in Emby's Scheduled Tasks. |
| **Copy & Sync** (the task Home Screen Sync) | From the **Run** button. No schedule of its own until you add one in Emby's Scheduled Tasks. |
| **Schedules, Row Shuffle and rotating rows** | Checked every 15 minutes |
| **Random pick** | Checked every 15 minutes, with a new pick when the hour, day or week is over |
| **Timed runs** | At whole hours, for the sources that use them |
| **Continue Watching bump** | About 2 minutes after new episodes are added, and every 6 hours |
| **Original-language posters** | About 10 minutes after new titles are added, and once a day |

---

## 🔧 Settings reference

Every global setting, where to find it and what it does. The options on each source are described under [What each source produces](#what-each-source-produces). Click **Save Settings** after any change. Settings marked *(Advanced)* are hidden when the settings level is Basic, unless you use them.

### Settings tab → External list settings

| Setting | What it does |
| --- | --- |
| **Trakt Client ID** | Needed for every Trakt list. Create an app at [trakt.tv/oauth/applications](https://trakt.tv/oauth/applications) with Redirect URI `http://localhost` and copy the Client ID. |
| **MDBList API Key** | Needed for private MDBList lists only. Public and official lists work without it. |
| **TMDb API Read Access Token** | Needed for every TMDb list, and for the other TMDb features listed under [API keys](#api-keys-only-for-the-services-you-use). Use the long Read Access Token, not the short API Key. |
| **Country for website pages** (TMDb) | The country a page from the TMDb website is read for, such as which movies are in theatres. The default is the country in Emby's metadata settings. |
| **Max entries per list** (Trakt, MDBList, TMDb, JSON) | The most entries read from one list, however high a source's Max is. Trakt and MDBList lists are read in full by default. TMDb and JSON lists stop at 1,000. 0 = no limit. |

### Settings tab → AI Settings

Fill in only the AI you use. A cloud AI is paid per call, and a cheap, fast model is usually enough for lists. Once a key is filled in, the **Model** list is read from the service itself.

| Setting | What it does |
| --- | --- |
| **Google Gemini: API key and Model** | Key from Google AI Studio. Model e.g. `gemini-2.5-flash-lite`. |
| **OpenAI (ChatGPT): API key and Model** | Key from [platform.openai.com](https://platform.openai.com/api-keys). Model e.g. `gpt-4o-mini`. |
| **Anthropic Claude: API key and Model** | Key from [console.anthropic.com](https://console.anthropic.com). Model e.g. `claude-haiku-4-5-20251001`. |
| **Ollama (Local): URL and Model** | Free, runs on your own computer. The URL as seen from the Emby server, e.g. `http://192.168.1.100:11434`, and a model you have pulled, e.g. `llama3.2`. Experimental: local models know less about new titles. |
| **OpenAI-compatible: Add connection** | Any service that works like OpenAI's API, such as Groq, OpenRouter, Mistral, DeepSeek, LM Studio or vLLM. Give it a name, its URL, a key if it needs one, and a model. |
| **Max titles per AI list** | The AI is never asked for more titles than this. Default 1,000; 0 = no limit. |
| **Edit system prompt** *(Advanced)* | The hidden instruction sent before every AI request, telling the AI how to format its answer. Only change it if you know what you are doing; **Reset to default** puts it back. |

All key fields are hidden by default. Tick **Show** next to a field to see its value.

### Settings tab → Settings

| Setting | Default | What it does |
| --- | --- | --- |
| **Preserve tags and collections on empty result** | On | If a list comes back empty, for example because a site was down, keeps what you already have instead of removing it. |
| **Ignore titles only marked as watched** | Off | Last Played and Popular rules, and the AI's "recently watched" titles, count only real plays, not titles marked watched by hand. |
| **Real-time tagging** | On | New titles that are on your External and AI lists get their tag right away. Turn it off if your library is very large and scanned often; they are then tagged at the next sync. |
| **Schedule status** | Mark with [INACTIVE] | The title of a tag row while its source is outside its schedule. Choose **Keep title** if an Emby app still shows [INACTIVE] after the row is back. |
| **Gentle mode** | On | Syncs pause briefly after heavier changes while someone is watching. Off: every sync runs at full speed. |
| **Hide HSC libraries** | On | Keeps the libraries the plugin creates (top-lists, ranked collections) out of the sidebar, My Media and Latest. Their rows and collections still show. |
| **Show missing titles** | Off | Adds the **Missing** tab. Syncs can take longer, most of all the first one. Missing episodes need a TMDb key. |
| **Hide Live TV recordings** | Off | Keeps Live TV recordings out of Your Next Watch. If recordings are saved in the same library as other titles, everything in that library is left out. |

### Settings tab → User groups

Users you often pick together, such as Family or Kids. Every list where you pick users then has an **Add group** row: click a group to tick its users, and click it again to untick them. A group is only a shortcut, so changing it later does not change who is picked on your sources.

### Settings tab → Advanced Settings

| Setting | Default | What it does |
| --- | --- | --- |
| **Extended log** | Off | Shows source details, per-item changes, timings and errors in the log window. The downloadable log always has them. |
| **Dry Run Mode** | Off | Syncs and tasks change nothing and log what they would do. Buttons you click yourself, such as Save and Delete, still work. Remember to switch it off again. |
| **Log missing movies and shows** | Off | Lists per source the titles from your External and AI lists that are not in your library, with their IMDb id. |
| **Prioritize high quality** | Off | When you have the same movie more than once, collections, playlists and top-lists use the best copy: highest resolution, then Dolby Vision or HDR, then bitrate. Users who can't open the library with the best copy may not see the movie in collections and playlists. |
| **Show collections on top-list items** | Off | Adds top-list movies to the same collections as the originals, so "Included in &lt;collection&gt;" also shows when a movie is opened from a top-list. |
| **Merge top-list movies** *(Advanced)* | On | Links each movie in a top-list to your own movie as an extra version, so it shows only once in Emby. Off: the version list shows only your own files, but the movie can show more than once, for example in Favorites and on genre pages. |
| **Version name for top-list movies** *(Advanced)* | Empty | What the top-list's copy of a movie is called in Emby's version list. `{quality} - top-list` gives "4K - top-list". Variables: `{title}`, `{year}`, `{quality}`, `{hdr}`, `{video}`, `{audio}`, `{list}`. Empty = title and year. |
| **Keep top-list shows out of More Like This** *(Advanced)* | On | Stops the shows in a top-list from showing up as extra shows under More Like This and on genre pages. Their own page then shows no genres or studio. |
| **Keep top-list shows out of Favorites** *(Advanced)* | On | A favourite show or episode shows once under Favorites, not once more for each top-list it is on. |
| **Copy & paste sources** | Off | Shows **Copy** on sources and top-lists, and the **Paste source** and **Paste top-list** buttons, to move them to another server. |
| **Import collection** | Off | Shows the **Import collection** button, to let the plugin take over collections that already exist in Emby. |
| **Ranked collections, movies only (experimental)** | Off | Shows **Keep the list order** on every source's Collection tab, so a collection can open in list order. Adds a hidden library per ranked collection. |
| **Show Advanced badges** | On | Marks the settings that Basic hides with an "Advanced" badge. |

### Settings tab → Backup & Restore

| Setting | What it does |
| --- | --- |
| **Download Backup** | Saves the parts you pick to a JSON file: general settings, API keys, sources, saved filters, top-lists and Copy & Sync. A backup with API keys holds them in plain text, so keep it private. |
| **Restore Backup** | Restores the parts you pick from a backup. Each part replaces the current one. Tags, collections, playlists and artwork are not in the backup; the next sync rebuilds them. |

### Home Screen tab → Copy & Sync

| Setting | What it does |
| --- | --- |
| **Enable Home Screen sync** | Turns Copy & Sync on. When off, it never runs, not even from **Run**. |
| **Add profile** | Each profile has its own source user and its own users to copy to. A user can only get their home screen from one profile. |
| **Source user** | The user whose home screen is copied. Set up their home screen in Emby first. |
| **Also copy library order** | Also copies the order of the libraries in the sidebar. |
| **What to copy** | **Everything (replaces the home screen)** or **Selected rows only**. |
| **Keep each user's own rows** | On by default. Rows from sources and top-lists the user is selected on stay, even when the source user doesn't have them. Off: an exact copy. |
| **Also add users to the sources and top-lists of copied rows** *(Advanced)* | Off by default. Adds the users to the source or top-list behind each copied row, so the nightly sync keeps the row updated and they get their own playlists. Without it, a top-list row only goes to users already on that list. |
| **Copy to** | The users who get the copy. |

### Home Screen tab → Row Shuffle

| Setting | What it does |
| --- | --- |
| **Rows** | The rows that take turns, at least two. Only rows the plugin makes can be picked, and a row can only be in one set. The order in the list is the start order. |
| **Rolling / Random** | How the rows change places. |
| **Change every** | Hour, day, week or a number of days. The change happens on the full hour or at midnight, server time, and shows within 15 minutes. |

Switch a set off or delete it, and its rows go back to the start order.

### Home Screen tab → Home Screen Tweaks

**Continue Watching**

| Setting | What it does |
| --- | --- |
| **Bump series with new episodes to the front of Continue Watching** | Turns the Continue Watching bump on. |
| **Bump when** | **Any new episode arrives**, or only when **A new season arrives**. |
| **All users / chosen users** | Who gets the bump. **All users** also covers users added later. |

The bump only applies to series a user watched up to the end, with no skipped episodes. A series hidden from Continue Watching stays hidden.

**Original-language posters**

| Setting | What it does |
| --- | --- |
| **Use original-language posters** | A movie or series made in one of the chosen languages gets its poster in that language. Needs a TMDb key. Turned off, the next run puts the original posters back. |
| **Languages** | The original languages to change. A title in the library's own image language is never changed, so an English series keeps its English poster. |
| **Movie / Series / Season posters / Episode images** | What to change. Seasons and episodes follow their series. Episode images rarely have a language, so most episodes keep theirs. |
| **Restore / Restore all** | Puts the original poster back. **Restore** on one title also leaves that title alone from then on. **Restore all** also turns the feature off. |

The posters come from Emby's own image sources (TheMovieDb, TheTVDB, FanArt). A title is only changed when a poster in exactly its language exists.

> [!NOTE]
> This changes the poster in your library, for all users. The poster it replaced is kept.

### Run and Logs

The **Run** button sits at the bottom right of the page, next to **Save Settings**. **Logs** is at the top.

| Control | What it does |
| --- | --- |
| **Run → Full sync** | Syncs all sources, then runs Copy & Sync if it is on. |
| **Run → Sync tags and collections** | Syncs every active source: tags, collections, playlists, home rows and top-lists. This is what runs every night. |
| **Run → Sync home screen** | Runs Copy & Sync only. |
| **Run → Other** | **Random pick**, **Original-language posters**, **Bump Continue Watching**, **Sync top-list rows** and **Merge top-list versions**. You rarely need these, since the plugin does the work by itself. |
| **Run Group** (on a source or top-list) | Syncs just that one. |
| **Logs** | The latest run of each kind: Tag & Collections, Home Screen, Top-list and Posters, with ✔ / ⚠ / ✖ per step. **Warnings & errors only** filters the view. |
| **Download logs** | One zip for troubleshooting. Tick **Anonymise user names** to replace names with User 1, User 2 and so on. |

---

## 📸 Screenshots

<details>
<summary><b>Click to view screenshots</b></summary>

### Sources

**All your sources at a glance**
<img width="1440" alt="All your sources at a glance" src="docs/images/sources.png" />

**Choosing a source type**
<img width="901" alt="Choosing a source type" src="docs/images/source-types.png" />

**Setting up an external list**
<img width="901" alt="Setting up an external list" src="docs/images/external-list.png" />

**Testing an external list against your library**
<img width="1440" alt="Testing an external list against your library" src="docs/images/source-test.png" />

**Writing an AI list**
<img width="901" alt="Writing an AI list" src="docs/images/ai-list.png" />

**Building a Smart Playlist from rules**
<img width="901" alt="Building a Smart Playlist from rules" src="docs/images/smart-playlist.png" />

**One row that rotates between collections**
<img width="901" alt="One row that rotates between collections" src="docs/images/rotating.png" />

### Collections and scheduling

**Collection settings and generated artwork**
<img width="883" alt="Collection settings and generated artwork" src="docs/images/collection.png" />

**Customising a generated poster**
<img width="1440" alt="Customising a generated poster" src="docs/images/customise-poster.png" />

**A seasonal schedule**
<img width="883" alt="A seasonal schedule" src="docs/images/schedule.png" />

### Home screen

**Turning a source into a home screen row**
<img width="901" alt="Turning a source into a home screen row" src="docs/images/home-row.png" />

**Managing a user's home screen rows**
<img width="1440" alt="Managing a user's home screen rows" src="docs/images/manage-rows.png" />

**Rows that take turns with Row Shuffle**
<img width="898" alt="Rows that take turns with Row Shuffle" src="docs/images/row-shuffle.png" />

**Copying a home screen to other users**
<img width="853" alt="Copying a home screen to other users" src="docs/images/copy-and-sync.png" />

**Original-language posters**
<img width="1440" alt="Original-language posters" src="docs/images/original-language-posters.png" />

### Top-lists

**The Top-Lists tab**
<img width="1440" alt="The Top-Lists tab" src="docs/images/top-lists.png" />

**Making a top-list from a source**
<img width="883" alt="Making a top-list from a source" src="docs/images/top-list-settings.png" />

**Customising the Top 10 tile**
<img width="1440" alt="Customising the Top 10 tile" src="docs/images/top-10-tile.png" />

### Tools

**The Missing tab**
<img width="1440" alt="The Missing tab" src="docs/images/missing.png" />

**The Cleanup tab**
<img width="1440" alt="The Cleanup tab" src="docs/images/cleanup.png" />

</details>

---

## 🛟 Help and troubleshooting

The plugin has a full **Setup Guide** built in: click **Help** at the top of the settings page. There you also find **Quick Start**, the **Tour** and links to [community guides](https://github.com/soderlund91/HomeScreenCompanion/wiki/Community-guides). If something doesn't work, start with **Logs**, which show per source how many titles the list had, how many were found and why anything was skipped.

**Common fixes**

- **The row doesn't show:** check that the source is active and inside its schedule, the user is ticked, and a sync has run since you saved. Then refresh the Emby app.
- **Fewer titles than expected:** the missing titles aren't in your library, or lack an IMDb id in Emby. **Preview** lists them.
- **A list came back empty:** the log says why, usually a missing key or a private list. Keep **Preserve tags and collections on empty result** on, so the old titles stay until the list works again.
- **An app still shows an old row title:** some Emby apps keep row titles until they are restarted. If it happens with **[INACTIVE]**, set **Schedule status** to **Keep title**.
- **Copied home screens don't update:** Copy & Sync is not part of the nightly sync. See [Copy & Sync](#copy--sync).
- **Syncs are slow:** long top-lists take the most time, TV shows most of all. Lower **Max titles for top-list**.
- **Nothing changes:** check that Dry Run Mode is off.

**Reporting a bug:** click **Report bug** in the plugin. Open an issue on [GitHub](../../issues) or post in the [Emby forum thread](https://emby.media/community/topic/146080-plugin-home-screen-companion/), and attach the zip from **Download logs**. Do it soon after the problem, since the log keeps 7 days.

---

## 📄 License and disclaimer

Released under the license in [LICENSE](LICENSE).

*This plugin is not affiliated with Emby, Trakt, MDBList, TMDb, OpenAI, Google, Anthropic or Ollama. It is largely written with AI assistance and tested on my own servers. Use it at your own risk.*

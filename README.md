# FLAC/MP3 Playlist Downloader

An automated, multithreaded Python script that reads track names from text playlists, searches The Pirate Bay (via APIBay), and uses a local qBittorrent instance to download the highest-seeded audio files. 

It is designed to be highly robust, prioritizing lossless FLAC files and automatically falling back to MP3s if no FLACs are available.

## ✨ Features
* 🎶 **Smart Format Fallback:** Automatically attempts to fetch lossless FLAC first, falling back to MP3 if none are found.
* ⚡ **Concurrent Downloading:** Processes up to 10 tracks simultaneously using thread pools to fully saturate your network speed.
* 🧠 **Stateful Auto-Resume:** Tracks successfully downloaded (and permanently failed) songs. If stopped, it instantly fast-forwards and skips completed tracks on the next run.
* 🧹 **Auto-Cleanup:** Extracts the exact audio files, deletes junk NFO/JPG files, and automatically cleans up aborted "orphan" torrents from qBittorrent on startup.
* 🛡️ **Rate-Limit Safe:** Safely locks API requests to prevent bans while allowing downloads to occur asynchronously.

## 🛠️ Prerequisites
1. **Python 3.10+**
2. **qBittorrent:** Must be running on your computer with the **Web UI enabled**.
   * *To enable:* Open qBittorrent -> `Tools` -> `Options` -> `Web UI`. Check "Web User Interface (Remote control)".
   * By default, the script looks for port `8080` and the credentials `admin` / `adminadmin`. (If yours are different, just edit the variables at the very top of `downloader.py`).
3. **Python Packages:** Install the required dependencies using pip:
   ```bash
   pip install requests qbittorrent-api
   ```

## 📝 Playlist Format
The script accepts standard `.txt` files. Just list one track per line. For best results, use the format `Artist - Song Name`.
```text
Laufey - From The Start
bôa - Duvet
HYBS - Tip Toe
```

## 🚀 How to Use
1. Open qBittorrent and let it run in the background.
2. Run the script:
   ```bash
   python downloader.py
   ```
3. The script is fully interactive. It will prompt you for:
   * **Playlist Path:** You can drag and drop a single `.txt` file into the terminal, or provide a folder path containing multiple `.txt` files.
   * **Destination Folder:** Where you want your audio files to be saved.
4. Press `ENTER` to verify qBittorrent is running, and the script will take care of the rest!

## 🛑 Controls (Graceful Stopping)
If you need to go to sleep or stop the script mid-way:

* **Graceful Stop (Press `Ctrl+C` ONCE):** The script will immediately stop searching for new songs. However, it will patiently wait for the tracks that are *currently* downloading to hit 100%, save your progress, and exit safely. 
* **Force Quit (Press `Ctrl+C` TWICE):** Instantly kills the script and abandons all active downloads. (Don't worry—the auto-cleanup feature will wipe those incomplete torrents away the next time you run the script).

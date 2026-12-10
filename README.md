🌐 **Language:** **English** | [Português (Brasil)](README.pt-BR.md)

# WhatsApp Android Merger

Merge two decrypted Android WhatsApp `msgstore.db` databases (`.crypt15`) into a single, chronologically ordered database with full-text search, media path mapping, and `@lid` ↔ `@s.whatsapp.net` contact unification — **no root required**.

---

## Why This Exists

This project was born from a very real problem: **retiring an old SIM card / phone number without losing years of chat history** when moving to a different WhatsApp account or number.

If you have been running two WhatsApp accounts side by side (for example, WhatsApp Normal + WhatsApp Business, Dual Messenger, or Secure Folder) and want to consolidate everything into one primary app without rooting your phone or trusting sketchy paid desktop tools, WhatsApp does not offer an official "merge two histories" feature.

Fortunately, WhatsApp Android lets you enable an official **64-digit end-to-end encrypted local backup**. Combined with open-source decryption/re-encryption (`wa-crypt-tools`) and this merger script, you can combine both histories cleanly on your PC and restore the unified backup offline.

---

## Supported Scenarios

| Source (`--source`) | Target (`--target`) | Typical Use Case | `--media-mode` | Status |
| :--- | :--- | :--- | :--- | :--- |
| **WhatsApp Normal** | **WhatsApp Business** | Migrating personal SIM history into Business | `auto` → `to-business` | **Production-tested (500k+ messages)** |
| **WhatsApp Business** | **WhatsApp Normal** | Moving Business history back into standard WhatsApp | `auto` → `to-normal` | Supported |
| **WhatsApp Normal** | **WhatsApp Normal** | Consolidating Samsung Dual Messenger, Secure Folder, Dual Space, or retiring an old SIM | `auto` → `none` | Supported |
| **WhatsApp Business** | **WhatsApp Business** | Consolidating cloned Business apps or dual Business accounts | `auto` → `none` | Supported |

---

## How It Works Under the Hood

1. **Identity & Contact Unification (`@lid` ↔ `@s.whatsapp.net`):**
   Modern WhatsApp databases store contacts using both phone-number JIDs (`<phone>@s.whatsapp.net`) and Linked IDs (`<id>@lid`). The script inspects `jid_map` and `chat.account_jid_row_id` across both databases so conversations with the same person are merged into a single chat instead of duplicated.
2. **Column-Name Schema Union:**
   Tables are matched column-by-column by name (`common_cols`), rather than assuming identical column counts or positions across Normal and Business builds.
3. **Deduplication & Optional Overlap Tagging:**
   Messages already present in `--target` (matched by `(chat_row_id, from_me, key_id)`) are skipped. When `--overlap-tag` is provided (e.g. `"[OLD] "`), imported messages and media captions occurring on the same local calendar day as target messages in the same chat get prefixed so you can tell which account sent them.
4. **Global Chronological `sort_id` & Chat Pointers:**
   WhatsApp orders messages by `sort_id`, not just `timestamp`. After importing messages and 60+ satellite tables (media, quoted replies, reactions, polls, vCards, call logs, receipts, threads, groups, newsletters), `sort_id` is recomputed globally by `(timestamp, _id)` and every `chat` row's last-message and read pointers are updated.
5. **Safe Trigger Handling:**
   Databases (especially WhatsApp Normal) may contain SQLite `triggers` on `message`, `chat`, or FTS tables. The script saves all trigger definitions from `--target` in memory, drops them temporarily during bulk inserts, and recreates them intact before FTS4 optimization and `PRAGMA integrity_check`.
6. **Full-Text Search (FTS4) Rebuild & Optimize:**
   Remaps `message_ftsv2` and `message_newsletter_fts` document IDs and base36 `fts_jid` tokens, then runs `optimize` and `integrity-check` on the FTS4 virtual tables.
7. **Media Path Mapping:**
   Automatically rewrites `Media/WhatsApp <Type>/` ↔ `Media/WhatsApp Business <Type>/` paths in `message_media`, `message_quoted_media`, `sticker_audio_media`, and `media_refs` when `--media-mode auto` detects Normal ↔ Business.

---

## Step-by-Step Guide

> [!CAUTION]
> **Always keep an untouched backup copy** of your original `.crypt15` files, 64-digit keys, and `Media/` folders in a separate safe directory before running any command. Never work directly on your only copy.

### Prerequisites

- Python **3.10+**
- [`wa-crypt-tools`](https://github.com/ElDavoo/wa-crypt-tools) installed:

```bash
pip install -r requirements.txt
```

### Step 1: Enable the 64-Digit Key & Create Local Backups

On **both** WhatsApp apps (source and target) on your Android device:

1. Open **Settings → Chats → Chat backup → End-to-end encrypted backup**.
2. Turn it **On** and choose **Use 64-digit encryption key instead**.
3. Write down or securely copy each app's 64-digit hex key (`<SOURCE_64_HEX_KEY>` and `<TARGET_64_HEX_KEY>`).
4. Tap **Back Up** so each app writes an up-to-date local `msgstore.db.crypt15`.
5. Copy the `Databases/msgstore.db.crypt15` file and the `Media/` folder from each app to your PC, keeping them in separate folders (e.g., `backup_source/` and `backup_target/`):
   - **WhatsApp Normal:** `Android/media/com.whatsapp/WhatsApp/`
   - **WhatsApp Business:** `Android/media/com.whatsapp.w4b/WhatsApp Business/`
   - *(Cloned apps such as Dual Messenger / Secure Folder / Dual Space store their own `Android/media/` folder inside their respective user/profile storage.)*

> [!IMPORTANT]
> Make a read-only archive copy of `backup_source/` and `backup_target/` before continuing.

### Step 2: Decrypt Both Databases with `wa-crypt-tools`

Run `wadecrypt` using each database's own 64-digit key:

```bash
mkdir -p work

wadecrypt <SOURCE_64_HEX_KEY> backup_source/Databases/msgstore.db.crypt15 work/source.db
wadecrypt <TARGET_64_HEX_KEY> backup_target/Databases/msgstore.db.crypt15 work/target.db
```

*(Optional)* Inspect schema differences, triggers, and chat overlap before merging:

```bash
python inspect_schemas.py --source work/source.db --target work/target.db --output work/schema_report.txt
```

### Step 3: Merge the Databases

Run `merge_whatsapp.py`:

```bash
python merge_whatsapp.py \
  --source work/source.db \
  --target work/target.db \
  --output work/merged.db \
  --stats-json work/merge_stats.json
```

Optional flags:

- Tag messages from `--source` on overlapping local calendar days (useful if both accounts talked in the same chats on the same days):

```bash
python merge_whatsapp.py \
  --source work/source.db \
  --target work/target.db \
  --output work/merged.db \
  --overlap-tag "[OLD] " \
  --timezone-offset -3
```

- Override automatic media path detection if needed (`auto`, `to-business`, `to-normal`, `none`):

```bash
python merge_whatsapp.py \
  --source work/source.db \
  --target work/target.db \
  --output work/merged.db \
  --media-mode to-business
```

Wait for `PRAGMA integrity_check` and `PRAGMA foreign_key_check` to complete with `Integrity check: ok`.

### Step 4: Re-Encrypt with `waencrypt --reference`

Re-encrypt `work/merged.db` using the **target** app's 64-digit key **and** the target app's original `msgstore.db.crypt15` as `--reference`:

```bash
mkdir -p output

waencrypt --reference backup_target/Databases/msgstore.db.crypt15 \
  <TARGET_64_HEX_KEY> work/merged.db output/msgstore.db.crypt15
```

> [!NOTE]
> Passing `--reference` is essential: it preserves the exact protobuf header, key version, and metadata expected by the target WhatsApp installation during local restore.

### Step 5: Merge `Media/` Folders & Restore Offline in Airplane Mode

1. **Merge `Media/` folders on your PC or phone:**
   - Copy all files from `backup_source/Media/` into `backup_target/Media/` (without deleting target files).
   - If merging **Normal → Business**, rename or copy each folder into its Business counterpart (`WhatsApp Images` → `WhatsApp Business Images`, `WhatsApp Video` → `WhatsApp Business Video`, `WhatsApp Voice Notes` → `WhatsApp Business Voice Notes`, `WhatsApp Audio` → `WhatsApp Business Audio`, `WhatsApp Documents` → `WhatsApp Business Documents`, `WhatsApp Stickers` → `WhatsApp Business Stickers`, `WhatsApp Animated Gifs` → `WhatsApp Business Animated Gifs`, `WhatsApp Video Notes` → `WhatsApp Business Video Notes`).
   - If merging **Business → Normal**, do the reverse (`WhatsApp Business <Type>` → `WhatsApp <Type>`).
   - If merging **Normal → Normal** or **Business → Business**, keep the folder names as they are.

2. **Prepare the target app on your Android phone:**
   > [!WARNING]
   > **Critical warning for Dual App / Normal + Business setups:** Before restoring on the target app, **disable, clear app data, or uninstall the secondary WhatsApp app** (or move/rename its local `Android/media/` folder off the phone). Otherwise, WhatsApp Business may detect the other WhatsApp installation on the device and trigger an **automatic direct account migration** instead of letting you restore your merged local `.crypt15` backup.

3. **Place files and restore:**
   - Clear data / reinstall the target WhatsApp app (do **not** open it yet).
   - Copy `output/msgstore.db.crypt15` into the target app's `Databases/` folder (removing any older `msgstore.db.crypt*` files from that folder so only your merged backup is present) and copy the merged `Media/` folder alongside it.
   - Open the target WhatsApp app, grant storage/media permissions, and verify your target phone number via SMS/call.
   - To ensure WhatsApp restores from the **local** backup instead of fetching an older/incomplete cloud backup from Google Drive, enable **Airplane Mode** (or disable Wi-Fi and mobile data) right as it moves to the backup lookup / restore step (or ensure no Google Drive backup is linked).
   - When prompted, choose **Restore** from local backup and enter `<TARGET_64_HEX_KEY>` when asked for your 64-digit encryption key.
   - Once all messages and chats finish loading, disable Airplane Mode and re-enable backups if desired.

---

## CLI Reference

### `merge_whatsapp.py`

| Flag | Required | Default | Description |
| :--- | :---: | :--- | :--- |
| `--source` | Yes | — | Path to decrypted source `msgstore.db` (opened read-only) |
| `--target` | Yes | — | Path to decrypted target `msgstore.db` (copied to `--output`) |
| `--output` | Yes | — | Destination path for the merged `.db` |
| `--overlap-tag` | No | `None` | Optional prefix added to imported messages/captions on overlapping local days (e.g. `"[OLD] "`) |
| `--timezone-offset` | No | `-3` | UTC offset in hours for local calendar-day overlap detection |
| `--media-mode` | No | `auto` | Media path mapping mode: `auto`, `to-business`, `to-normal`, or `none` |
| `--stats-json` | No | `None` | Optional path to save a JSON summary of merge statistics |

### `inspect_schemas.py`

| Flag | Required | Default | Description |
| :--- | :---: | :--- | :--- |
| `--source` | Yes | — | Path to decrypted source `msgstore.db` (read-only) |
| `--target` | Yes | — | Path to decrypted target `msgstore.db` (read-only) |
| `--output` | No | `None` | Optional output file path for the report (prints to stdout if omitted) |

---

## Disclaimer & License

- **Always keep untouched backups** of your original databases, keys, and media before running any operation. You are solely responsible for your data.
- This project is independent open-source software and is **not affiliated with, endorsed by, or sponsored by WhatsApp LLC or Meta Platforms, Inc.**
- Released under the [MIT License](LICENSE).
- Developed with AI assistance (Gemini / Antigravity) and production-tested on real Android backups.

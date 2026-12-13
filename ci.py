"""
CIRROPLAY BOT - Bản hoàn chỉnh không lỗi
Tính năng: Auto Menu lệnh, Nút nhắn riêng ở Group, Lệnh /xoacode, Tự động nhận diện Tier.
"""
import os, asyncio, logging, re, base64, signal, threading, html, sqlite3
from datetime import datetime, timezone
from http.server import HTTPServer, BaseHTTPRequestHandler
import aiosqlite, httpx
from aiogram import Bot, Dispatcher, Router, BaseMiddleware
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton
from aiogram.types import BotCommand, BotCommandScopeChat
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest

# ══════════════ ENV VARS ══════════════
BOT_TOKEN       = os.getenv("BOT_TOKEN", "").strip()
GITHUB_TOKEN    = os.getenv("GITHUB_TOKEN", "").strip()
GITHUB_BRANCH   = os.getenv("GITHUB_BRANCH", "main").strip() or "main"
GITHUB_DB_PATH  = os.getenv("GITHUB_DB_PATH", "bot.db").strip("/ ").strip() or "bot.db"
GITHUB_REPO     = os.getenv("GITHUB_REPO", "").strip("/ ").strip()
ADMIN_IDS_STR   = os.getenv("ADMIN_IDS", "").strip()
ADMIN_IDS       = [int(x.strip()) for x in ADMIN_IDS_STR.split(",") if x.strip().isdigit()]

if not BOT_TOKEN:
    raise SystemExit("❌ Missing BOT_TOKEN env var")

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")

DB_PATH = "bot.db"
CODE_TIERS = {
    "3H": {"cost": 3, "emoji": "⏳"},
    "6H": {"cost": 4, "emoji": "⏱️"}, 
    "12H": {"cost": 5, "emoji": "🕐"}, 
    "24H": {"cost": 10, "emoji": "📅"}
}
CODE_PATTERN = re.compile(r'Basic-[a-zA-Z0-9]+-(\d+H)-[a-zA-Z0-9]+', re.IGNORECASE)
LANG_NAMES = {"en": "English", "vi": "Tiếng Việt", "zh": "简体中文"}

# ══════════════ HEALTH SERVER ══════════════
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"OK")
    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
    def log_message(self, format, *args): pass

def start_health_server():
    port = int(os.environ.get("PORT", 10000))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logging.info(f"Health server running on port {port}")

# ══════════════ GITHUB SYNC ══════════════
_sync_dirty = False
_sync_lock = None
SQLITE_MAGIC = b"SQLite format 3\x00"

def get_sync_lock():
    global _sync_lock
    if _sync_lock is None: _sync_lock = asyncio.Lock()
    return _sync_lock

def mark_dirty():
    global _sync_dirty
    _sync_dirty = True

def _gh_url(): return f"https://api.github.com/repos/{GITHUB_REPO}/contents/{GITHUB_DB_PATH}"
def _gh_headers(raw: bool = False):
    accept = "application/vnd.github.raw+json" if raw else "application/vnd.github+json"
    return {"Authorization": f"Bearer {GITHUB_TOKEN}", "Accept": accept, "X-GitHub-Api-Version": "2022-11-28"}

async def github_download_db() -> str:
    if not GITHUB_TOKEN or not GITHUB_REPO: return "disabled"
    for attempt in range(1, 4):
        try:
            async with httpx.AsyncClient(timeout=30) as c:
                r = await c.get(_gh_url(), headers=_gh_headers(raw=True), params={"ref": GITHUB_BRANCH})
            if r.status_code == 200:
                content = r.content
                if not content.startswith(SQLITE_MAGIC): return "error"
                with open(DB_PATH, "wb") as f: f.write(content)
                logging.info(f"✓ Downloaded DB from GitHub ({len(content)} bytes)")
                return "ok"
            if r.status_code == 404:
                logging.info("ℹ️ GitHub 404: chưa có DB. Starting fresh.")
                return "missing"
        except Exception as e: logging.error(f"Download error: {e}")
        await asyncio.sleep(2 * attempt)
    return "error"

def _snapshot_db(dst_path: str):
    src = sqlite3.connect(DB_PATH)
    try:
        dst = sqlite3.connect(dst_path)
        try: src.backup(dst)
        finally: dst.close()
    finally: src.close()

async def github_upload_db():
    if not GITHUB_TOKEN or not GITHUB_REPO or not os.path.exists(DB_PATH): return False
    snap_path = DB_PATH + ".snap"
    try:
        await asyncio.to_thread(_snapshot_db, snap_path)
        with open(snap_path, "rb") as f: content = base64.b64encode(f.read()).decode()
        async with httpx.AsyncClient(timeout=60) as c:
            r = await c.get(_gh_url(), headers=_gh_headers(), params={"ref": GITHUB_BRANCH})
            sha = r.json().get("sha") if r.status_code == 200 else (None if r.status_code == 404 else None)
            if r.status_code not in (200, 404): return False
            stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            payload = {"message": f"sync {stamp}", "content": content, "branch": GITHUB_BRANCH}
            if sha: payload["sha"] = sha
            r = await c.put(_gh_url(), headers=_gh_headers(), json=payload)
        if r.status_code in (200, 201): return True
        logging.error(f"Upload failed: {r.status_code} {r.text[:200]}")
        return False
    except Exception as e:
        logging.error(f"Upload error: {e}")
        return False
    finally:
        try: os.remove(snap_path)
        except OSError: pass

async def sync_loop():
    global _sync_dirty
    while True:
        try:
            await asyncio.sleep(15)
            if not _sync_dirty: continue
            async with get_sync_lock():
                if not _sync_dirty: continue
                _sync_dirty = False
                try: ok = await github_upload_db()
                except BaseException:
                    _sync_dirty = True
                    raise
                if not ok: _sync_dirty = True
        except asyncio.CancelledError: break
        except Exception as e: logging.error(f"Sync loop error: {e}")

# ══════════════ DB INIT ══════════════
async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""CREATE TABLE IF NOT EXISTS users (user_id INTEGER PRIMARY KEY, username TEXT, full_name TEXT, referrer_id INTEGER, ref_counted INTEGER DEFAULT 0, ref_locked INTEGER DEFAULT 0, ref_count INTEGER DEFAULT 0, gifted_refs INTEGER DEFAULT 0, rewarded INTEGER DEFAULT 0, language TEXT, points INTEGER DEFAULT 0, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, admin_deducted INTEGER DEFAULT 0)""")
        await db.execute("""CREATE TABLE IF NOT EXISTS codes (id INTEGER PRIMARY KEY AUTOINCREMENT, code TEXT UNIQUE NOT NULL, tier TEXT NOT NULL, is_used INTEGER DEFAULT 0, used_by INTEGER, used_at TIMESTAMP, uploaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        await db.execute("""CREATE TABLE IF NOT EXISTS redemptions (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, code_id INTEGER NOT NULL, tier TEXT NOT NULL, cost INTEGER NOT NULL, redeemed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        await db.execute("""CREATE TABLE IF NOT EXISTS config (key TEXT PRIMARY KEY, value TEXT)""")
        await db.execute("""CREATE TABLE IF NOT EXISTS required_groups (id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL UNIQUE, link TEXT, title TEXT, added_by INTEGER, added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        await db.execute("""CREATE TABLE IF NOT EXISTS admins (user_id INTEGER PRIMARY KEY, added_by INTEGER, added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        
        async with db.execute("PRAGMA table_info(users)") as cur:
            cols = {r[1] for r in await cur.fetchall()}
        for col, ddl in [("language", "ALTER TABLE users ADD COLUMN language TEXT"), ("ref_counted", "ALTER TABLE users ADD COLUMN ref_counted INTEGER DEFAULT 0"), ("ref_locked", "ALTER TABLE users ADD COLUMN ref_locked INTEGER DEFAULT 0"), ("points", "ALTER TABLE users ADD COLUMN points INTEGER DEFAULT 0"), ("gifted_refs", "ALTER TABLE users ADD COLUMN gifted_refs INTEGER DEFAULT 0"), ("ref_count", "ALTER TABLE users ADD COLUMN ref_count INTEGER DEFAULT 0"), ("rewarded", "ALTER TABLE users ADD COLUMN rewarded INTEGER DEFAULT 0"), ("created_at", "ALTER TABLE users ADD COLUMN created_at TIMESTAMP"), ("admin_deducted", "ALTER TABLE users ADD COLUMN admin_deducted INTEGER DEFAULT 0")]:
            if col not in cols: await db.execute(ddl)
        if "points" not in cols: await db.execute("UPDATE users SET points=ref_count WHERE ref_count>0")
        await db.execute("UPDATE users SET created_at=CURRENT_TIMESTAMP WHERE created_at IS NULL")
        await db.execute("UPDATE users SET ref_locked=1 WHERE ref_counted=1 AND ref_locked=0")
        await db.commit()
        
        async with db.execute("SELECT key, value FROM config WHERE key LIKE 'tier_cost:%'") as cur:
            overrides = await cur.fetchall()
    for key, value in overrides:
        tier_key = key.split(":", 1)[1]
        if tier_key in CODE_TIERS:
            try: CODE_TIERS[tier_key]["cost"] = int(value)
            except ValueError: pass

def ensure_tier_exists(tier_name):
    tier_name = tier_name.upper()
    if tier_name not in CODE_TIERS:
        try: hours = int(tier_name.replace("H", ""))
        except: hours = 5
        cost = hours if hours > 0 else 5
        emoji = "⏳" if hours == 3 else "⏱️" if hours == 6 else "🕐" if hours == 12 else "📅" if hours == 24 else "🎫"
        CODE_TIERS[tier_name] = {"cost": cost, "emoji": emoji}

# ══════════════ I18N ══════════════
T = {
"vi": {
 "choose_language":"🌐 <b>Vui lòng chọn ngôn ngữ / Please choose your language:</b>",
 "language_set":"✅ Đã chọn ngôn ngữ: <b>{name}</b>",
 "language_changed":"✅ Đã đổi ngôn ngữ sang: <b>{name}</b>",
 "welcome_new":"👋 <b>Chào mừng {name} đến với hệ thống nhận Code VIP!</b> 🎁\n\nTại đây, bạn có thể nhận các mã code miễn phí bằng cách mời bạn bè tham gia nhóm.\n\n👉 Hãy bấm /mylink để lấy link mời bạn bè ngay nhé!",
 "invited_by":"🎯 Bạn được mời bởi: <b>{name}</b>",
 "need_join":"⚠️ <b>BẠN CẦN THAM GIA NHÓM/KÊNH TRƯỚC KHI DÙNG BOT.</b>",
 "multi_groups":"📋 Bạn phải tham gia <b>{count}</b> nhóm/kênh dưới đây:",
 "how_it_works_short":"Sau khi tham gia đủ, bấm ✅ để xác minh.",
 "joined_btn":"✅ Tôi đã tham gia tất cả",
 "already_registered":"👋 <b>Chào mừng trở lại!</b>\n\nBạn muốn nhận code free? Hãy mời thêm bạn bè nhé!\n\n📌 /mylink - Lấy link đi mời\n📊 /stats - Kho code & Điểm của bạn\n👥 /myrefs - Danh sách người đã mời\n🌐 /language - Đổi ngôn ngữ\n❓ /help - Xem lại hướng dẫn",
 "commands_list":"📌 /mylink - Lấy link đi mời\n📊 /stats - Kho code & Điểm của bạn\n👥 /myrefs - Danh sách người đã mời\n🌐 /language - Đổi ngôn ngữ\n❓ /help - Xem lại hướng dẫn",
 "check_join_not_member":"❌ Bạn chưa tham gia đủ nhóm/kênh, không thể xác minh!",
 "check_join_success":"✅ <b>Xác nhận thành công! Bạn đã có thể dùng bot.</b>\n\n👉 Bấm /mylink để lấy link mời bạn bè và nhận điểm đổi code ngay!",
 "check_join_ok":"Thành công!",
 "mylink":"🔗 <b>Link mời của bạn:</b>\n<code>{link}</code>\n\n📋 <b>Cách nhận điểm (1 điểm/người):</b>\n1. Gửi link này cho bạn bè.\n2. Bạn bè bấm vào link, tham gia nhóm.\n3. Bạn bè nhắn tin cho bot.\n\n💰 Điểm dùng để đổi code. Bấm /stats để xem kho code nhé!",
 "stats_header":"📊 <b>THỐNG KÊ CỦA BẠN</b>",
 "stats_total":"👥 Tổng số người đã mời: <b>{total}</b>",
 "stats_valid":"✅ Đã tham gia hợp lệ: <b>{valid}</b> (Đã cộng điểm)",
 "stats_pending":"⏳ Chưa tham gia/xác minh: <b>{pending}</b>",
 "stats_gifted":"🎁 Điểm Admin tặng: <b>{gifted}</b>",
 "stats_points":"💰 <b>ĐIỂM HIỆN CÓ: {points}</b>",
 "stats_rewards":"🎁 <b>CỬA HÀNG ĐỔI CODE:</b>",
 "not_registered":"Bạn chưa đăng ký. Vui lòng gõ /start",
 "redeem_success":"🎁 <b>ĐỔI CODE THÀNH CÔNG!</b>\n\nMã code của bạn: <code>{code}</code>\nLoại: <b>{tier}</b>\n\n💰 Điểm còn lại: <b>{points}</b>",
 "no_codes_left":"😔 Đã <b>hết code {tier}</b>, vui lòng chọn loại code khác!",
 "not_enough_points":"❌ Bạn không đủ điểm! Cần <b>{need}</b> điểm (hiện có {have}). Hãy mời thêm bạn bè nhé!",
 "help":"📖 <b>HƯỚNG DẪN SỬ DỤNG BOT</b>\n\n🔒 <b>Điều kiện:</b> Phải tham gia nhóm mới dùng được bot.\n\n💰 <b>Cách nhận điểm:</b>\nMời 1 người bạn tham gia nhóm và nhắn tin cho bot => Bạn được +1 điểm.\n\n🎁 <b>Cách đổi code:</b>\nDùng lệnh /stats để xem điểm và kho code. Bấm nút để đổi.\n\n📌 <b>Các lệnh khác:</b>\n• /mylink: Lấy link mời\n• /myrefs: Xem ai đã tham gia\n• /language: Đổi ngôn ngữ",
 "notify_click":"👀 <b>Có người vừa click link mời của bạn!</b>\n\n👤 Tên: <b>{name}</b>\n🆔 ID: <code>{uid}</code>\n\n⏳ Hãy chờ họ tham gia nhóm và chat với bot để bạn được cộng 1 điểm nhé!",
 "notify_ref_earned":"🎉 <b>TING TING! BẠN VỪA ĐƯỢC +1 ĐIỂM!</b>\n\n👤 Người được mời: <b>{name}</b>\n👥 Tổng ref hợp lệ: <b>{total}</b>\n💰 Điểm hiện có: <b>{points}</b>\n\n🎁 Có thể đổi ngay: <b>{can_claim}</b>\n👉 Bấm /stats để nhận code nhé!",
 "notify_ref_success_invitee":"✅ <b>Xác nhận hoàn tất!</b>\n\nBạn đã được tính là người tham gia hợp lệ.\n\n🎁 Bạn cũng có thể nhận code free bằng cách mời bạn bè. Bấm /mylink để lấy link nhé!",
 "notify_gift":"🎁 <b>Admin đã tặng bạn +{amount} điểm!</b>\n\n💰 Điểm hiện tại: <b>{points}</b>\n👉 Bấm /stats để xem có thể đổi được code gì nhé!",
 "notify_promoted":"👑 <b>BẠN ĐÃ ĐƯỢC TĂNG CHỨC ADMIN!</b>\n\nDùng /xem để xem tất cả lệnh admin.",
 "notify_demoted":"⚠️ Quyền Admin của bạn đã bị thu hồi.",
 "myrefs_header":"📋 <b>DANH SÁCH NGƯỜI ĐƯỢC MỜI</b>",
 "myrefs_empty":"📭 Bạn chưa mời được người nào.\n\nHãy copy link ở lệnh /mylink và gửi cho bạn bè để nhận điểm đổi code nhé!",
 "myrefs_valid":"✅ <b>Đã tham gia hợp lệ ({count} người):</b>",
 "myrefs_pending":"⏳ <b>Chưa tham gia/xác minh ({count} người):</b>",
 "myrefs_note":"🔒 <i>Người đã xác minh sẽ tính điểm vĩnh viễn (dù họ có out nhóm).</i>",
 "btn_redeem": "{emoji} Đổi {tier} ({cost}đ)",
 "btn_locked": "🔒 {tier} - cần {cost}đ",
 "warn_group_command": "⚠️ Vui lòng nhắn tin riêng cho bot để dùng lệnh này!",
 "btn_chat_private": "💬 Nhắn tin riêng",
 "shop_line": "{emoji} <b>{tier}</b> - {cost} điểm ({stock}) {mark}",
 "stock_left": "còn {n}",
 "stock_out": "hết",
 "admin_warning_wrapper": "⚠️ <b>CẢNH BÁO TỪ QUẢN TRỊ VIÊN</b>\n\n{content}",
 "admin_warning_default": "Hệ thống phát hiện hoạt động bất thường trên tài khoản của bạn.",
},
"en": {
 "choose_language":"🌐 <b>Please choose your language:</b>",
 "language_set":"✅ Language set: <b>{name}</b>",
 "language_changed":"✅ Changed to: <b>{name}</b>",
 "welcome_new":"👋 <b>Welcome {name} to the VIP Code System!</b> 🎁\n\nHere, you can get free codes by inviting friends to join the group.\n\n👉 Tap /mylink to get your invite link and start earning points!",
 "invited_by":"🎯 Invited by: <b>{name}</b>",
 "need_join":"⚠️ <b>YOU MUST JOIN THE GROUP(S)/CHANNEL(S) BEFORE USING THE BOT.</b>",
 "multi_groups":"📋 You must join <b>{count}</b> group(s)/channel(s) below:",
 "how_it_works_short":"After joining all, tap ✅ to verify.",
 "joined_btn":"✅ I've joined all",
 "already_registered":"👋 <b>Welcome back!</b>\n\nWant free codes? Invite more friends!\n\n📌 /mylink - Get invite link\n📊 /stats - Code shop & Points\n👥 /myrefs - Invited list\n🌐 /language - Change language\n❓ /help - Guide",
 "commands_list":"📌 /mylink - Get invite link\n📊 /stats - Code shop & Points\n👥 /myrefs - Invited list\n🌐 /language - Change language\n❓ /help - Guide",
 "check_join_not_member":"❌ You haven't joined all groups/channels!",
 "check_join_success":"✅ <b>Verified! You can now use the bot.</b>\n\n👉 Tap /mylink to invite friends and earn points for codes!",
 "check_join_ok":"Success!",
 "mylink":"🔗 <b>Your invite link:</b>\n<code>{link}</code>\n\n📋 <b>How to earn points (1 point/person):</b>\n1. Send this link to friends.\n2. They click, join the group, and message the bot.\n3. You get 1 point!\n\n💰 Use /stats to check the code shop!",
 "stats_header":"📊 <b>YOUR STATS</b>",
 "stats_total":"👥 Total invited: <b>{total}</b>",
 "stats_valid":"✅ Valid (Point added): <b>{valid}</b>",
 "stats_pending":"⏳ Pending: <b>{pending}</b>",
 "stats_gifted":"🎁 Gifted by Admin: <b>{gifted}</b>",
 "stats_points":"💰 <b>CURRENT POINTS: {points}</b>",
 "stats_rewards":"🎁 <b>CODE SHOP:</b>",
 "not_registered":"Not registered. /start",
 "redeem_success":"🎁 <b>CODE REDEEMED!</b>\n\nYour code: <code>{code}</code>\nType: <b>{tier}</b>\n\n💰 Points left: <b>{points}</b>",
 "no_codes_left":"😔 <b>No {tier} codes left</b>, please choose another type!",
 "not_enough_points":"❌ Not enough points! Need <b>{need}</b> (you have {have}). Invite more friends!",
 "help":"📖 <b>HELP</b>\n\n🔒 <b>Requirement:</b> Must join group to use the bot.\n\n💰 <b>How to earn:</b>\n1 valid invite = 1 point.\n\n🎁 <b>Redeem:</b>\nUse /stats to check points and shop.\n\n📌 <b>Commands:</b>\n• /mylink: Get link\n• /myrefs: Check invites\n• /language: Change language",
 "notify_click":"👀 <b>Someone clicked your link!</b>\n\n👤 Name: <b>{name}</b>\n🆔 ID: <code>{uid}</code>\n\n⏳ Waiting for them to join group and message bot...",
 "notify_ref_earned":"🎉 <b>DING DING! +1 POINT!</b>\n\n👤 Invited: <b>{name}</b>\n👥 Total valid: <b>{total}</b>\n💰 Points: <b>{points}</b>\n\n🎁 Can redeem: <b>{can_claim}</b>\n👉 Tap /stats to claim!",
 "notify_ref_success_invitee":"✅ <b>Confirmation complete!</b>\n\nYou are counted as a valid invitee.\n\n🎁 You can also get free codes by inviting friends. Tap /mylink!",
 "notify_gift":"🎁 <b>Admin gifted you +{amount} points!</b>\n\n💰 Current: <b>{points}</b>\n👉 Tap /stats to see what you can redeem!",
 "notify_promoted":"👑 <b>YOU'VE BEEN PROMOTED TO ADMIN!</b>\n\nUse /xem to see all admin commands.",
 "notify_demoted":"⚠️ Your Admin rights have been revoked.",
 "myrefs_header":"📋 <b>INVITED USERS</b>",
 "myrefs_empty":"📭 No invites yet.\n\nCopy your /mylink and send to friends to earn points!",
 "myrefs_valid":"✅ <b>Valid ({count}):</b>",
 "myrefs_pending":"⏳ <b>Pending ({count}):</b>",
 "myrefs_note":"🔒 <i>Valid refs are permanent</i>",
 "btn_redeem": "{emoji} Redeem {tier} ({cost}p)",
 "btn_locked": "🔒 {tier} - need {cost}p",
 "warn_group_command": "⚠️ Please message the bot in private to use this command!",
 "btn_chat_private": "💬 Chat Private",
 "shop_line": "{emoji} <b>{tier}</b> - {cost} pts ({stock}) {mark}",
 "stock_left": "{n} left",
 "stock_out": "sold out",
 "admin_warning_wrapper": "⚠️ <b>WARNING FROM ADMIN</b>\n\n{content}",
 "admin_warning_default": "We detected unusual activity on your account.",
},
"zh": {
 "choose_language":"🌐 <b>请选择您的语言：</b>",
 "language_set":"✅ 已选择：<b>{name}</b>",
 "language_changed":"✅ 已切换：<b>{name}</b>",
 "welcome_new":"👋 <b>欢迎 {name} 来到 VIP 代码系统！</b> 🎁\n\n在这里，您可以通过邀请朋友加入群组来免费获得代码。\n\n👉 点击 /mylink 获取邀请链接并开始赚取积分！",
 "invited_by":"🎯 邀请人：<b>{name}</b>",
 "need_join":"⚠️ <b>您必须先加入群组/频道才能使用机器人。</b>",
 "multi_groups":"📋 您必须加入以下 <b>{count}</b> 个群组/频道：",
 "how_it_works_short":"加入后点击 ✅ 验证。",
 "joined_btn":"✅ 我已全部加入",
 "already_registered":"👋 <b>欢迎回来！</b>\n\n想要免费代码？邀请更多朋友吧！\n\n📌 /mylink - 邀请链接\n📊 /stats - 代码商店与积分\n👥 /myrefs - 已邀请列表\n🌐 /language - 切换语言\n❓ /help - 指南",
 "commands_list":"📌 /mylink - 邀请链接\n📊 /stats - 代码商店与积分\n👥 /myrefs - 已邀请列表\n🌐 /language - 切换语言\n❓ /help - 指南",
 "check_join_not_member":"❌ 您还没有加入全部群组/频道！",
 "check_join_success":"✅ <b>验证成功！您现在可以使用机器人了。</b>\n\n👉 点击 /mylink 邀请朋友赚取积分兑换代码！",
 "check_join_ok":"成功！",
 "mylink":"🔗 <b>您的邀请链接：</b>\n<code>{link}</code>\n\n📋 <b>如何赚取积分 (每人1分)：</b>\n1. 将链接发送给朋友。\n2. 他们点击链接，加入群组并给机器人发消息。\n3. 您获得 1 积分！\n\n💰 使用 /stats 查看代码商店！",
 "stats_header":"📊 <b>您的统计</b>",
 "stats_total":"👥 总邀请人数：<b>{total}</b>",
 "stats_valid":"✅ 有效 (已加分)：<b>{valid}</b>",
 "stats_pending":"⏳ 待验证：<b>{pending}</b>",
 "stats_gifted":"🎁 管理员赠送：<b>{gifted}</b>",
 "stats_points":"💰 <b>当前积分：{points}</b>",
 "stats_rewards":"🎁 <b>代码商店：</b>",
 "not_registered":"请先 /start",
 "redeem_success":"🎁 <b>兑换成功！</b>\n\n您的代码：<code>{code}</code>\n类型：<b>{tier}</b>\n\n💰 剩余积分：<b>{points}</b>",
 "no_codes_left":"😔 <b>{tier} 代码已用完</b>，请选择其他类型！",
 "not_enough_points":"❌ 积分不足！需要 <b>{need}</b> 积分（您有 {have}）。请邀请更多朋友！",
 "help":"📖 <b>帮助</b>\n\n🔒 <b>条件：</b>必须加入群组才能使用机器人。\n\n💰 <b>如何赚取：</b>\n1个有效邀请 = 1积分。\n\n🎁 <b>兑换：</b>\n使用 /stats 查看积分和商店。\n\n📌 <b>命令：</b>\n• /mylink: 获取链接\n• /myrefs: 检查邀请\n• /language: 切换语言",
 "notify_click":"👀 <b>有人点击了您的链接！</b>\n\n👤 姓名：<b>{name}</b>\n🆔 ID：<code>{uid}</code>\n\n⏳ 等待其加入群组并给机器人发消息...",
 "notify_ref_earned":"🎉 <b>叮叮！获得 +1 积分！</b>\n\n👤 被邀请人：<b>{name}</b>\n👥 总有效：<b>{total}</b>\n💰 积分：<b>{points}</b>\n\n🎁 可兑换：<b>{can_claim}</b>\n👉 点击 /stats 领取！",
 "notify_ref_success_invitee":"✅ <b>确认完成！</b>\n\n您已被计为有效邀请。\n\n🎁 您也可以通过邀请朋友获得免费代码。点击 /mylink！",
 "notify_gift":"🎁 <b>管理员赠送您 +{amount} 积分！</b>\n\n💰 当前：<b>{points}</b>\n👉 点击 /stats 看看能兑换什么！",
 "notify_promoted":"👑 <b>您已被提升为管理员！</b>\n\n使用 /xem 查看所有管理命令。",
 "notify_demoted":"⚠️ 您的管理员权限已被撤销。",
 "myrefs_header":"📋 <b>已邀请用户</b>",
 "myrefs_empty":"📭 暂无邀请。\n\n复制 /mylink 并发送给朋友以赚取积分！",
 "myrefs_valid":"✅ <b>有效（{count}）：</b>",
 "myrefs_pending":"⏳ <b>待验证（{count}）：</b>",
 "myrefs_note":"🔒 <i>有效推荐永久保留</i>",
 "btn_redeem": "{emoji} 兑换 {tier} ({cost}分)",
 "btn_locked": "🔒 {tier} - 需要 {cost}分",
 "warn_group_command": "⚠️ 请私聊机器人以使用此命令！",
 "btn_chat_private": "💬 私聊",
 "shop_line": "{emoji} <b>{tier}</b> - {cost}分 ({stock}) {mark}",
 "stock_left": "剩余 {n}",
 "stock_out": "已售罄",
 "admin_warning_wrapper": "⚠️ <b>管理员警告</b>\n\n{content}",
 "admin_warning_default": "系统检测到您的账户存在异常活动。",
},
}

def t(lang, key, **kwargs):
    lang = lang if lang in T else "vi"
    tmpl = T[lang].get(key) or T["vi"].get(key, f"[{key}]")
    safe = {k: (html.escape(v, quote=False) if isinstance(v, str) else v) for k, v in kwargs.items()}
    try: return tmpl.format(**safe)
    except (KeyError, IndexError, ValueError): return tmpl

# ══════════════ HELPERS ══════════════
def u_lang(u):   return (u[9] if u and len(u) > 9 and u[9] else "vi")
def u_points(u): return (u[10] if u and len(u) > 10 and u[10] else 0)
def esc(x): return html.escape(str(x), quote=False)

async def update_user_menu(bot: Bot, user_id: int, lang: str):
    """Tự động cập nhật menu lệnh theo ngôn ngữ của User."""
    try:
        if lang == "en":
            cmds = [
                BotCommand(command="start", description="Start / Register"),
                BotCommand(command="mylink", description="Get invite link"),
                BotCommand(command="stats", description="Progress & Redeem codes"),
                BotCommand(command="myrefs", description="Invited users list"),
                BotCommand(command="language", description="Change language"),
                BotCommand(command="help", description="Help & Guide"),
            ]
        elif lang == "zh":
            cmds = [
                BotCommand(command="start", description="开始 / 注册"),
                BotCommand(command="mylink", description="获取邀请链接"),
                BotCommand(command="stats", description="进度与兑换代码"),
                BotCommand(command="myrefs", description="已邀请用户列表"),
                BotCommand(command="language", description="切换语言"),
                BotCommand(command="help", description="帮助与指南"),
            ]
        else:
            cmds = [
                BotCommand(command="start", description="Bắt đầu / Đăng ký"),
                BotCommand(command="mylink", description="Lấy link mời bạn bè"),
                BotCommand(command="stats", description="Xem tiến độ và đổi code"),
                BotCommand(command="myrefs", description="Danh sách người đã mời"),
                BotCommand(command="language", description="Đổi ngôn ngữ"),
                BotCommand(command="help", description="Hướng dẫn sử dụng"),
            ]
        await bot.set_my_commands(cmds, scope=BotCommandScopeChat(chat_id=user_id))
    except Exception as e:
        logging.warning(f"Cannot set menu for {user_id}: {e}")

def _command_of(text, bot_username):
    if not text.startswith("/"): return None
    name, _, target = text.split(maxsplit=1)[0][1:].partition("@")
    if target and target.lower() != (bot_username or "").lower(): return None
    return name.lower()

async def safe_edit(message, text, **kw):
    try: await message.edit_text(text, **kw)
    except TelegramBadRequest as e:
        if "message is not modified" not in str(e): logging.warning(f"edit_text failed: {e}")

async def get_user(uid):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT user_id, username, full_name, referrer_id, ref_counted, ref_locked, ref_count, gifted_refs, rewarded, language, points, created_at, admin_deducted FROM users WHERE user_id=?", (uid,)) as cur:
            return await cur.fetchone()

async def create_user(uid, uname, name, ref_id=None):
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("INSERT OR IGNORE INTO users (user_id,username,full_name,referrer_id) VALUES (?,?,?,?)", (uid, uname, name, ref_id))
        await db.commit()
        return cur.rowcount > 0

async def is_admin(uid):
    if uid in ADMIN_IDS: return True
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT 1 FROM admins WHERE user_id=?", (uid,)) as cur:
            return await cur.fetchone() is not None

async def get_required_groups():
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT chat_id, link, title FROM required_groups") as cur:
            return await cur.fetchall()

async def get_pending_groups(bot, uid):
    groups = await get_required_groups()
    pending = []
    for chat_id, link, title in groups:
        try:
            m = await bot.get_chat_member(chat_id, uid)
            ok = m.status in ("member", "administrator", "creator") or (m.status == "restricted" and getattr(m, "is_member", False))
            if not ok: pending.append((chat_id, link, title))
        except Exception:
            pending.append((chat_id, link, title))
    return pending

async def is_member_all(bot, uid):
    pending = await get_pending_groups(bot, uid)
    return len(pending) == 0

def lang_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🇬🇧 English", callback_data="lang_en"), InlineKeyboardButton(text="🇻🇳 Tiếng Việt", callback_data="lang_vi")],
        [InlineKeyboardButton(text="🇨🇳 简体中文", callback_data="lang_zh")]
    ])

async def send_join_prompt(target, lang: str):
    uid = target.from_user.id if isinstance(target, Message) else target.from_user.id
    bot = target.bot if isinstance(target, Message) else target.bot
    pending = await get_pending_groups(bot, uid)
    if not pending: return

    buttons = []
    for chat_id, link, title in pending:
        if link: buttons.append([InlineKeyboardButton(text=f"📢 {title or 'Join'}", url=link)])
    buttons.append([InlineKeyboardButton(text=t(lang, "joined_btn"), callback_data="check_join")])
    
    txt = f"<blockquote>{t(lang, 'need_join')}</blockquote>\n\n{t(lang, 'multi_groups', count=len(pending))}\n{t(lang, 'how_it_works_short')}"
    kb = InlineKeyboardMarkup(inline_keyboard=buttons)
    if isinstance(target, Message): await target.answer(txt, reply_markup=kb)
    else: await safe_edit(target.message, txt, reply_markup=kb)

# ══════════════ CORE: ĐẾM REF ══════════════
async def maybe_count_ref(uid, bot):
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT referrer_id, ref_counted, ref_locked, full_name, language FROM users WHERE user_id=?", (uid,)) as cur:
            row = await cur.fetchone()
    if not row: return
    ref_id, counted, locked, b_name, b_lang = row
    if not ref_id or counted or locked: return
    if not await is_member_all(bot, uid): return
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("UPDATE users SET ref_counted=1, ref_locked=1 WHERE user_id=? AND ref_counted=0 AND ref_locked=0", (uid,))
        if cur.rowcount != 1: return
        await db.execute("UPDATE users SET ref_count=ref_count+1, points=points+1 WHERE user_id=?", (ref_id,))
        async with db.execute("SELECT ref_count, points, language FROM users WHERE user_id=?", (ref_id,)) as cur2:
            r = await cur2.fetchone()
        await db.commit()
    mark_dirty()
    if not r: return
    new_total, new_points, a_lang = r
    a_lang = a_lang or "vi"; b_lang = b_lang or "vi"
    can_claim = [tier for tier, info in CODE_TIERS.items() if new_points >= info["cost"]]
    can_claim_str = ", ".join(can_claim) if can_claim else "—"
    try: await bot.send_message(ref_id, t(a_lang, "notify_ref_earned", name=b_name, total=new_total, points=new_points, can_claim=can_claim_str))
    except Exception: pass
    try: await bot.send_message(uid, t(b_lang, "notify_ref_success_invitee"))
    except Exception: pass

# ══════════════ MIDDLEWARES ══════════════
class GateMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        bot = data["bot"]
        if not isinstance(event, Message): return await handler(event, data)
        u = event.from_user
        if not u or u.is_bot: return await handler(event, data)
        text = event.text or ""
        
        if event.chat.type in ("group", "supergroup"):
            me = await bot.me()
            cmd = _command_of(text, me.username)
            if cmd is None: return # Bỏ qua nếu không phải lệnh gọi bot này
            
            if await is_admin(u.id):
                if cmd in ("setid", "adlink", "id", "delgroup", "sync", "listgroups"): 
                    return await handler(event, data)
            else:
                # Nếu là user thường dùng lệnh trong nhóm -> Nhắc nhở + Nút chat riêng
                user = await get_user(u.id)
                lang = u_lang(user) if user else "vi"
                kb = InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text=t(lang, "btn_chat_private"), url=f"https://t.me/{me.username}?start=start")]
                ])
                try: await event.reply(t(lang, "warn_group_command"), reply_markup=kb)
                except Exception: pass
            return
            
        if text.startswith("/start"): return await handler(event, data)
        if await is_admin(u.id): return await handler(event, data)
        user = await get_user(u.id)
        if not user:
            await event.answer("Please /start first.")
            return
        lang = u_lang(user)
        if not user[9]:
            await event.answer(T["vi"]["choose_language"], reply_markup=lang_kb())
            return
        if not await is_member_all(bot, u.id):
            await send_join_prompt(event, lang)
            return
        return await handler(event, data)

class RefCounterMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        if isinstance(event, Message) and event.from_user and not event.from_user.is_bot:
            if event.chat.type in ("group", "supergroup"): return await handler(event, data)
            if await is_admin(event.from_user.id): return await handler(event, data)
            if not (event.text or "").startswith("/start"):
                user = await get_user(event.from_user.id)
                if user and user[9]: await maybe_count_ref(event.from_user.id, data["bot"])
        return await handler(event, data)

# ══════════════ FSM ══════════════
class AdminStates(StatesGroup):
    waiting_codes = State()

# ══════════════ ROUTER ══════════════
router = Router()

@router.message(Command("start"))
async def start_cmd(msg: Message, bot: Bot): 
    u = msg.from_user
    existing = await get_user(u.id)
    if existing:
        lang = u_lang(existing)
        if not existing[9]:
            await msg.answer(T["vi"]["choose_language"], reply_markup=lang_kb())
            return
        # Cập nhật menu lệnh cho user cũ
        await update_user_menu(bot, u.id, lang)
        
        if not await is_member_all(bot, u.id):
            await send_join_prompt(msg, lang)
            return
        await msg.answer(t(lang, "already_registered"))
        return
    ref_id = None
    args = msg.text.split(maxsplit=1)
    if len(args) > 1 and args[1].startswith("ref_"):
        try:
            rid = int(args[1][4:])
            if rid != u.id and await get_user(rid): ref_id = rid
        except ValueError: pass
    await create_user(u.id, u.username, u.full_name, ref_id)
    mark_dirty()
    await msg.answer(T["vi"]["choose_language"], reply_markup=lang_kb())
    if ref_id:
        try:
            a = await get_user(ref_id)
            if a: await bot.send_message(ref_id, t(u_lang(a), "notify_click", name=u.full_name, uid=u.id))
        except Exception: pass

@router.callback_query(lambda c: c.data and c.data.startswith("lang_"))
async def lang_cb(cb: CallbackQuery, bot: Bot):
    lang = cb.data[5:]
    if lang not in ("en", "vi", "zh"): await cb.answer("❌"); return
    user = await get_user(cb.from_user.id)
    if not user: await cb.answer("Please /start first"); return
    old_lang = user[9]
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET language=? WHERE user_id=?", (lang, cb.from_user.id))
        await db.commit()
    mark_dirty()
    
    # Cập nhật menu lệnh theo ngôn ngữ mới
    await update_user_menu(bot, cb.from_user.id, lang)
    
    if old_lang:
        await safe_edit(cb.message, t(lang, "language_changed", name=LANG_NAMES[lang]))
        await cb.answer("✅")
        return
    await safe_edit(cb.message, t(lang, "language_set", name=LANG_NAMES[lang]))
    await cb.answer("✅")
    if not await is_member_all(bot, cb.from_user.id):
        await send_join_prompt(cb.message, lang)
        return
    ref_id = user[3]
    inv_name = None
    if ref_id:
        inv = await get_user(ref_id)
        inv_name = inv[2] if inv else None
    txt = t(lang, "welcome_new", name=cb.from_user.full_name)
    if inv_name: txt += "\n\n" + t(lang, "invited_by", name=inv_name)
    txt += "\n\n" + t(lang, "commands_list")
    await cb.message.answer(txt)
    if ref_id: await maybe_count_ref(cb.from_user.id, bot)

@router.callback_query(lambda c: c.data == "check_join")
async def check_join_cb(cb: CallbackQuery, bot: Bot):
    user = await get_user(cb.from_user.id)
    if not user: await cb.answer("Please /start first"); return
    lang = u_lang(user)
    pending = await get_pending_groups(bot, cb.from_user.id)
    if not pending:
        await safe_edit(cb.message, t(lang, "check_join_success"))
        await cb.answer(t(lang, "check_join_ok"))
        await maybe_count_ref(cb.from_user.id, bot)
    else:
        await cb.answer(t(lang, "check_join_not_member"), show_alert=True)
        await send_join_prompt(cb, lang)

@router.message(Command("mylink"))
async def mylink(msg: Message, bot: Bot):
    user = await get_user(msg.from_user.id)
    if not user: await msg.answer("Please /start"); return
    me = await bot.get_me()
    link = f"https://t.me/{me.username}?start=ref_{msg.from_user.id}"
    await msg.answer(t(u_lang(user), "mylink", link=link))

@router.message(Command("stats", "mystats"))
async def stats_cmd(msg: Message):
    u = msg.from_user
    user = await get_user(u.id)
    if not user: await msg.answer("Please /start"); return
    lang = u_lang(user)
    total, gifted, points = user[6] or 0, user[7] or 0, u_points(user)
    
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM users WHERE referrer_id=? AND ref_counted=0", (u.id,)) as c: pending = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE referrer_id=? AND ref_counted=1", (u.id,)) as c: valid = (await c.fetchone())[0]
        async with db.execute("SELECT tier, COUNT(*) FROM codes WHERE is_used=0 GROUP BY tier") as c: db_stocks = dict(await c.fetchall())
        async with db.execute("SELECT DISTINCT tier FROM codes") as c: all_tiers_in_db = {row[0] for row in await c.fetchall()}

    for tier_name in all_tiers_in_db: ensure_tier_exists(tier_name)

    body = (f"{t(lang,'stats_header')}\n\n"
            f"{t(lang,'stats_total', total=total)}\n"
            f"{t(lang,'stats_valid', valid=valid)}\n"
            f"{t(lang,'stats_pending', pending=pending)}\n")
    if gifted > 0: body += f"{t(lang,'stats_gifted', gifted=gifted)}\n"
    body += f"\n{t(lang,'stats_points', points=points)}\n\n<blockquote>{t(lang,'stats_rewards')}\n"
    
    buttons = []
    for tier, info in sorted(CODE_TIERS.items()):
        if tier not in all_tiers_in_db and db_stocks.get(tier, 0) == 0: continue
        st = "🟢" if points >= info["cost"] else "🔒"
        stock_count = db_stocks.get(tier, 0)
        stock = t(lang, "stock_left", n=stock_count) if stock_count > 0 else t(lang, "stock_out")
        body += t(lang, "shop_line", emoji=info['emoji'], tier=tier, cost=info['cost'], stock=stock, mark=st) + "\n"
        if points >= info["cost"]: label = t(lang, "btn_redeem", emoji=info['emoji'], tier=tier, cost=info["cost"])
        else: label = t(lang, "btn_locked", tier=tier, cost=info["cost"])
        buttons.append([InlineKeyboardButton(text=label, callback_data=f"redeem_{tier}")])
        
    body += "</blockquote>"
    if not buttons:
        body += "\n<i>Hiện tại chưa có mã code nào trong kho. Vui lòng quay lại sau!</i>"
        await msg.answer(body)
    else:
        await msg.answer(body, reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))

@router.callback_query(lambda c: c.data and c.data.startswith("redeem_"))
async def redeem_cb(cb: CallbackQuery, bot: Bot):
    tier = cb.data.split("_", 1)[1]
    ensure_tier_exists(tier)
    if tier not in CODE_TIERS: await cb.answer("❌"); return
    info = CODE_TIERS[tier]
    uid = cb.from_user.id
    user = await get_user(uid)
    if not user: await cb.answer("Please /start"); return
    lang = u_lang(user)
    if not await is_admin(uid) and not await is_member_all(bot, uid):
        await cb.answer(t(lang, "check_join_not_member"), show_alert=True); return
    outcome, code_text, new_points, have = "ok", None, 0, 0
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("BEGIN IMMEDIATE")
        try:
            async with db.execute("SELECT points FROM users WHERE user_id=?", (uid,)) as c: prow = await c.fetchone()
            have = (prow[0] or 0) if prow else 0
            if have < info["cost"]: outcome = "poor"
            else:
                async with db.execute("SELECT id, code FROM codes WHERE tier=? AND is_used=0 ORDER BY id LIMIT 1", (tier,)) as c: row = await c.fetchone()
                if not row: outcome = "empty"
                else:
                    code_id, code_text = row
                    await db.execute("UPDATE codes SET is_used=1, used_by=?, used_at=CURRENT_TIMESTAMP WHERE id=? AND is_used=0", (uid, code_id))
                    await db.execute("UPDATE users SET points=points-? WHERE user_id=?", (info["cost"], uid))
                    await db.execute("INSERT INTO redemptions (user_id,code_id,tier,cost) VALUES (?,?,?,?)", (uid, code_id, tier, info["cost"]))
                    new_points = have - info["cost"]
            if outcome == "ok": await db.commit()
            else: await db.rollback()
        except BaseException:
            await db.rollback()
            raise
    if outcome == "poor":
        await cb.answer(t(lang, "not_enough_points", need=info["cost"], have=have), show_alert=True); return
    if outcome == "empty":
        await cb.answer(t(lang, "no_codes_left", tier=tier), show_alert=True); return
    mark_dirty()
    await cb.answer("✅")
    await cb.message.answer(t(lang, "redeem_success", code=code_text, tier=tier, points=new_points))

@router.message(Command("myrefs"))
async def myrefs_cmd(msg: Message):
    u = msg.from_user
    user = await get_user(u.id)
    if not user: await msg.answer("Please /start"); return
    lang = u_lang(user)
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT user_id,full_name,ref_counted,ref_locked FROM users WHERE referrer_id=? ORDER BY ref_counted DESC, created_at DESC LIMIT 50", (u.id,)) as c: rows = await c.fetchall()
    if not rows:
        await msg.answer(t(lang, "myrefs_empty")); return
    valid, pending = [r for r in rows if r[2] == 1], [r for r in rows if r[2] == 0]
    body = f"{t(lang, 'myrefs_header')}\n\n{t(lang, 'myrefs_valid', count=len(valid))}\n"
    for r in valid[:20]:
        lock = "🔒" if r[3] else "✅"
        body += f"  {lock} {esc(r[1])} (<code>{r[0]}</code>)\n"
    if len(valid) > 20: body += f"  ...+{len(valid)-20}\n"
    if pending:
        body += "\n" + t(lang, "myrefs_pending", count=len(pending)) + "\n"
        for r in pending[:10]: body += f"  ⏳ {esc(r[1])} (<code>{r[0]}</code>)\n"
        if len(pending) > 10: body += f"  ...+{len(pending)-10}\n"
    body += f"\n{t(lang, 'myrefs_note')}"
    await msg.answer(body)

@router.message(Command("help"))
async def help_cmd(msg: Message):
    user = await get_user(msg.from_user.id)
    await msg.answer(t(u_lang(user), "help"))

@router.message(Command("language"))
async def language_cmd(msg: Message):
    user = await get_user(msg.from_user.id)
    if not user: await msg.answer("Please /start"); return
    await msg.answer(T["vi"]["choose_language"], reply_markup=lang_kb())

# ══════════════════════════════════════════════════
# ADMIN COMMANDS
# ══════════════════════════════════════════════════

async def _admin_guard(msg): return await is_admin(msg.from_user.id)

@router.message(Command("xem"))
async def xem_cmd(msg: Message, bot: Bot):
    if not await _admin_guard(msg): return
    groups = await get_required_groups()
    glist = "\n".join(f"  • {esc(g[2])} (<code>{g[0]}</code>)" for g in groups) if groups else "  <i>(chưa có)</i>"
    me = await bot.get_me()
    text = (
        "👑 <b>DANH SÁCH LỆNH ADMIN</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        "🆔 <b>/setid</b> — Set group/kênh hiện tại (chạy trong nhóm hoặc gửi link bài viết)\n"
        "🔗 <b>/adlink &lt;link&gt;</b> — Lưu link nhóm\n"
        "👥 <b>/listgroups</b> — Xem các group bắt buộc\n"
        "❌ <b>/delgroup &lt;chat_id&gt;</b> — Xóa group\n\n"
        "👑 <b>/setad &lt;user_id&gt;</b> — Cấp quyền admin\n"
        "🗑 <b>/delad &lt;user_id&gt;</b> — Xóa quyền admin\n\n"
        "📤 <b>/upcode</b> — Upload codes (text/file .txt)\n"
        "📦 <b>/codes</b> — Xem kho code\n"
        "🗑 <b>/xoacode</b> — Xóa code khỏi kho\n"
        "   Cú pháp: <code>/xoacode 6H</code> | <code>/xoacode all</code> | <code>/xoacode &lt;mã&gt;</code>\n\n"
        "💰 <b>/tangref 6H &lt;giá&gt;</b> — Đổi giá code\n"
        "🎁 <b>/tangref &lt;user_id&gt; &lt;số&gt;</b> — Tặng ref\n"
        "➖ <b>/truref &lt;user_id&gt; &lt;số&gt;</b> — Trừ ref\n\n"
        "🔎 <b>/check &lt;user_id&gt;</b> — Check clone\n"
        "📢 <b>/canhbao &lt;user_id&gt; [nội dung]</b> — Cảnh báo\n"
        "👤 <b>/userinfo &lt;id&gt;</b> — Xem info user\n"
        "📊 <b>/adminstats</b> — Thống kê\n"
        "🔄 <b>/sync</b> — Force sync DB\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"👥 <b>Groups ({len(groups)}):</b>\n{glist}\n\n"
        f"🤖 Bot: @{me.username}\n"
    )
    await msg.answer(text)

@router.message(Command("adlink"))
async def adlink_cmd(msg: Message):
    if not await _admin_guard(msg): return
    parts = msg.text.split(maxsplit=1)
    if len(parts) < 2:
        await msg.answer("📝 Cú pháp: <code>/adlink &lt;link nhóm&gt;</code>\nVí dụ: <code>/adlink https://t.me/+abcXYZ</code>")
        return
    link = parts[1].strip()
    if not (link.startswith("https://t.me/") or link.startswith("http://t.me/") or link.startswith("t.me/")):
        await msg.answer("❌ Link không hợp lệ! Phải bắt đầu bằng <code>https://t.me/</code>")
        return
    if link.startswith("t.me/"): link = "https://" + link
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("INSERT OR REPLACE INTO config (key,value) VALUES ('pending_group_link',?)", (link,))
        await db.commit()
    mark_dirty()
    await msg.answer(f"✅ <b>Đã lưu link nhóm!</b>\n\n🔗 Link: {esc(link)}\n\n📌 Bước tiếp theo:\n1. Thêm bot vào nhóm đó\n2. Set bot làm <b>admin</b>\n3. Trong nhóm gõ <code>/setid</code>")

@router.message(Command("setid"))
async def setid_cmd(msg: Message, bot: Bot):
    if not await _admin_guard(msg): return
    
    chat_id = None
    title = None
    
    if msg.chat.type in ("group", "supergroup", "channel"):
        chat_id = msg.chat.id
        title = msg.chat.title or str(chat_id)
    elif msg.forward_from_chat:
        chat_id = msg.forward_from_chat.id
        title = msg.forward_from_chat.title or str(chat_id)
    else:
        text = msg.text or ""
        match = re.search(r'(?:https?://)?t\.me/([a-zA-Z0-9_]+)/\d+', text)
        if match:
            username = match.group(1)
            try:
                chat_info = await bot.get_chat(f"@{username}")
                chat_id = chat_info.id
                title = chat_info.title or username
            except Exception as e:
                await msg.answer(f"❌ Không tìm thấy kênh @{username}. Hãy chắc chắn bot đã được thêm làm Admin trong kênh đó.")
                return

    if not chat_id:
        await msg.answer("⚠️ <b>Chưa lấy được ID Kênh/Nhóm!</b>\n\n"
                         "👉 <b>Cách 1:</b> Chạy lệnh này <b>TRONG NHÓM</b>.\n"
                         "👉 <b>Cách 2:</b> Copy <b>Link bài viết</b> (dạng <code>https://t.me/tenkenh/123</code>) gửi vào đây kèm lệnh <code>/setid</code>.\n"
                         "👉 <b>Cách 3:</b> Forward tin nhắn từ Kênh công khai.")
        return

    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT id FROM required_groups WHERE chat_id=?", (chat_id,)) as c: existing = await c.fetchone()
        async with db.execute("SELECT value FROM config WHERE key='pending_group_link'") as c:
            r = await c.fetchone(); pending_link = r[0] if r else None
            
    link = pending_link
    if not link:
        try:
            inv = await bot.create_chat_invite_link(chat_id, name="Required")
            link = inv.invite_link
        except Exception:
            try:
                chat_info = await bot.get_chat(chat_id)
                if chat_info.username: link = f"https://t.me/{chat_info.username}"
                else: link = "Chưa có link"
            except Exception:
                link = "Chưa có link"
                
    async with aiosqlite.connect(DB_PATH) as db:
        if existing: await db.execute("UPDATE required_groups SET link=?, title=? WHERE chat_id=?", (link, title, chat_id)); action = "cập nhật"
        else: await db.execute("INSERT INTO required_groups (chat_id, link, title, added_by) VALUES (?,?,?,?)", (chat_id, link, title, msg.from_user.id)); action = "thêm mới"
        await db.execute("DELETE FROM config WHERE key='pending_group_link'")
        await db.commit()
    mark_dirty()
    groups = await get_required_groups()
    await msg.answer(f"✅ <b>Đã {action} group/kênh!</b>\n\n🆔 ID: <code>{chat_id}</code>\n📛 Tên: <b>{esc(title)}</b>\n🔗 Link: {esc(link)}\n\n👥 <b>Tổng số bắt buộc: {len(groups)}</b>")

@router.message(Command("listgroups"))
async def listgroups_cmd(msg: Message):
    if not await _admin_guard(msg): return
    groups = await get_required_groups()
    if not groups: await msg.answer("📋 <i>Chưa có group nào được set.</i>\n\nDùng /adlink + /setid"); return
    text = f"👥 <b>GROUPS BẮT BUỘC ({len(groups)})</b>\n\n"
    for i, (chat_id, link, title) in enumerate(groups, 1): text += f"{i}. <b>{esc(title)}</b>\n   🆔 <code>{chat_id}</code>\n   🔗 {esc(link)}\n\n"
    text += "❌ <i>Dùng /delgroup &lt;chat_id&gt; để xóa</i>"
    await msg.answer(text)

@router.message(Command("delgroup"))
async def delgroup_cmd(msg: Message):
    if not await _admin_guard(msg): return
    parts = msg.text.split(maxsplit=1)
    if len(parts) < 2: await msg.answer("📝 Cú pháp: <code>/delgroup &lt;chat_id&gt;</code>\nDùng /listgroups để xem ID."); return
    try: chat_id = int(parts[1])
    except ValueError: await msg.answer("❌ chat_id phải là số!"); return
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("DELETE FROM required_groups WHERE chat_id=?", (chat_id,))
        await db.commit()
        deleted = cur.rowcount
    if deleted:
        mark_dirty()
        groups = await get_required_groups()
        await msg.answer(f"✅ Đã xóa group <code>{chat_id}</code>\n👥 Còn lại: <b>{len(groups)}</b> group")
    else: await msg.answer(f"❌ Không tìm thấy group <code>{chat_id}</code>")

@router.message(Command("setad"))
async def setad_cmd(msg: Message, bot: Bot):
    if msg.from_user.id not in ADMIN_IDS:
        await msg.answer("❌ Chỉ <b>Admin gốc</b> mới có quyền cấp admin phụ!"); return
    parts = msg.text.split(maxsplit=1)
    if len(parts) < 2: await msg.answer("📝 Cú pháp: <code>/setad &lt;user_id&gt;</code>"); return
    try: target_id = int(parts[1])
    except ValueError: await msg.answer("❌ user_id phải là số!"); return
    target = await get_user(target_id)
    if not target: await msg.answer(f"❌ User <code>{target_id}</code> chưa /start bot!"); return
    if await is_admin(target_id): await msg.answer(f"ℹ️ User <code>{target_id}</code> đã là admin rồi."); return
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("INSERT INTO admins (user_id, added_by) VALUES (?,?)", (target_id, msg.from_user.id))
        await db.commit()
    mark_dirty()
    await msg.answer(f"✅ <b>Đã tăng chức admin!</b>\n\n👤 {esc(target[2])} (<code>{target_id}</code>)\n💡 Họ đã được thông báo.")
    try: await bot.send_message(target_id, t(u_lang(target), "notify_promoted"))
    except Exception: pass

@router.message(Command("delad"))
async def delad_cmd(msg: Message, bot: Bot):
    if msg.from_user.id not in ADMIN_IDS:
        await msg.answer("❌ Chỉ <b>Admin gốc</b> mới có quyền xóa admin phụ!"); return
    parts = msg.text.split(maxsplit=1)
    if len(parts) < 2: await msg.answer("📝 Cú pháp: <code>/delad &lt;user_id&gt;</code>"); return
    try: target_id = int(parts[1])
    except ValueError: await msg.answer("❌ user_id phải là số!"); return
    if target_id in ADMIN_IDS: await msg.answer("❌ Không thể xóa Admin gốc!"); return
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("DELETE FROM admins WHERE user_id=?", (target_id,))
        await db.commit()
        deleted = cur.rowcount
    if deleted:
        mark_dirty()
        await msg.answer(f"✅ <b>Đã tước quyền Admin</b> của user <code>{target_id}</code>!")
        try: await bot.send_message(target_id, t(u_lang(await get_user(target_id)), "notify_demoted"))
        except Exception: pass
    else: await msg.answer(f"❌ User <code>{target_id}</code> không phải là Admin phụ!")

@router.message(Command("upcode"))
async def upcode_cmd(msg: Message, state: FSMContext):
    if not await _admin_guard(msg): return
    await state.set_state(AdminStates.waiting_codes)
    await msg.answer("📤 <b>Upload codes</b>\n\nGửi <b>text</b> (mỗi dòng 1 code) HOẶC <b>file .txt</b>\n\nĐịnh dạng:\n<code>Basic-A12-3H-nzj236yqtabyrxr9p3</code>\n<code>Basic-A12-12H-abcxyz123</code>\n\nGõ /cancel để hủy.")

@router.message(Command("cancel"))
async def cancel_cmd(msg: Message, state: FSMContext):
    if not await _admin_guard(msg): return
    await state.clear()
    await msg.answer("❌ Đã hủy.")

@router.message(AdminStates.waiting_codes, ~Command("cancel"))
async def receive_codes(msg: Message, state: FSMContext, bot: Bot):
    if not await _admin_guard(msg): return
    text = ""
    if msg.document:
        if (msg.document.file_size or 0) > 2_000_000:
            await msg.answer("❌ File quá lớn (tối đa 2MB)."); return
        try:
            file = await bot.get_file(msg.document.file_id)
            buf = await bot.download_file(file.file_path)
            text = buf.read().decode("utf-8", errors="ignore")
        except Exception as e: await msg.answer(f"❌ Lỗi đọc file: {esc(e)}"); return
    elif msg.text: text = msg.text
    else: await msg.answer("❌ Chỉ nhận text hoặc file .txt (gõ /cancel để hủy)"); return
    
    found, seen = [], set()
    for m in CODE_PATTERN.finditer(text):
        full = m.group(0)
        tier = m.group(1).upper()
        ensure_tier_exists(tier)
        if full in seen: continue
        seen.add(full); found.append((full, tier))
        
    if not found:
        await msg.answer("❌ Không tìm thấy code hợp lệ nào.\nĐịnh dạng: <code>Basic-A12-3H-xxx</code> / <code>Basic-ABC-12H-xxx</code>"); return
        
    added, dupes = {k: 0 for k in CODE_TIERS}, 0
    async with aiosqlite.connect(DB_PATH) as db:
        for code, tier in found:
            try: await db.execute("INSERT INTO codes (code, tier) VALUES (?,?)", (code, tier)); added[tier] += 1
            except aiosqlite.IntegrityError: dupes += 1
        await db.commit()
    mark_dirty()
    await state.clear()
    lines = ["✅ <b>Đã thêm codes:</b>"]
    any_added = False
    for tier in CODE_TIERS:
        if added[tier] > 0: lines.append(f"• <b>{tier}</b>: +{added[tier]}"); any_added = True
    if not any_added: lines = ["⚠️ Không có code mới nào."]
    if dupes > 0: lines.append(f"\n⚠️ Bỏ qua {dupes} code đã tồn tại.")
    await msg.answer("\n".join(lines))

@router.message(Command("codes"))
async def codes_cmd(msg: Message):
    if not await _admin_guard(msg): return
    async with aiosqlite.connect(DB_PATH) as db:
        result = "📦 <b>KHO CODE</b>\n\n"
        for tier in CODE_TIERS:
            async with db.execute("SELECT COUNT(*) FROM codes WHERE tier=? AND is_used=0", (tier,)) as c: avail = (await c.fetchone())[0]
            async with db.execute("SELECT COUNT(*) FROM codes WHERE tier=? AND is_used=1", (tier,)) as c: used = (await c.fetchone())[0]
            result += f"{CODE_TIERS[tier]['emoji']} <b>{tier}</b>: {avail} còn / {used} đã dùng\n"
        async with db.execute("SELECT COUNT(*) FROM redemptions") as c: total_r = (await c.fetchone())[0]
        result += f"\n📊 Tổng lượt đổi: <b>{total_r}</b>"
    await msg.answer(result)

@router.message(Command("xoacode"))
async def xoacode_cmd(msg: Message):
    if not await _admin_guard(msg): return
    parts = msg.text.split(maxsplit=1)
    if len(parts) < 2:
        await msg.answer("📝 <b>Cú pháp xóa code:</b>\n"
                         "🔹 <code>/xoacode 6H</code> — Xóa tất cả code 6H <b>chưa dùng</b>\n"
                         "🔹 <code>/xoacode all</code> — Xóa toàn bộ code <b>chưa dùng</b> trong kho\n"
                         "🔹 <code>/xoacode &lt;mã_code&gt;</code> — Xóa chính xác 1 mã code (dùng khi up nhầm)")
        return
    
    target = parts[1].strip()
    
    if target.upper() in CODE_TIERS:
        tier = target.upper()
        async with aiosqlite.connect(DB_PATH) as db:
            async with db.execute("SELECT COUNT(*) FROM codes WHERE tier=? AND is_used=0", (tier,)) as c:
                count = (await c.fetchone())[0]
            if count == 0:
                await msg.answer(f"⚠️ Không có code <b>{tier}</b> nào chưa dùng trong kho.")
                return
            await db.execute("DELETE FROM codes WHERE tier=? AND is_used=0", (tier,))
            await db.commit()
        mark_dirty()
        await msg.answer(f"✅ Đã xóa <b>{count}</b> code <b>{tier}</b> (chưa dùng) khỏi kho.")
        
    elif target.lower() == "all":
        async with aiosqlite.connect(DB_PATH) as db:
            async with db.execute("SELECT COUNT(*) FROM codes WHERE is_used=0") as c:
                count = (await c.fetchone())[0]
            if count == 0:
                await msg.answer("⚠️ Kho code đang trống (không có code nào chưa dùng).")
                return
            await db.execute("DELETE FROM codes WHERE is_used=0")
            await db.commit()
        mark_dirty()
        await msg.answer(f"✅ Đã xóa toàn bộ <b>{count}</b> code chưa dùng khỏi kho.")
        
    else:
        code_text = target
        async with aiosqlite.connect(DB_PATH) as db:
            async with db.execute("SELECT tier, is_used FROM codes WHERE code=?", (code_text,)) as c:
                row = await c.fetchone()
            if not row:
                await msg.answer(f"❌ Không tìm thấy mã code <code>{esc(code_text)}</code> trong kho.")
                return
            await db.execute("DELETE FROM codes WHERE code=?", (code_text,))
            await db.commit()
        mark_dirty()
        status = "đã dùng" if row[1] == 1 else "chưa dùng"
        await msg.answer(f"✅ Đã xóa mã code <code>{esc(code_text)}</code> (Loại: {row[0]} - Trạng thái: {status}) khỏi kho.")

async def _adjust_tier_cost(msg: Message, tier_key: str, raw_amount: str, direction: str):
    try: new_cost = int(raw_amount)
    except ValueError: await msg.answer("❌ Giá phải là số nguyên!"); return
    if new_cost < 0 or new_cost > 100000: await msg.answer("❌ Giá phải từ 0 đến 100000!"); return
    old_cost = CODE_TIERS[tier_key]["cost"]
    note = ""
    if direction == "tang" and new_cost < old_cost: note = "\n⚠️ <i>Số mới thấp hơn số cũ (thực chất là giảm giá) — vẫn áp dụng.</i>"
    elif direction == "giam" and new_cost > old_cost: note = "\n⚠️ <i>Số mới cao hơn số cũ (thực chất là tăng giá) — vẫn áp dụng.</i>"
    CODE_TIERS[tier_key]["cost"] = new_cost
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("INSERT OR REPLACE INTO config (key,value) VALUES (?,?)", (f"tier_cost:{tier_key}", str(new_cost)))
        await db.commit()
    mark_dirty()
    emoji = CODE_TIERS[tier_key]["emoji"]
    await msg.answer(f"✅ <b>Đã đổi giá code {emoji} {tier_key}</b>\n\n💰 {old_cost} ➜ <b>{new_cost}</b> điểm/ref{note}")

@router.message(Command("tangref"))
async def tangref_cmd(msg: Message, bot: Bot):
    if not await _admin_guard(msg): return
    parts = msg.text.split()
    if len(parts) != 3:
        await msg.answer("📝 <b>2 cách dùng:</b>\n<code>/tangref 6H &lt;giá mới&gt;</code> — đổi giá code\n<code>/tangref &lt;user_id&gt; &lt;số_ref&gt;</code> — tặng ref")
        return
    key, raw = parts[1], parts[2]
    tier_key = key.strip().upper()
    if tier_key in CODE_TIERS:
        await _adjust_tier_cost(msg, tier_key, raw, "tang"); return
    try: target_id, amount = int(key), int(raw)
    except ValueError:
        await msg.answer(f"❌ <code>{esc(key)}</code> không phải tier và cũng không phải user_id!"); return
    if amount <= 0 or amount > 10000: await msg.answer("❌ Số ref phải từ 1 đến 10000!"); return
    target = await get_user(target_id)
    if not target: await msg.answer(f"❌ User <code>{target_id}</code> chưa /start!"); return
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET ref_count=ref_count+?, points=points+?, gifted_refs=gifted_refs+? WHERE user_id=?", (amount, amount, amount, target_id))
        await db.commit()
        async with db.execute("SELECT ref_count, points FROM users WHERE user_id=?", (target_id,)) as c: new_ref, new_points = await c.fetchone()
    mark_dirty()
    await msg.answer(f"✅ <b>Đã tặng ref!</b>\n\n👤 <code>{target_id}</code> — {esc(target[2])}\n🎁 +<b>{amount}</b> ref\n📊 Tổng ref: <b>{new_ref}</b>\n💰 Điểm: <b>{new_points}</b>")
    try: await bot.send_message(target_id, t(u_lang(target), "notify_gift", amount=amount, points=new_points))
    except Exception: pass

@router.message(Command("giamref"))
async def giamref_cmd(msg: Message):
    if not await _admin_guard(msg): return
    parts = msg.text.split()
    if len(parts) != 3:
        await msg.answer("📝 Cú pháp: <code>/giamref 6H &lt;giá mới&gt;</code>")
        return
    tier_key = parts[1].strip().upper()
    if tier_key not in CODE_TIERS:
        await msg.answer(f"❌ Tier không hợp lệ! Chỉ có: {', '.join(CODE_TIERS)}"); return
    await _adjust_tier_cost(msg, tier_key, parts[2], "giam")

@router.message(Command("truref"))
async def truref_cmd(msg: Message):
    if not await _admin_guard(msg): return
    parts = msg.text.split()
    if len(parts) != 3: await msg.answer("📝 Cú pháp: <code>/truref &lt;user_id&gt; &lt;số_ref&gt;</code>"); return
    try: target_id, amount = int(parts[1]), int(parts[2])
    except ValueError: await msg.answer("❌ user_id và số ref phải là số nguyên!"); return
    if amount <= 0 or amount > 100000: await msg.answer("❌ Số ref phải từ 1 đến 100000!"); return
    target = await get_user(target_id)
    if not target: await msg.answer(f"❌ User <code>{target_id}</code> chưa /start!"); return
    old_ref, old_points = target[6] or 0, target[10] or 0
    new_ref, new_points = max(0, old_ref - amount), max(0, old_points - amount)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET ref_count=?, points=?, admin_deducted=admin_deducted+? WHERE user_id=?", (new_ref, new_points, old_ref - new_ref, target_id))
        await db.commit()
    mark_dirty()
    await msg.answer(f"✅ <b>Đã trừ ref!</b>\n\n👤 <code>{target_id}</code> — {esc(target[2])}\n📊 Ref: {old_ref} ➜ <b>{new_ref}</b>\n💰 Điểm: {old_points} ➜ <b>{new_points}</b>")

@router.message(Command("userinfo"))
async def userinfo_cmd(msg: Message):
    if not await _admin_guard(msg): return
    parts = msg.text.split(maxsplit=1)
    if len(parts) < 2: await msg.answer("📝 Cú pháp: <code>/userinfo &lt;user_id&gt;</code>"); return
    try: target_id = int(parts[1])
    except ValueError: await msg.answer("❌ user_id phải là số!"); return
    u = await get_user(target_id)
    if not u: await msg.answer(f"❌ User <code>{target_id}</code> không tồn tại!"); return
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM users WHERE referrer_id=? AND ref_counted=1", (target_id,)) as c: valid = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE referrer_id=? AND ref_counted=0", (target_id,)) as c: pending = (await c.fetchone())[0]
        async with db.execute("SELECT tier, redeemed_at FROM redemptions WHERE user_id=? ORDER BY id DESC LIMIT 5", (target_id,)) as c: history = await c.fetchall()
        async with db.execute("SELECT 1 FROM admins WHERE user_id=?", (target_id,)) as c: is_db_admin = (await c.fetchone()) is not None
    text = (f"👤 <b>USER INFO</b>\n\n🆔 ID: <code>{u[0]}</code>\n📛 Tên: <b>{esc(u[2])}</b>\n🔗 @{esc(u[1] or '—')}\n🌐 Lang: {u[9] or '—'}\n👑 Admin: {'✅' if (target_id in ADMIN_IDS or is_db_admin) else '❌'}\n\n📊 <b>Thống kê mời:</b>\n  • Mời bởi: {f'<code>{u[3]}</code>' if u[3] else '—'}\n  • Tổng ref: <b>{u[6] or 0}</b>\n  • Hợp lệ: <b>{valid}</b>\n  • Chưa xác minh: <b>{pending}</b>\n  • Admin tặng: <b>{u[7] or 0}</b>\n  • Admin trừ: <b>{u[12] or 0}</b>\n  • Điểm: <b>{u[10] or 0}</b>\n")
    if history:
        text += "\n🎁 <b>5 lần đổi gần nhất:</b>\n"
        for tier, when in history: text += f"  • {tier} — {when}\n"
    await msg.answer(text)

@router.message(Command("check"))
async def check_cmd(msg: Message):
    if not await _admin_guard(msg): return
    parts = msg.text.split()
    if len(parts) != 2: await msg.answer("📝 Cú pháp: <code>/check &lt;user_id&gt;</code>"); return
    try: target_id = int(parts[1])
    except ValueError: await msg.answer("❌ user_id phải là số!"); return
    user = await get_user(target_id)
    if not user: await msg.answer(f"❌ User <code>{target_id}</code> không tồn tại!"); return
    ref_id, created_at = user[3], user[11]
    lines = ["🔍 <b>CHECK NGUỒN GỐC</b>\n", f"👤 User: <b>{esc(user[2])}</b> (<code>{target_id}</code>)", f"🕐 Tạo lúc: <code>{created_at}</code>"]
    if not ref_id:
        lines.append("\n🚫 <i>Không qua lời mời nào.</i>")
    else:
        referrer = await get_user(ref_id)
        rname = esc(referrer[2]) if referrer else "(không còn trong DB)"
        status = "✅ Đã xác minh" if user[4] else "⏳ Chưa xác minh"
        lines.append(f"\n🎯 Được mời bởi: <b>{rname}</b> (<code>{ref_id}</code>)\n📌 Trạng thái: {status}")
        async with aiosqlite.connect(DB_PATH) as db:
            async with db.execute(
                "SELECT user_id, full_name, created_at FROM users WHERE referrer_id=? AND user_id!=? AND date(created_at)=date(?) ORDER BY created_at",
                (ref_id, target_id, created_at)
            ) as c: siblings = await c.fetchall()
        if siblings:
            lines.append(f"\n⚠️ <b>{len(siblings)} tài khoản khác</b> cùng người mời, tạo <b>cùng ngày</b> — nghi ngờ clone:")
            for sid, sname, screated in siblings[:10]: lines.append(f"  • {esc(sname)} (<code>{sid}</code>) — <code>{screated}</code>")
            if len(siblings) > 10: lines.append(f"  ...+{len(siblings)-10}")
    await msg.answer("\n".join(lines))

@router.message(Command("canhbao"))
async def canhbao_cmd(msg: Message, bot: Bot):
    if not await _admin_guard(msg): return
    parts = msg.text.split(maxsplit=2)
    if len(parts) < 2: await msg.answer("📝 Cú pháp: <code>/canhbao &lt;user_id&gt; [nội dung tuỳ chọn]</code>"); return
    try: target_id = int(parts[1])
    except ValueError: await msg.answer("❌ user_id phải là số!"); return
    target = await get_user(target_id)
    if not target: await msg.answer(f"❌ User <code>{target_id}</code> chưa /start!"); return
    lang = u_lang(target)
    content = parts[2].strip() if len(parts) > 2 and parts[2].strip() else t(lang, "admin_warning_default")
    full_text = t(lang, "admin_warning_wrapper", content=content)
    try:
        await bot.send_message(target_id, full_text)
        await msg.answer(f"✅ <b>Đã gửi cảnh báo tới</b> <code>{target_id}</code> — {esc(target[2])}")
    except Exception as e:
        await msg.answer(f"❌ Không gửi được cảnh báo tới <code>{target_id}</code>: {esc(e)}")

@router.message(Command("adminstats"))
async def adminstats_cmd(msg: Message):
    if not await _admin_guard(msg): return
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM users") as c: total_users = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE ref_counted=1") as c: total_verified = (await c.fetchone())[0]
        async with db.execute("SELECT SUM(ref_count) FROM users") as c: total_refs = (await c.fetchone())[0] or 0
        async with db.execute("SELECT SUM(points) FROM users") as c: total_points = (await c.fetchone())[0] or 0
        async with db.execute("SELECT COUNT(*) FROM redemptions") as c: total_r = (await c.fetchone())[0]
        async with db.execute("SELECT tier, COUNT(*) FROM codes WHERE is_used=1 GROUP BY tier") as c: used_by = dict(await c.fetchall())
        async with db.execute("SELECT tier, COUNT(*) FROM codes WHERE is_used=0 GROUP BY tier") as c: avail_by = dict(await c.fetchall())
        async with db.execute("SELECT user_id, full_name, ref_count FROM users ORDER BY ref_count DESC LIMIT 10") as c: top = await c.fetchall()
        async with db.execute("SELECT COUNT(*) FROM admins") as c: db_admins = (await c.fetchone())[0]
    text = (f"📊 <b>ADMIN STATS</b>\n━━━━━━━━━━━━━━━━━━━━━━━━━\n\n👥 Tổng user: <b>{total_users}</b>\n✅ Đã xác minh: <b>{total_verified}</b>\n📈 Tổng ref: <b>{total_refs}</b>\n💰 Điểm lưu hành: <b>{total_points}</b>\n🎁 Lượt đổi: <b>{total_r}</b>\n👑 DB admins: <b>{db_admins}</b>\n\n📦 <b>Kho code:</b>\n")
    for tier in CODE_TIERS: text += f"  • {tier}: {avail_by.get(tier, 0)} còn / {used_by.get(tier, 0)} đã dùng\n"
    if top:
        text += "\n🏆 <b>Top 10 mời:</b>\n"
        for i, (uid, name, rc) in enumerate(top, 1): text += f"  {i}. {esc(name)} (<code>{uid}</code>) — {rc} ref\n"
    await msg.answer(text)

@router.message(Command("sync"))
async def sync_cmd(msg: Message):
    if not await _admin_guard(msg): return
    await msg.answer("🔄 Đang sync DB lên GitHub...")
    async with get_sync_lock(): ok = await github_upload_db()
    if ok: await msg.answer("✅ <b>Sync thành công!</b>")
    else: await msg.answer("❌ Sync thất bại! Check log Render.")

# ══════════════ MAIN ══════════════
async def main():
    start_health_server()
    dl_status = await github_download_db()
    if dl_status == "error" and not os.path.exists(DB_PATH):
        logging.error("❌ Không tải được DB từ GitHub và chưa có DB local -> dừng.")
        raise SystemExit(1)
    await init_db()
    bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML, link_preview_is_disabled=True))
    dp = Dispatcher(storage=MemoryStorage())
    dp.message.middleware(GateMiddleware())
    dp.message.middleware(RefCounterMiddleware())
    dp.include_router(router)
    
    # Set menu mặc định (Tiếng Việt)
    await bot.set_my_commands([
        BotCommand(command="start", description="Bắt đầu / Đăng ký"),
        BotCommand(command="mylink", description="Lấy link mời bạn bè"),
        BotCommand(command="stats", description="Xem tiến độ và đổi code"),
        BotCommand(command="myrefs", description="Danh sách người đã mời"),
        BotCommand(command="language", description="Đổi ngôn ngữ"),
        BotCommand(command="help", description="Hướng dẫn sử dụng"),
    ])
    # Set menu cho Admin
    for admin_id in ADMIN_IDS:
        try:
            await bot.set_my_commands([
                BotCommand(command="start", description="Bắt đầu"),
                BotCommand(command="xem", description="Xem lệnh Admin"),
                BotCommand(command="upcode", description="Upload code mới"),
                BotCommand(command="codes", description="Xem kho code"),
                BotCommand(command="xoacode", description="Xóa code khỏi kho"),
                BotCommand(command="tangref", description="Tặng ref cho user"),
                BotCommand(command="giamref", description="Đổi giá code"),
                BotCommand(command="truref", description="Trừ ref của user"),
                BotCommand(command="userinfo", description="Xem thông tin user"),
                BotCommand(command="check", description="Check user nghi clone"),
                BotCommand(command="canhbao", description="Gửi cảnh báo"),
                BotCommand(command="adminstats", description="Thống kê hệ thống"),
                BotCommand(command="sync", description="Đồng bộ DB lên GitHub"),
            ], scope=BotCommandScopeChat(chat_id=admin_id))
        except Exception:
            pass

    sync_task = asyncio.create_task(sync_loop())
    shutdown_evt = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try: loop.add_signal_handler(sig, shutdown_evt.set)
        except (NotImplementedError, RuntimeError): pass
    groups = await get_required_groups()
    logging.info("=" * 60)
    logging.info(f"🤖 BOT STARTED | Admin IDs: {ADMIN_IDS}")
    logging.info("=" * 60)
    polling_task = asyncio.create_task(dp.start_polling(bot, handle_signals=False))
    shutdown_task = asyncio.create_task(shutdown_evt.wait())
    try:
        await asyncio.wait({polling_task, shutdown_task}, return_when=asyncio.FIRST_COMPLETED)
        if shutdown_task.done():
            try: await dp.stop_polling()
            except RuntimeError: pass
        try: await asyncio.wait_for(polling_task, timeout=15)
        except (asyncio.TimeoutError, Exception): pass
    finally:
        shutdown_task.cancel()
        sync_task.cancel()
        await asyncio.gather(sync_task, shutdown_task, return_exceptions=True)
        if _sync_dirty:
            async with get_sync_lock(): await github_upload_db()
        await bot.session.close()
        logging.info("Bot stopped.")

if __name__ == "__main__":
    try: asyncio.run(main())
    except KeyboardInterrupt: print("\n👋 Bot stopped.")
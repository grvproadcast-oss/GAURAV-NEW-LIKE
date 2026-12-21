from flask import Flask, request, jsonify
import asyncio
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad
import binascii
import aiohttp
import requests
import json
import like_pb2
import visit_count_pb2
import uid_generator_pb2
import urllib3
import os
import threading
import uuid

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# ============================================================
# OB56 LIKE API (3-SET auto-split mode, NO Upstash Redis)
# - Auto-splits raw token_ind.json into 3 sets (e.g. 120->40/40/40, 150->50/50/50)
# - Maps visit tokens 1-1-1 across SET 1, SET 2, SET 3 (with safe wrap fallback)
# - Each SET completes after 30 successful UID attempts
# - After 90 India successes (3 x 30), wraps to SET 1 on the same logical day
# - Logical daily reset is 04:00 Asia/Kolkata
# - State is stored in a local JSON file (/tmp on Vercel, BASE_DIR locally)
# ============================================================
SET_SUCCESS_LIMIT = int(os.getenv("SET_SUCCESS_LIMIT", "30"))
MIN_LIKES_FOR_HIT = max(1, int(os.getenv("MIN_LIKES_FOR_HIT", "20")))
UID_MIN_HTTP200 = 0
MAX_CONCURRENT_LIKE_REQUESTS = max(1, int(os.getenv("MAX_CONCURRENT_LIKE_REQUESTS", "50")))
SET_COUNT = 3
ACTIVE_SET_COUNT = 3
STATE_RESET_HOUR = int(os.getenv("STATE_RESET_HOUR", "4"))
OTHER_REGION_DAILY_LIMIT = int(os.getenv("OTHER_REGION_DAILY_LIMIT", "300"))
SET_DIR_ENV = os.getenv("SET_DIR", "sets")
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SET_DIR = SET_DIR_ENV if os.path.isabs(SET_DIR_ENV) else os.path.join(BASE_DIR, SET_DIR_ENV)
STATE_TIMEZONE = os.getenv("STATE_TIMEZONE", "Asia/Kolkata")
IS_VERCEL = bool(os.getenv("VERCEL") or os.getenv("VERCEL_ENV"))
DEFAULT_STATE_FILE = "/tmp/set_state.json" if IS_VERCEL else os.path.join(BASE_DIR, "set_state.json")
STATE_FILE = os.getenv("STATE_FILE", DEFAULT_STATE_FILE)

if not 0 <= STATE_RESET_HOUR <= 23:
    raise RuntimeError("STATE_RESET_HOUR must be between 0 and 23")

SUPPORTED_REGIONS = [
    "IND", "BR", "US", "ID", "TH", "VN", "ME", "SG", "PK", "BD",
    "EUROPE", "RU", "NA", "SAC", "TW"
]

REGION_TOKEN_FILES = {
    "IND": ("token_ind.json", "token_ind_visit.json"),
    "BR": ("token_br.json", "token_br_visit.json"),
    "US": ("token_us.json", "token_us_visit.json"),
    "ID": ("token_id.json", "token_id_visit.json"),
    "TH": ("token_th.json", "token_th_visit.json"),
    "VN": ("token_vn.json", "token_vn_visit.json"),
    "ME": ("token_me.json", "token_me_visit.json"),
    "SG": ("token_sg.json", "token_sg_visit.json"),
    "PK": ("token_pk.json", "token_pk_visit.json"),
    "BD": ("token_bd.json", "token_bd_visit.json"),
    "EUROPE": ("token_europe.json", "token_europe_visit.json"),
    "RU": ("token_ru.json", "token_ru_visit.json"),
    "NA": ("token_na.json", "token_na_visit.json"),
    "SAC": ("token_sac.json", "token_sac_visit.json"),
    "TW": ("token_tw.json", "token_tw_visit.json"),
}

_STATE_LOCK = threading.Lock()
_REGION_LOCKS = {region: threading.Lock() for region in SUPPORTED_REGIONS}


def normalize_region(region):
    return (region or "").strip().upper()


def get_region_server_url(region):
    region = normalize_region(region)
    if region == "IND":
        return "https://client.ind.freefiremobile.com"
    if region in {"BR", "US", "SAC", "NA"}:
        return "https://client.us.freefiremobile.com"
    return "https://clientbp.ggpolarbear.com"


def _region_active_set_count(region):
    return SET_COUNT if normalize_region(region) == "IND" else 1


def _region_cycle_limit(region):
    return SET_SUCCESS_LIMIT * _region_active_set_count(region)


def _region_daily_limit(region):
    if normalize_region(region) == "IND":
        return _region_cycle_limit(region)
    return OTHER_REGION_DAILY_LIMIT


def _set_dir(set_no):
    return os.path.join(SET_DIR, f"set_{int(set_no)}")


def _set_token_path(set_no, region, for_visit=False):
    like_file, visit_file = REGION_TOKEN_FILES[region]
    return os.path.join(_set_dir(set_no), visit_file if for_visit else like_file)


def _read_valid_tokens(path):
    if not path or not os.path.exists(path):
        return []
    try:
        with open(path, "r", encoding="utf-8") as f:
            tokens = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError, OSError, TypeError) as exc:
        print(f"Token file load error: {path}: {exc}")
        return []

    if not isinstance(tokens, list):
        return []

    valid = []
    for item in tokens:
        if isinstance(item, dict):
            token = str(item.get("token", "")).strip()
            if token:
                valid.append({**item, "token": token})
    return valid


def _find_raw_token_file(region, for_visit=False):
    like_file, visit_file = REGION_TOKEN_FILES[region]
    filename = visit_file if for_visit else like_file
    candidates = [
        os.path.join(BASE_DIR, filename),
        os.path.join(os.path.dirname(BASE_DIR), "ob56 fix api", filename),
        os.path.join(SET_DIR, "set_1", filename),
    ]
    for candidate in candidates:
        if os.path.exists(candidate):
            return candidate
    return None


def _split_tokens_for_set(tokens, set_no, total_sets=SET_COUNT):
    if not tokens:
        return []
    idx = max(1, min(int(set_no), total_sets)) - 1
    total = len(tokens)
    start = (idx * total) // total_sets
    end = ((idx + 1) * total) // total_sets
    return tokens[start:end]


def _state_date():
    try:
        from zoneinfo import ZoneInfo
        from datetime import datetime, timedelta
        now = datetime.now(ZoneInfo(STATE_TIMEZONE))
        logical_now = now - timedelta(hours=STATE_RESET_HOUR)
        return logical_now.date().isoformat()
    except Exception as exc:
        raise RuntimeError(f"Invalid STATE_TIMEZONE={STATE_TIMEZONE!r}: {exc}")


def _load_all_states():
    if not os.path.exists(STATE_FILE):
        return {}
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def _save_all_states(data):
    parent = os.path.dirname(STATE_FILE)
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp_path = os.path.join(parent or ".", f".{os.path.basename(STATE_FILE)}.{uuid.uuid4().hex}.tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp_path, STATE_FILE)


def _derive_state(region, date_str, cycle_successes, daily_total=None):
    region = normalize_region(region)
    cycle_successes = max(0, int(cycle_successes or 0))
    daily_total = max(0, int(daily_total if daily_total is not None else cycle_successes))
    region_set_count = _region_active_set_count(region)
    daily_limit = _region_daily_limit(region)

    if region_set_count == 1:
        return {
            "region": region,
            "date": date_str,
            "active_set": 1,
            "success_count": cycle_successes,
            "cycle_successes": cycle_successes,
            "total_successes": daily_total,
            "daily_limit": daily_limit,
            "daily_complete": cycle_successes >= daily_limit,
            "reset_time": f"{STATE_RESET_HOUR:02d}:00 {STATE_TIMEZONE}",
        }

    cycle_limit = _region_cycle_limit(region)
    cycle_successes %= cycle_limit
    active_set = (cycle_successes // SET_SUCCESS_LIMIT) + 1
    success_count = cycle_successes % SET_SUCCESS_LIMIT
    return {
        "region": region,
        "date": date_str,
        "active_set": active_set,
        "success_count": success_count,
        "cycle_successes": cycle_successes,
        "total_successes": daily_total,
        "daily_limit": daily_limit,
        "daily_complete": False,
        "reset_time": f"{STATE_RESET_HOUR:02d}:00 {STATE_TIMEZONE}",
    }


def get_set_state(region):
    region = normalize_region(region)
    date_str = _state_date()
    key = f"{region}:{date_str}"
    with _STATE_LOCK:
        all_states = _load_all_states()
        entry = all_states.get(key) or {"cycle": 0, "daily_total": 0}
        cycle = int(entry.get("cycle", 0) or 0)
        daily_total = int(entry.get("daily_total", 0) or 0)
        if _region_active_set_count(region) > 1:
            cycle %= _region_cycle_limit(region)
        return _derive_state(region, date_str, cycle, daily_total)


def record_successes(region, successful_count):
    region = normalize_region(region)
    successful_count = max(0, int(successful_count))
    date_str = _state_date()
    key = f"{region}:{date_str}"

    with _STATE_LOCK:
        all_states = _load_all_states()
        entry = all_states.get(key) or {"cycle": 0, "daily_total": 0}
        before_cycle = int(entry.get("cycle", 0) or 0)
        before_total = int(entry.get("daily_total", 0) or 0)

        if successful_count == 0:
            state = _derive_state(region, date_str, before_cycle, before_total)
            return state | {"rotated": False, "completed_set": None, "applied_successes": 0}

        is_ind = region == "IND"
        daily_limit = _region_daily_limit(region)

        if is_ind:
            cycle_limit = _region_cycle_limit(region)
            before_cycle %= cycle_limit
            applied = successful_count
            after_cycle = (before_cycle + applied) % cycle_limit
            after_total = before_total + applied
            wrapped = (before_cycle + applied) >= cycle_limit
        else:
            if before_cycle >= daily_limit:
                state = _derive_state(region, date_str, before_cycle, before_total)
                return state | {"rotated": False, "completed_set": None, "applied_successes": 0}
            applied = min(successful_count, daily_limit - before_cycle)
            after_cycle = before_cycle + applied
            after_total = before_total + applied
            wrapped = False

        all_states[key] = {"cycle": after_cycle, "daily_total": after_total}
        _save_all_states(all_states)

        before_state = _derive_state(region, date_str, before_cycle, before_total)
        after_state = _derive_state(region, date_str, after_cycle, after_total)
        return after_state | {
            "rotated": wrapped or before_state["active_set"] != after_state["active_set"],
            "completed_set": SET_COUNT if wrapped else (
                before_state["active_set"] if before_state["active_set"] != after_state["active_set"] else None
            ),
            "applied_successes": applied,
        }


def load_set_tokens(set_no, region, for_visit=False):
    region = normalize_region(region)
    if region not in REGION_TOKEN_FILES:
        return []

    set_idx = max(1, min(int(set_no), SET_COUNT))
    explicit_path = _set_token_path(set_idx, region, for_visit)

    if for_visit:
        explicit_visit = _read_valid_tokens(explicit_path)
        if explicit_visit:
            return [explicit_visit[(set_idx - 1) % len(explicit_visit)]]
        raw_path = _find_raw_token_file(region, for_visit=True)
        raw_visit = _read_valid_tokens(raw_path)
        if not raw_visit:
            return []
        return [raw_visit[(set_idx - 1) % len(raw_visit)]]

    raw_path = _find_raw_token_file(region, for_visit=False)
    raw_tokens = _read_valid_tokens(raw_path)
    if raw_tokens:
        return _split_tokens_for_set(raw_tokens, set_idx, SET_COUNT)

    return _read_valid_tokens(explicit_path)


def encrypt_message(plaintext):
    key = b'4>!?DMF*4U+:T$.4'
    iv = b'tru1*eN!tIC.b}j~'
    cipher = AES.new(key, AES.MODE_CBC, iv)
    return binascii.hexlify(cipher.encrypt(pad(plaintext, AES.block_size))).decode("utf-8")


def create_protobuf_message(user_id, region):
    message = like_pb2.like()
    message.uid = int(user_id)
    message.region = region
    return message.SerializeToString()


def create_protobuf_for_profile_check(uid):
    message = uid_generator_pb2.uid_generator()
    message.krishna_ = int(uid)
    message.teamXdarks = 1
    return message.SerializeToString()


def enc_profile_check_payload(uid):
    return encrypt_message(create_protobuf_for_profile_check(uid))


async def send_single_like_request(session, encrypted_like_payload, token_dict, url):
    token_value = str(token_dict.get("token", "")).strip()
    if not token_value:
        return 999

    headers = {
        "User-Agent": "Dalvik/2.1.0 (Linux; U; Android 9; ASUS_Z01QD Build/PI)",
        "Connection": "Keep-Alive",
        "Accept-Encoding": "gzip",
        "Authorization": f"Bearer {token_value}",
        "Content-Type": "application/x-www-form-urlencoded",
        "X-GA": "v1 1",
        "X-Unova": "1",
        "ReleaseVersion": "OB56",
    }
    try:
        async with session.post(
            url,
            data=bytes.fromhex(encrypted_like_payload),
            headers=headers,
            timeout=aiohttp.ClientTimeout(total=10),
        ) as response:
            await response.read()
            status = int(response.status)
            if status != 200:
                print(f"LikeProfile HTTP {status} for token {token_value[:10]}...")
            return status
    except asyncio.TimeoutError:
        print(f"LikeProfile timeout for token {token_value[:10]}...")
        return 998
    except Exception as exc:
        print(f"LikeProfile exception for token {token_value[:10]}...: {exc}")
        return 997


async def send_all_like_tokens(uid, region, like_api_url, tokens):
    if not tokens:
        return []

    payload = encrypt_message(create_protobuf_message(uid, region))
    connector = aiohttp.TCPConnector(limit=MAX_CONCURRENT_LIKE_REQUESTS, ssl=False)
    timeout = aiohttp.ClientTimeout(total=15)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        tasks = [
            send_single_like_request(session, payload, token, like_api_url)
            for token in tokens
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)

    normalized = [r if isinstance(r, int) else 997 for r in results]
    successes = sum(1 for r in normalized if r == 200)
    print(
        f"Attempted {len(normalized)} LikeProfile requests from active SET. "
        f"HTTP-200 successes={successes}; non-200/errors={len(normalized)-successes}"
    )
    return normalized


def make_profile_check_request(encrypted_profile_payload, region, token_dict, http_session=None):
    token_value = str(token_dict.get("token", "")).strip()
    if not token_value:
        return None

    url = f"{get_region_server_url(region)}/GetPlayerPersonalShow"
    headers = {
        "User-Agent": "Dalvik/2.1.0 (Linux; U; Android 9; ASUS_Z01QD Build/PI)",
        "Connection": "Keep-Alive",
        "Accept-Encoding": "gzip",
        "Authorization": f"Bearer {token_value}",
        "Content-Type": "application/x-www-form-urlencoded",
        "X-GA": "v1 1",
        "ReleaseVersion": "OB56",
    }
    try:
        client = http_session or requests
        response = client.post(
            url,
            data=bytes.fromhex(encrypted_profile_payload),
            headers=headers,
            verify=False,
            timeout=10,
        )
        response.raise_for_status()
        return decode_protobuf_profile_info(response.content)
    except requests.exceptions.HTTPError as exc:
        print(f"Profile HTTP error: {exc.response.status_code}")
    except requests.exceptions.RequestException as exc:
        print(f"Profile request error: {exc}")
    except Exception as exc:
        print(f"Profile decode/request error: {exc}")
    return None


def decode_protobuf_profile_info(binary_data):
    try:
        items = visit_count_pb2.Info()
        items.ParseFromString(binary_data)
        return items
    except Exception as exc:
        print(f"Error decoding profile protobuf: {exc}")
        return None


app = Flask(__name__)


@app.route("/health", methods=["GET"])
def health():
    return jsonify({
        "status": "ok",
        "version": "OB56",
        "sets": SET_COUNT,
        "active_sets": ACTIVE_SET_COUNT,
        "auto_split_like_tokens": True,
        "visit_token_mapping": "1-1-1_per_set",
        "set_success_limit": SET_SUCCESS_LIMIT,
        "minimum_actual_likes_for_hit": MIN_LIKES_FOR_HIT,
        "state_backend": "local_json",
        "state_file": STATE_FILE,
        "state_timezone": STATE_TIMEZONE,
        "state_reset_hour": STATE_RESET_HOUR,
    })


@app.route("/like", methods=["GET"])
def handle_requests():
    uid_param = request.args.get("uid") or request.args.get("UID")
    region = normalize_region(request.args.get("server_name") or request.args.get("region"))

    if not uid_param or not region:
        return jsonify({"error": "UID and server_name are required"}), 400
    if region not in SUPPORTED_REGIONS:
        return jsonify({"error": f"Unsupported server region: {region}", "supported_regions": SUPPORTED_REGIONS}), 400

    region_lock = _REGION_LOCKS[region]
    if not region_lock.acquire(blocking=False):
        return jsonify({
            "error": "Another /like request is currently processing this region",
            "Region": region,
            "status": 429,
        }), 429

    profile_session = None
    try:
        state_before = get_set_state(region)
        if state_before["daily_complete"]:
            return jsonify({
                "error": "Daily limit reached for this region",
                "Region": region,
                "Date": state_before["date"],
                "DailySuccesses": state_before["total_successes"],
                "DailyLimit": state_before["daily_limit"],
                "NextStart": f"{STATE_RESET_HOUR:02d}:00 {STATE_TIMEZONE}",
                "status": 3,
            }), 429

        active_set = int(state_before["active_set"])
        like_tokens = load_set_tokens(active_set, region, for_visit=False)
        visit_tokens = load_set_tokens(active_set, region, for_visit=True)
        if not like_tokens:
            return jsonify({"error": f"No like tokens loaded for SET {active_set}/{region}"}), 503
        if not visit_tokens:
            return jsonify({"error": f"No visit tokens loaded for SET {active_set}/{region}"}), 503

        print(
            f"{region}: SET {active_set}; like_tokens={len(like_tokens)}; "
            f"visit_tokens={len(visit_tokens)}; counter={state_before['success_count']}/{SET_SUCCESS_LIMIT}"
        )

        encrypted_profile = enc_profile_check_payload(uid_param)
        visit_token = visit_tokens[0]
        profile_session = requests.Session()
        before_info = make_profile_check_request(
            encrypted_profile, region, visit_token, http_session=profile_session
        )
        before_account = getattr(before_info, "AccountInfo", None) if before_info is not None else None
        if before_account is None or int(getattr(before_account, "UID", 0) or 0) <= 0:
            return jsonify({
                "error": "Before-like profile check failed; no reliable baseline was available",
                "Region": region,
                "ActiveSetUsed": active_set,
                "ProfileCheckBeforeSuccess": False,
                "UIDRequestSuccess": False,
                "AppliedSuccessCount": 0,
                "status": 2,
            }), 502
        before_likes = int(before_account.Likes)

        like_api_url = f"{get_region_server_url(region)}/LikeProfile"
        loop = asyncio.new_event_loop()
        try:
            asyncio.set_event_loop(loop)
            results = loop.run_until_complete(
                send_all_like_tokens(uid_param, region, like_api_url, like_tokens)
            )
        finally:
            loop.close()
            asyncio.set_event_loop(None)

        successful_like_requests = sum(1 for result in results if result == 200)

        after_info = make_profile_check_request(
            encrypted_profile, region, visit_token, http_session=profile_session
        )
        after_account = getattr(after_info, "AccountInfo", None) if after_info is not None else None
        after_profile_ok = after_account is not None and int(getattr(after_account, "UID", 0) or 0) > 0
        if after_profile_ok:
            after_likes = int(after_account.Likes)
            actual_uid = int(after_account.UID)
            nickname = str(after_account.PlayerNickname or "N/A")
            actual_likes_increase = after_likes - before_likes
        else:
            after_likes = before_likes
            actual_uid = int(uid_param)
            nickname = "N/A"
            actual_likes_increase = 0

        uid_success = bool(after_profile_ok and actual_likes_increase >= MIN_LIKES_FOR_HIT)
        counter_after = record_successes(region, 1 if uid_success else 0)

        return jsonify({
            "UID": actual_uid,
            "Region": region,
            "ActiveSetUsed": active_set,
            "LikeTokenFile": REGION_TOKEN_FILES[region][0],
            "VisitTokenFile": REGION_TOKEN_FILES[region][1],
            "TokensAttempted": len(like_tokens),
            "LikeProfileHTTP200Successes": successful_like_requests,
            "LikeProfileNon200OrErrors": len(results) - successful_like_requests,
            "ProfileCheckBeforeSuccess": True,
            "ProfileCheckAfterSuccess": bool(after_profile_ok),
            "MinimumActualLikesRequired": MIN_LIKES_FOR_HIT,
            "ActualLikesIncrease": actual_likes_increase,
            "UIDRequestSuccess": bool(uid_success),
            "SetSuccessCount": int(counter_after["success_count"]),
            "NextActiveSet": int(counter_after["active_set"]),
            "SetRotated": bool(counter_after["rotated"]),
            "CompletedSet": counter_after["completed_set"],
            "AppliedHTTP200Successes": int(counter_after["applied_successes"]),
            "AppliedLikeBasedSuccesses": int(counter_after["applied_successes"]),
            "AppliedSuccessCount": int(counter_after["applied_successes"]),
            "DailyTotalSuccesses": int(counter_after["total_successes"]),
            "CycleSuccesses": int(counter_after["cycle_successes"]),
            "ResetTime": f"{STATE_RESET_HOUR:02d}:00 {STATE_TIMEZONE}",
            "DailyLimit": int(counter_after["daily_limit"]),
            "DailyComplete": bool(counter_after["daily_complete"]),
            "LikesbeforeCommand": before_likes,
            "LikesafterCommand": after_likes,
            "LikesGivenByAPI": actual_likes_increase,
            "PlayerNickname": nickname,
            "status": 1 if uid_success else 2,
            "MinimumHTTP200Required": UID_MIN_HTTP200,
        })

    except Exception as exc:
        print(f"/like failed: {type(exc).__name__}: {exc}")
        return jsonify({"error": str(exc), "status": 500}), 500
    finally:
        if profile_session is not None:
            profile_session.close()
        region_lock.release()


@app.route("/set_state", methods=["GET"])
def set_state():
    secret = os.getenv("INTERNAL_ADMIN_SECRET", "")
    supplied = request.headers.get("X-Admin-Secret", "")
    if not secret or supplied != secret:
        return jsonify({"error": "Forbidden"}), 403

    region = normalize_region(request.args.get("region"))
    if region:
        if region not in SUPPORTED_REGIONS:
            return jsonify({"error": "Unsupported region"}), 400
        return jsonify(get_set_state(region))

    return jsonify({item: get_set_state(item) for item in SUPPORTED_REGIONS})


@app.route("/token_info", methods=["GET"])
def token_info():
    secret = os.getenv("INTERNAL_ADMIN_SECRET", "")
    supplied = request.headers.get("X-Admin-Secret", "")
    if not secret or supplied != secret:
        return jsonify({"error": "Forbidden"}), 403

    info = {}
    for region in SUPPORTED_REGIONS:
        region_info = {}
        for set_no in range(1, SET_COUNT + 1):
            region_info[f"SET{set_no}"] = {
                "like_tokens": len(load_set_tokens(set_no, region, False)),
                "visit_tokens": len(load_set_tokens(set_no, region, True)),
            }
        info[region] = region_info
    return jsonify(info)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5001, debug=True, use_reloader=False)

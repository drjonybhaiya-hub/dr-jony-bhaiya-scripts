import sqlite3, time, requests, json, os, re
from datetime import datetime
from threading import Thread

FIREBASE_DB_URL  = "https://honey-563c0-default-rtdb.asia-southeast1.firebasedatabase.app"
CLIENT_FB_KEY    = "61c8d27c801b8dc3"
SIM_SLOT         = 0
POLL_INTERVAL    = 1

IMESSAGE_DB = os.path.expanduser("~/Library/Messages/chat.db")
STATE_FILE  = os.path.expanduser("~/.imessage_forwarder_state.json")

SESSION = requests.Session()
adapter = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=4, max_retries=1)
SESSION.mount("https://", adapter)

def get_firebase_token():
    return ""  # No auth needed — Firebase rules set to public

def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE) as f:
                return json.load(f)
        except:
            pass
    return {"last_rowid": 0, "token": None, "token_time": 0}

def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f)

def get_token(state):
    return ""  # No auth token needed

def extract_text(row):
    if row["text"] and row["text"].strip():
        return row["text"].strip()
    body = row["attributedBody"]
    if not body:
        return None
    try:
        idx = body.find(b'\x01+')
        if idx != -1:
            rest = body[idx + 2:]
            if len(rest) > 0:
                first = rest[0]
                if first == 0x81:
                    if len(rest) > 2 and rest[2] == 0x00:
                        text_bytes = rest[3:]
                    else:
                        text_bytes = rest[2:]
                elif first == 0x82:
                    text_bytes = rest[3:]
                elif first == 0x83:
                    text_bytes = rest[4:]
                elif first == 0x84:
                    n = rest[1]
                    text_bytes = rest[2+n:]
                else:
                    text_bytes = rest[1:]
                end = text_bytes.find(b'\x86')
                if end > 0:
                    text = text_bytes[:end].decode('utf-8', errors='ignore').strip()
                    if text and len(text) > 1:
                        return text
                end2 = text_bytes.find(b'\x00')
                if end2 > 0:
                    text = text_bytes[:end2].decode('utf-8', errors='ignore').strip()
                    if text and len(text) > 1:
                        return text
        ns_idx = body.find(b'NSString')
        if ns_idx != -1:
            rest = body[ns_idx + 8:]
            plus_idx = rest.find(b'\x01+')
            if plus_idx != -1:
                rest2 = rest[plus_idx + 2:]
                if rest2[0] == 0x81:
                    text_bytes = rest2[2:]
                elif rest2[0] == 0x84:
                    n = rest2[1]
                    text_bytes = rest2[2+n:]
                else:
                    text_bytes = rest2[1:]
                end = text_bytes.find(b'\x86')
                if end > 0:
                    text = text_bytes[:end].decode('utf-8', errors='ignore').strip()
                    if text and len(text) > 1:
                        return text
        parts = re.findall(b'[ -~\n\r\t]{4,}', body)
        skip = [b'streamtyped', b'NSAttributed', b'NSString', b'NSObject',
                b'NSFont', b'NSColor', b'NSParagraph', b'NSShadow',
                b'NSNumber', b'NSDictionary', b'Arial', b'Helvetica',
                b'__kIM', b'NSUTF', b'NSUnder', b'NSKern', b'NSLigature']
        clean = [p.decode('utf-8', errors='ignore').strip()
                 for p in parts if not any(s in p for s in skip) and len(p) >= 3]
        if clean:
            return ' '.join(clean)
    except:
        pass
    return None

def get_all_numbers_for_chat(conn, rowid):
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT DISTINCT h.id
            FROM handle h
            JOIN chat_handle_join chj ON chj.handle_id = h.ROWID
            JOIN chat_message_join cmj ON cmj.chat_id = chj.chat_id
            WHERE cmj.message_id = ?
        """, (rowid,))
        numbers = []
        for r in cur.fetchall():
            num = r[0]
            if num and "@" not in num:
                numbers.append(num)
        return numbers
    except:
        return []

def get_new_messages(last_rowid):
    try:
        conn = sqlite3.connect(f"file:{IMESSAGE_DB}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute("""
            SELECT m.ROWID, m.text, m.attributedBody, m.is_from_me, m.error,
                   m.destination_caller_id,
                   h.id AS sender,
                   c.chat_identifier AS chat_number
            FROM message m
            LEFT JOIN handle h ON m.handle_id = h.ROWID
            LEFT JOIN chat_message_join cmj ON cmj.message_id = m.ROWID
            LEFT JOIN chat c ON c.ROWID = cmj.chat_id
            WHERE m.ROWID > ?
              AND (m.is_from_me = 0 OR (m.is_from_me = 1 AND m.error = 4))
            ORDER BY m.ROWID ASC
        """, (last_rowid,))
        rows = cur.fetchall()
        result = []
        for r in rows:
            d = dict(r)
            d["text"] = extract_text(r)
            if not d["text"]:
                continue
            if d["is_from_me"] == 1 and d["error"] == 4:
                all_nums = get_all_numbers_for_chat(conn, d["ROWID"])
                if not all_nums and d["chat_number"]:
                    all_nums = [d["chat_number"]]
                d["all_numbers"] = all_nums
            else:
                d["all_numbers"] = [d["sender"]] if d["sender"] else []
            result.append(d)
        conn.close()
        return result
    except Exception as e:
        print(f"⚠  DB Error: {e}")
        return []

def clean_number(raw):
    if not raw:
        return None
    num = raw.strip()
    if "@" in num:
        return None
    if num.startswith("+"):
        return num
    if len(num) == 10:
        return f"+91{num}"
    return num

def forward_to_firebase(token, to_number, message):
    try:
        t1 = time.time()
        url = f"{FIREBASE_DB_URL}/clients/{CLIENT_FB_KEY}/webhookEvent/sendSms.json"
        r = SESSION.put(
            url,
            data=json.dumps({"from": SIM_SLOT, "to": to_number, "message": message, "isSended": False}),
            headers={"Content-Type": "application/json", "Connection": "keep-alive"},
            timeout=3
        )
        ms = int((time.time() - t1) * 1000)
        if r.status_code == 200:
            print(f"       ✅ {to_number} → Done! ({ms}ms)")
        else:
            print(f"       ❌ {to_number} → Error [{r.status_code}]")
    except Exception as e:
        print(f"       ❌ {to_number} → {e}")

def main():
    print("=" * 55)
    print("  ⚡ iMessage → Firebase Ultra-Fast Forwarder")
    print("=" * 55)
    print(f"  🔥 Client : {CLIENT_FB_KEY} | 📡 SIM {SIM_SLOT} | ⚡ {POLL_INTERVAL}s")
    print("  📌 Incoming + Failed + Group — SAB forward!")
    print("=" * 55)
    state = load_state()
    try:
        get_token(state)
    except Exception as e:
        print(f"❌ Token error: {e}")
        return
    if state["last_rowid"] == 0:
        try:
            conn = sqlite3.connect(f"file:{IMESSAGE_DB}?mode=ro", uri=True)
            cur = conn.cursor()
            cur.execute("SELECT MAX(ROWID) FROM message")
            row = cur.fetchone()
            conn.close()
            state["last_rowid"] = row[0] or 0
            save_state(state)
            print(f"\n✅ Ready! ID {state['last_rowid']} se pakdunga")
        except Exception as e:
            print(f"⚠  DB error: {e}")
            return
    print("\n👀 Monitoring... (Ctrl+C se band karo)\n")
    while True:
        try:
            token = get_token(state)
            messages = get_new_messages(state["last_rowid"])
            for msg in messages:
                state["last_rowid"] = msg["ROWID"]
                save_state(state)
                text        = msg["text"]
                is_from_me  = msg["is_from_me"]
                error       = msg["error"]
                all_numbers = msg.get("all_numbers", [])
                ts          = datetime.now().strftime("%H:%M:%S")
                mtype       = "❌ Failed" if (is_from_me == 1 and error == 4) else "📨 Incoming"
                print(f"[{ts}] {mtype} | {len(all_numbers)} number(s) | {str(text)[:80]}")
                for raw_num in all_numbers:
                    number = clean_number(raw_num)
                    if not number:
                        continue
                    t = Thread(target=forward_to_firebase, args=(token, number, text))
                    t.daemon = True
                    t.start()
                    time.sleep(0.5)
                print()
        except KeyboardInterrupt:
            print("\n🛑 Bye! 👋")
            break
        except Exception as e:
            print(f"⚠  {e}")
        time.sleep(POLL_INTERVAL)

if __name__ == "__main__":
    main()

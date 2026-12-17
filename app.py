import os, json, uuid, subprocess, datetime, threading, secrets, shutil, gzip, smtplib, tempfile, re, urllib.request
from email.message import EmailMessage
from pathlib import Path
import boto3
from fastapi import FastAPI, HTTPException, Depends, Request
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

DATA = Path(os.getenv("DATA_DIR", "/data")); STORE = DATA / "backups"; STORE.mkdir(parents=True, exist_ok=True)
CFG, HIST, SETTINGS = DATA / "jobs.json", DATA / "history.json", DATA / "settings.json"
MSSQL_SHARE = Path(os.getenv("MSSQL_SHARE", "/mssql-share"))        # same folder SQL Server writes .bak to
MSSQL_SERVER_DIR = os.getenv("MSSQL_SERVER_DIR", "/var/opt/mssql/backup")
USER, PASS = os.getenv("ADMIN_USER", "admin"), os.getenv("ADMIN_PASSWORD", "")
lock = threading.Lock(); sched = BackgroundScheduler(); security = HTTPBasic(auto_error=False)

def auth(c: HTTPBasicCredentials = Depends(security)):
    if not PASS: return
    if not c or not (secrets.compare_digest(c.username, USER) and secrets.compare_digest(c.password, PASS)):
        raise HTTPException(401, headers={"WWW-Authenticate": "Basic"})

app = FastAPI(dependencies=[Depends(auth)])
load = lambda p, d: json.loads(p.read_text()) if p.exists() else d
def save(p, v):
    with lock: p.write_text(json.dumps(v, indent=1))

def s3(d):
    return boto3.client("s3", endpoint_url=d.get("endpoint") or None, region_name=d.get("region") or None,
        aws_access_key_id=d.get("key") or None, aws_secret_access_key=d.get("secret") or None)

def dump(j, out: Path) -> Path:
    t, h, p, u, pw, db = j["type"], j["host"], str(j.get("port") or ""), j.get("user", ""), j.get("password", ""), j.get("database", "")
    env = dict(os.environ)
    def pipe(cmd, dest):
        with gzip.open(dest, "wb") as f:
            pr = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
            shutil.copyfileobj(pr.stdout, f); err = pr.stderr.read().decode()
            if pr.wait(): raise RuntimeError(err[-800:])
        return dest
    def run(cmd):
        r = subprocess.run(cmd, capture_output=True, env=env, text=True)
        if r.returncode: raise RuntimeError(r.stderr[-800:])
    if t == "mysql":
        env["MYSQL_PWD"] = pw
        cmd = ["mysqldump", "-h", h, "-P", p or "3306", "-u", u, "--single-transaction", "--routines", "--events"]
        return pipe(cmd + ([db] if db else ["--all-databases"]), out.with_suffix(".sql.gz"))
    if t == "postgres":
        env["PGPASSWORD"] = pw
        if db:
            f = out.with_suffix(".dump"); run(["pg_dump", "-h", h, "-p", p or "5432", "-U", u, "-Fc", "-f", str(f), db]); return f
        return pipe(["pg_dumpall", "-h", h, "-p", p or "5432", "-U", u], out.with_suffix(".sql.gz"))
    if t == "mongodb":
        f = out.with_suffix(".archive.gz")
        uri = j.get("uri") or f"mongodb://{h}:{p or 27017}"
        cmd = ["mongodump", f"--uri={uri}", f"--archive={f}", "--gzip"]
        if u: cmd += ["-u", u, "-p", pw, "--authenticationDatabase", j.get("authdb") or "admin"]
        if db: cmd += ["--db", db]
        run(cmd); return f
    if t == "mssql":
        import pymssql
        name = out.name + ".bak"
        c = pymssql.connect(server=h, port=int(p or 1433), user=u, password=pw, autocommit=True, login_timeout=15)
        cur = c.cursor()
        cur.execute(f"BACKUP DATABASE [{db}] TO DISK = N'{MSSQL_SERVER_DIR}/{name}' WITH INIT, COMPRESSION, CHECKSUM")
        c.close()
        src = MSSQL_SHARE / name
        if not src.exists(): raise RuntimeError(f"Backup ran but {src} is not visible; mount SQL Server's backup folder at {MSSQL_SHARE}")
        dest = out.parent / name; shutil.move(str(src), dest); return dest
    raise RuntimeError("unknown type")

def run_job(jid):
    j = next((x for x in load(CFG, []) if x["id"] == jid), None)
    if not j: return
    rec = {"id": uuid.uuid4().hex[:10], "job": jid, "name": j["name"], "time": datetime.datetime.now().isoformat(timespec="seconds"), "status": "running", "dest": j["dest"]["kind"]}
    hist = load(HIST, []); hist.insert(0, rec); save(HIST, hist)
    try:
        d = STORE / jid; d.mkdir(exist_ok=True)
        f = dump(j, d / f"{j['name'].replace(' ', '_')}_{datetime.datetime.now():%Y%m%d_%H%M%S}")
        rec["size"] = f.stat().st_size
        if j["dest"]["kind"] == "s3":
            key = (j["dest"].get("prefix", "").strip("/") + "/" + f.name).lstrip("/")
            s3(j["dest"]).upload_file(str(f), j["dest"]["bucket"], key); f.unlink(); rec["file"] = key
        else: rec["file"] = str(f)
        rec["status"] = "ok"
    except Exception as e:
        rec["status"], rec["error"] = "failed", str(e)
    h = load(HIST, []); h = [rec if x["id"] == rec["id"] else x for x in h]
    keep = int(j.get("retention") or 0)
    if keep and rec["status"] == "ok":   # retention: prune oldest successful backups of this job
        mine = [x for x in h if x["job"] == jid and x["status"] == "ok" and x.get("kind") != "restore"]
        for old in mine[keep:]: remove_file(old); h = [x for x in h if x["id"] != old["id"]]
    save(HIST, h)
    notify(j, rec)

def remove_file(rec):
    try:
        if rec["dest"] == "s3":
            j = next(x for x in load(CFG, []) if x["id"] == rec["job"]); s3(j["dest"]).delete_object(Bucket=j["dest"]["bucket"], Key=rec["file"])
        else: Path(rec["file"]).unlink(missing_ok=True)
    except Exception: pass

def reschedule():
    sched.remove_all_jobs()
    for j in load(CFG, []):
        if j.get("cron"):
            try: sched.add_job(run_job, CronTrigger.from_crontab(j["cron"]), args=[j["id"]], id=j["id"])
            except ValueError: pass

@app.on_event("startup")
def start():
    for r in (h := load(HIST, [])):
        if r["status"] == "running": r["status"], r["error"] = "failed", "interrupted by restart"
    save(HIST, h); sched.start(); reschedule()

@app.get("/api/jobs")
def jobs(): return [{**j, "password": "", "dest": {**j["dest"], "secret": ""}} for j in load(CFG, [])]

@app.post("/api/jobs")
async def upsert(req: Request):
    j = await req.json(); all_ = load(CFG, [])
    old = next((x for x in all_ if x["id"] == j.get("id")), None)
    if old:   # blank secret fields keep the stored value
        if not j.get("password"): j["password"] = old.get("password", "")
        if not j["dest"].get("secret"): j["dest"]["secret"] = old["dest"].get("secret", "")
    else: j["id"] = uuid.uuid4().hex[:8]
    save(CFG, [x for x in all_ if x["id"] != j["id"]] + [j]); reschedule(); return {"id": j["id"]}

@app.delete("/api/jobs/{jid}")
def rm(jid: str): save(CFG, [x for x in load(CFG, []) if x["id"] != jid]); reschedule(); return {}

@app.post("/api/jobs/{jid}/run")
def run(jid: str): threading.Thread(target=run_job, args=[jid], daemon=True).start(); return {}

@app.get("/api/history")
def history(): return load(HIST, [])[:200]

@app.get("/api/history/{rid}/download")
def dl(rid: str):
    r = next((x for x in load(HIST, []) if x["id"] == rid), None)
    if not r or r["status"] != "ok" or r.get("kind") == "restore": raise HTTPException(404)
    if r["dest"] == "s3":
        j = next(x for x in load(CFG, []) if x["id"] == r["job"])
        return RedirectResponse(s3(j["dest"]).generate_presigned_url("get_object", Params={"Bucket": j["dest"]["bucket"], "Key": r["file"]}, ExpiresIn=300))
    return FileResponse(r["file"], filename=Path(r["file"]).name)

@app.delete("/api/history/{rid}")
def rmh(rid: str):
    h = load(HIST, []); r = next((x for x in h if x["id"] == rid), None)
    if r: remove_file(r); save(HIST, [x for x in h if x["id"] != rid])
    return {}

@app.get("/")
def index(): return FileResponse(Path(__file__).parent / "static" / "index.html")

# ---------------- restore ----------------
def fetch(rec, tmp: Path) -> Path:
    if rec["dest"] == "s3":
        j = next(x for x in load(CFG, []) if x["id"] == rec["job"]); f = tmp / Path(rec["file"]).name
        s3(j["dest"]).download_file(j["dest"]["bucket"], rec["file"], str(f)); return f
    return Path(rec["file"])

def restore_file(j, t, f: Path):
    h, p, u, pw, db = t["host"], str(t.get("port") or ""), t["user"], t["password"], t["database"]
    env = dict(os.environ)
    def run(cmd):
        r = subprocess.run(cmd, capture_output=True, env=env, text=True)
        if r.returncode: raise RuntimeError(r.stderr[-800:])
        return r.stdout
    def feed(cmd):   # stream a .sql.gz into a client's stdin
        with gzip.open(f, "rb") as g:
            pr = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, env=env)
            try: shutil.copyfileobj(g, pr.stdin)
            except BrokenPipeError: pass
            try: pr.stdin.close()
            except BrokenPipeError: pass
            err = pr.stderr.read().decode()
            if pr.wait(): raise RuntimeError(err[-800:])
    typ = j["type"]
    if typ == "postgres":
        env["PGPASSWORD"] = pw; base = ["-h", h, "-p", p or "5432", "-U", u]
        if f.suffix == ".dump":
            if not db: raise RuntimeError("Target database is required for this backup")
            if not run(["psql", *base, "-d", "postgres", "-tAc", f"SELECT 1 FROM pg_database WHERE datname='{db}'"]).strip():
                run(["psql", *base, "-d", "postgres", "-c", f'CREATE DATABASE "{db}"'])
            run(["pg_restore", *base, "-d", db, "--clean", "--if-exists", "--no-owner", str(f)])
        else: feed(["psql", *base, "-v", "ON_ERROR_STOP=1", "-d", db or "postgres"])
    elif typ == "mysql":
        env["MYSQL_PWD"] = pw; base = ["-h", h, "-P", p or "3306", "-u", u]
        if db: run(["mysql", *base, "-e", f"CREATE DATABASE IF NOT EXISTS `{db}`"])
        feed(["mysql", *base] + ([db] if db else []))
    elif typ == "mongodb":
        cmd = ["mongorestore", f"--uri=mongodb://{h}:{p or 27017}", f"--archive={f}", "--gzip", "--drop"]
        if u: cmd += ["-u", u, "-p", pw, "--authenticationDatabase", j.get("authdb") or "admin"]
        src = j.get("database")
        if src and db and db != src: cmd += [f"--nsFrom={src}.*", f"--nsTo={db}.*"]
        run(cmd)
    elif typ == "mssql":
        import pymssql
        if not db: raise RuntimeError("Target database is required for SQL Server")
        name = f.name; srv = f"{MSSQL_SERVER_DIR}/{name}"; shutil.copy(f, MSSQL_SHARE / name)
        try:
            c = pymssql.connect(server=h, port=int(p or 1433), user=u, password=pw, autocommit=True, login_timeout=15); cur = c.cursor()
            move = ""
            if db != j.get("database"):   # restoring under a new name needs new file paths
                cur.execute(f"RESTORE FILELISTONLY FROM DISK = N'{srv}'")
                move = ", " + ", ".join(f"MOVE N'{r[0]}' TO N'/var/opt/mssql/data/{db}_{r[0]}.{'ldf' if r[2] == 'L' else 'mdf'}'" for r in cur.fetchall())
            cur.execute(f"IF DB_ID(N'{db}') IS NOT NULL ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
            cur.execute(f"RESTORE DATABASE [{db}] FROM DISK = N'{srv}' WITH REPLACE{move}")
            cur.execute(f"ALTER DATABASE [{db}] SET MULTI_USER"); c.close()
        finally: (MSSQL_SHARE / name).unlink(missing_ok=True)

def update_rec(rec):
    save(HIST, [rec if x["id"] == rec["id"] else x for x in load(HIST, [])])

def do_restore(rec, j, src, target):
    tmp = Path(tempfile.mkdtemp())
    try: restore_file(j, target, fetch(src, tmp)); rec["status"] = "ok"
    except Exception as e: rec["status"], rec["error"] = "failed", str(e)
    finally: shutil.rmtree(tmp, ignore_errors=True)
    update_rec(rec); notify(j, rec)

@app.post("/api/history/{rid}/restore")
async def restore(rid: str, req: Request):
    t = await req.json(); hist = load(HIST, [])
    src = next((x for x in hist if x["id"] == rid), None)
    if not src or src["status"] != "ok" or src.get("kind") == "restore": raise HTTPException(404, "Backup not found")
    j = next((x for x in load(CFG, []) if x["id"] == src["job"]), None)
    if not j: raise HTTPException(404, "The job for this backup no longer exists")
    target = {k: (str(t.get(k) or "").strip() or str(j.get(k) or "")) for k in ("host", "port", "user", "database")}
    target["password"] = t.get("password") or j.get("password", "")
    if target["database"] and not re.fullmatch(r"[A-Za-z0-9_.\-]+", target["database"]): raise HTTPException(400, "Database name may only contain letters, digits, _ . -")
    rec = {"id": uuid.uuid4().hex[:10], "job": j["id"], "name": j["name"], "kind": "restore", "source": rid, "dest": src["dest"],
           "target": f'{target["host"]}/{target["database"] or "all"}', "time": datetime.datetime.now().isoformat(timespec="seconds"), "status": "running"}
    save(HIST, [rec] + hist)
    threading.Thread(target=do_restore, args=[rec, j, src, target], daemon=True).start(); return {}

# ---------------- notifications ----------------
def send(s, title, body):
    errs = []
    if s.get("webhook"):   # one payload that Slack ("text"), Discord ("content"), ntfy-style and generic receivers can read
        try:
            data = json.dumps({"text": f"*{title}*\n{body}", "content": f"**{title}**\n{body}", "title": title, "message": body}).encode()
            urllib.request.urlopen(urllib.request.Request(s["webhook"], data, {"Content-Type": "application/json"}), timeout=15)
        except Exception as e: errs.append(f"Webhook: {e}")
    if s.get("smtp_host") and s.get("mail_to"):
        try:
            m = EmailMessage(); m["Subject"] = title; m["To"] = s["mail_to"]; m["From"] = s.get("mail_from") or s.get("smtp_user") or "dbvault@localhost"; m.set_content(body)
            port = int(s.get("smtp_port") or 587)
            c = smtplib.SMTP_SSL(s["smtp_host"], port, timeout=20) if port == 465 else smtplib.SMTP(s["smtp_host"], port, timeout=20)
            with c:
                if port != 465:
                    c.ehlo()
                    if c.has_extn("starttls"): c.starttls(); c.ehlo()
                if s.get("smtp_user"): c.login(s["smtp_user"], s.get("smtp_password", ""))
                c.send_message(m)
        except Exception as e: errs.append(f"Email: {e}")
    return errs

def notify(j, rec):
    policy = j.get("notify") or "failure"; ok = rec["status"] == "ok"
    if policy == "never" or (policy == "failure" and ok): return
    verb = "Restore" if rec.get("kind") == "restore" else "Backup"
    lines = [f"Job: {rec['name']} ({j['type']})", f"Time: {rec['time']}", f"Result: {'success' if ok else 'failed'}"]
    if rec.get("size"): lines.append(f"Size: {rec['size'] / 1e6:.1f} MB")
    if rec.get("target"): lines.append(f"Target: {rec['target']}")
    if rec.get("file"): lines.append(f"Stored at: {rec['dest']}:{rec['file']}")
    if rec.get("error"): lines.append(f"Error: {rec['error']}")
    try: send(load(SETTINGS, {}), f"{verb} {'succeeded' if ok else 'FAILED'}: {rec['name']}", "\n".join(lines))
    except Exception: pass

@app.get("/api/settings")
def get_settings(): return {**load(SETTINGS, {}), "smtp_password": ""}

@app.post("/api/settings")
async def set_settings(req: Request):
    s = await req.json(); old = load(SETTINGS, {})
    if not s.get("smtp_password"): s["smtp_password"] = old.get("smtp_password", "")
    save(SETTINGS, s); return {}

@app.post("/api/settings/test")
def test_settings():
    s = load(SETTINGS, {})
    if not (s.get("webhook") or (s.get("smtp_host") and s.get("mail_to"))): return {"errors": ["Add a webhook URL or email settings first"]}
    return {"errors": send(s, "DBVault test notification", "If you can read this, notifications work.")}

from explorer import make_router   # database explorer (uses the saved job connections, same login)
app.include_router(make_router(lambda jid: next((x for x in load(CFG, []) if x["id"] == jid), None)))

"""Database explorer API: browse databases/tables, view rows, run queries. Uses the saved job connections."""
import re, json, time, math, functools, itertools
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from bson import json_util

LIMIT = 500

class QueryIn(BaseModel):
    db: str | None = None
    text: str
    write: bool = False

def safe(fn):
    @functools.wraps(fn)
    def w(*a, **k):
        try: return fn(*a, **k)
        except HTTPException: raise
        except Exception as e: raise HTTPException(400, f"{type(e).__name__}: {str(e)[:400]}")
    return w

def q(t, n):
    if t == "mssql": return "[" + n.replace("]", "]]") + "]"
    c = "`" if t == "mysql" else '"'; return c + n.replace(c, c * 2) + c

def qt(t, n):   # "schema.table" for postgres / mssql
    if t in ("postgres", "mssql") and "." in n:
        s, x = n.split(".", 1); return q(t, s) + "." + q(t, x)
    return q(t, n)

def clean(v):
    if v is None or isinstance(v, (bool, int)): return v
    if isinstance(v, float): return v if math.isfinite(v) else str(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        b = bytes(v); return "0x" + b[:32].hex() + ("…" if len(b) > 32 else "")
    return str(v)[:2000]

def cell(v): return json_util.dumps(v)[:2000] if isinstance(v, (dict, list)) else clean(v)

def connect(j, db=None):
    t, h, p, u, pw = j["type"], j["host"], int(j.get("port") or 0), j.get("user", ""), j.get("password", "")
    if t == "mysql":
        import pymysql
        return pymysql.connect(host=h, port=p or 3306, user=u, password=pw, database=db, connect_timeout=10, read_timeout=30)
    if t == "postgres":
        import psycopg2
        return psycopg2.connect(host=h, port=p or 5432, user=u, password=pw, dbname=db or "postgres", connect_timeout=10, options="-c statement_timeout=30000")
    if t == "mssql":
        import pymssql
        return pymssql.connect(server=h, port=p or 1433, user=u, password=pw, database=db or "master", login_timeout=10, timeout=30)
    from pymongo import MongoClient
    kw = dict(host=h, port=p or 27017, serverSelectionTimeoutMS=8000)
    if u: kw.update(username=u, password=pw, authSource=j.get("authdb") or "admin")
    return MongoClient(**kw)

def sql(j, db, text, params=None, ro=True):
    c = connect(j, db)
    try:
        if ro and j["type"] == "postgres": c.set_session(readonly=True)
        cur = c.cursor()
        if ro and j["type"] == "mysql": cur.execute("SET SESSION TRANSACTION READ ONLY")
        cur.execute(text, params) if params else cur.execute(text)
        if cur.description:
            cols = [d[0] for d in cur.description]; rows = cur.fetchmany(LIMIT + 1)
            return cols, [[clean(x) for x in r] for r in rows[:LIMIT]], len(rows) > LIMIT, None
        rc = cur.rowcount
        if not ro: c.commit()
        return [], [], False, rc
    finally: c.close()

def mongo_table(docs):
    cols = list(dict.fromkeys(k for d in docs for k in d))
    return {"columns": cols, "rows": [[cell(d.get(k)) for k in cols] for d in docs]}

def make_router(get_job):
    r = APIRouter(prefix="/api/x")
    def J(jid):
        j = get_job(jid)
        if not j: raise HTTPException(404, "Unknown connection")
        return j

    @r.get("/{jid}/databases")
    @safe
    def databases(jid: str):
        j = J(jid); t = j["type"]
        if t == "mongodb":
            with connect(j) as c: return sorted(c.list_database_names())
        text = {"mysql": "SHOW DATABASES", "postgres": "SELECT datname FROM pg_database WHERE NOT datistemplate ORDER BY 1",
                "mssql": "SELECT name FROM sys.databases ORDER BY name"}[t]
        return [x[0] for x in sql(j, None, text)[1]]

    @r.get("/{jid}/tables")
    @safe
    def tables(jid: str, db: str):
        j = J(jid); t = j["type"]
        if t == "mongodb":
            with connect(j) as c: return [{"name": n, "type": "collection"} for n in sorted(c[db].list_collection_names())]
        text, args = {
            "mysql": ("SELECT table_name, table_type FROM information_schema.tables WHERE table_schema=%s ORDER BY 1", (db,)),
            "postgres": ("SELECT table_schema||'.'||table_name, table_type FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog','information_schema') ORDER BY 1", None),
            "mssql": ("SELECT TABLE_SCHEMA+'.'+TABLE_NAME, TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES ORDER BY 1", None)}[t]
        return [{"name": a, "type": "view" if "VIEW" in str(b).upper() else "table"} for a, b in sql(j, db, text, args)[1]]

    @r.get("/{jid}/structure")
    @safe
    def structure(jid: str, db: str, table: str):
        j = J(jid); t = j["type"]
        if t == "mongodb":
            with connect(j) as c: docs = list(c[db][table].find().limit(100))
            seen = {}
            for d in docs:
                for k, v in d.items(): seen.setdefault(k, set()).add(type(v).__name__)
            return {"columns": ["field", "types seen (first 100 docs)"], "rows": [[k, ", ".join(sorted(v))] for k, v in seen.items()]}
        sch, name = table.split(".", 1) if t != "mysql" and "." in table else (db, table)
        text = {"mysql": "SELECT column_name, column_type, is_nullable, column_default, column_key FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
                "postgres": "SELECT column_name, data_type, is_nullable, column_default FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
                "mssql": "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, COLUMN_DEFAULT FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION"}[t]
        cols, rows, _, _ = sql(j, db, text, (sch, name))
        return {"columns": cols, "rows": rows}

    @r.get("/{jid}/rows")
    @safe
    def rows(jid: str, db: str, table: str, offset: int = 0, limit: int = 50):
        j = J(jid); t = j["type"]; limit = max(1, min(limit, LIMIT)); offset = max(0, offset)
        if t == "mongodb":
            with connect(j) as c:
                col = c[db][table]; docs = list(col.find().skip(offset).limit(limit))
                return {**mongo_table(docs), "total": col.estimated_document_count()}
        ident = qt(t, table); total = sql(j, db, f"SELECT COUNT(*) FROM {ident}")[1][0][0]
        text = (f"SELECT * FROM {ident} ORDER BY (SELECT NULL) OFFSET {offset} ROWS FETCH NEXT {limit} ROWS ONLY" if t == "mssql"
                else f"SELECT * FROM {ident} LIMIT {limit} OFFSET {offset}")
        cols, data, _, _ = sql(j, db, text)
        return {"columns": cols, "rows": data, "total": total}

    @r.post("/{jid}/query")
    @safe
    def query(jid: str, b: QueryIn):
        j = J(jid); t = j["type"]; t0 = time.time()
        if t == "mongodb":   # console input: {"collection":"c","filter":{},"sort":[["a",1]],"limit":50} or {"collection":"c","pipeline":[...]}
            if not b.db: raise HTTPException(400, "Select a database first")
            spec = json_util.loads(b.text); name = spec["collection"]
            with connect(j) as c:
                col = c[b.db][name]
                if "pipeline" in spec:
                    if re.search(r'"\$(out|merge)"', json.dumps(spec["pipeline"])): raise HTTPException(400, "$out and $merge are not allowed")
                    cur = col.aggregate(spec["pipeline"], maxTimeMS=30000)
                else:
                    cur = col.find(spec.get("filter") or {}, spec.get("projection"), sort=[tuple(s) for s in spec["sort"]] if spec.get("sort") else None,
                                   limit=min(int(spec.get("limit", 50)), LIMIT), max_time_ms=30000)
                docs = list(itertools.islice(cur, LIMIT + 1))
            return {**mongo_table(docs[:LIMIT]), "truncated": len(docs) > LIMIT, "ms": int((time.time() - t0) * 1000)}
        text = b.text.strip().rstrip(";").strip()
        if not text: raise HTTPException(400, "Empty query")
        if not b.write:
            if not re.match(r"(?is)(select|with|show|describe|desc|explain|values|table)\b", text) or ";" in text:
                raise HTTPException(400, "Read-only mode runs a single SELECT / SHOW / DESCRIBE / EXPLAIN statement. Tick 'Allow writes' for anything else.")
            if t == "mssql" and re.search(r"(?i)\b(into|insert|update|delete|drop|alter|create|truncate|exec|execute|merge|grant)\b", text):
                raise HTTPException(400, "That statement looks like it changes data. Tick 'Allow writes' to run it.")
        cols, data, trunc, rc = sql(j, b.db, text, None, ro=not b.write)
        return {"columns": cols, "rows": data, "truncated": trunc, "rowcount": rc, "ms": int((time.time() - t0) * 1000)}
    return r

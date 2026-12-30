from __future__ import annotations
import csv, io, os, random, statistics
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import httpx
from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from apscheduler.schedulers.background import BackgroundScheduler

BASE = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.getenv("DATABASE_PATH", str(BASE / "data" / "mega.db")))
DB_PATH.parent.mkdir(parents=True, exist_ok=True)
CAIXA_URL = "https://servicebus2.caixa.gov.br/portaldeloterias/api/megasena"
HISTORY_CSV_URL = "https://www.lotover.com.br/mega-sena/resultados/excel/resultados-mega-sena-todos.csv"
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; MegaIntelligence/1.0)", "Accept": "application/json, text/plain, */*", "Referer": "https://loterias.caixa.gov.br/"}
app = FastAPI(title="Mega Intelligence API", version="1.0.0", description="Análise estatística recreativa da Mega-Sena. Não prevê sorteios.")
scheduler = BackgroundScheduler(timezone="America/Sao_Paulo")

def connect():
    import sqlite3
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row
    return con

def init_db():
    with connect() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS draws (contest INTEGER PRIMARY KEY, draw_date TEXT NOT NULL, numbers TEXT NOT NULL, source TEXT NOT NULL, imported_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS sync_log (id INTEGER PRIMARY KEY AUTOINCREMENT, synced_at TEXT NOT NULL, status TEXT NOT NULL, detail TEXT)""")
        con.commit()

def parse_draw(payload: dict[str, Any]):
    contest = payload.get("numero") or payload.get("numeroConcurso") or payload.get("concurso")
    date = payload.get("dataApuracao") or payload.get("data") or ""
    nums = payload.get("listaDezenas") or payload.get("dezenas") or payload.get("dezenasSorteadasOrdemSorteio")
    if not contest or not nums:
        raise ValueError("Formato de resultado não reconhecido.")
    values = sorted({int(str(n)) for n in nums})
    if len(values) != 6 or any(n < 1 or n > 60 for n in values):
        raise ValueError("Resultado inválido: eram esperadas seis dezenas entre 1 e 60.")
    return int(contest), str(date), values

def save_draw(contest: int, date: str, nums: list[int], source="CAIXA"):
    with connect() as con:
        con.execute("INSERT OR REPLACE INTO draws VALUES (?, ?, ?, ?, ?)", (contest, date, ",".join(map(str, nums)), source, datetime.now(timezone.utc).isoformat()))
        con.commit()

def log_sync(status: str, detail: str):
    with connect() as con:
        con.execute("INSERT INTO sync_log(synced_at,status,detail) VALUES(?,?,?)", (datetime.now(timezone.utc).isoformat(), status, detail))
        con.commit()

async def caixa_latest():
    async with httpx.AsyncClient(timeout=20, headers=HEADERS, follow_redirects=True) as client:
        response = await client.get(CAIXA_URL)
        response.raise_for_status()
        return response.json()

async def sync_latest():
    try:
        contest, date, nums = parse_draw(await caixa_latest())
        save_draw(contest, date, nums, "CAIXA endpoint público do portal")
        log_sync("success", f"Concurso {contest} atualizado.")
        return {"ok": True, "contest": contest, "date": date, "numbers": nums}
    except Exception as exc:
        log_sync("error", str(exc)[:500])
        raise

def scheduled_sync():
    import asyncio
    try:
        asyncio.run(sync_latest())
    except Exception:
        pass

@app.on_event("startup")
def startup():
    init_db()
    if os.getenv("DISABLE_SCHEDULER", "false").lower() != "true":
        scheduler.add_job(scheduled_sync, "interval", hours=6, id="caixa_sync", replace_existing=True, max_instances=1)
        scheduler.start()

@app.on_event("shutdown")
def shutdown():
    if scheduler.running:
        scheduler.shutdown(wait=False)

class GenerateRequest(BaseModel):
    count: int = Field(default=5, ge=1, le=100)
    mode: str = "balanced"
    seed: int | None = None

class OptimizeRequest(BaseModel):
    count: int = Field(default=5, ge=1, le=30)
    pool_size: int = Field(default=3000, ge=100, le=30000)

def get_draws(limit: int | None = None):
    with connect() as con:
        sql = "SELECT contest, draw_date, numbers, source FROM draws ORDER BY contest DESC"
        rows = con.execute(sql + (" LIMIT ?" if limit else ""), (limit,) if limit else ()).fetchall()
    return [{"contest": r["contest"], "date": r["draw_date"], "numbers": [int(x) for x in r["numbers"].split(",")], "source": r["source"]} for r in rows]

def count_draws():
    with connect() as con:
        return con.execute("SELECT COUNT(*) FROM draws").fetchone()[0]

@app.get("/api/health")
def health():
    latest = get_draws(1)
    with connect() as con:
        last = con.execute("SELECT synced_at,status,detail FROM sync_log ORDER BY id DESC LIMIT 1").fetchone()
    return {"status": "ok", "stored_draws": count_draws(), "latest": latest[0] if latest else None, "last_sync": dict(last) if last else None}

@app.get("/api/draws")
def draws(limit: int = 100, offset: int = 0):
    if limit < 1 or limit > 5000 or offset < 0:
        raise HTTPException(400, "Parâmetros inválidos.")
    with connect() as con:
        rows = con.execute("SELECT contest,draw_date,numbers,source FROM draws ORDER BY contest DESC LIMIT ? OFFSET ?", (limit, offset)).fetchall()
    return {"total": count_draws(), "items": [{"contest": r["contest"], "date": r["draw_date"], "numbers": [int(x) for x in r["numbers"].split(",")], "source": r["source"]} for r in rows]}

@app.post("/api/sync")
async def sync():
    try:
        return await sync_latest()
    except Exception as exc:
        raise HTTPException(502, f"Não foi possível consultar a fonte da Caixa agora: {str(exc)[:250]}")

def import_csv_text(raw: str, source: str):
    sample = raw[:8192]
    delimiter = ";" if sample.count(";") > sample.count(",") else ","
    reader = csv.DictReader(io.StringIO(raw), delimiter=delimiter)
    if not reader.fieldnames:
        raise ValueError("CSV sem cabeçalho reconhecível.")
    headers = {str(k).strip().lower(): k for k in reader.fieldnames if k}
    contest_key = next((headers[k] for k in ("concurso", "concurso nº", "numero", "número") if k in headers), None)
    date_key = next((headers[k] for k in ("data", "data do sorteio", "data_apuracao", "data apuração") if k in headers), None)
    number_keys = []
    for normalized, original in headers.items():
        if any(token in normalized for token in ("bola", "dezena")) or normalized.strip() in {f"d{i}" for i in range(1, 7)}:
            number_keys.append(original)
    if not contest_key or len(number_keys) < 6:
        raise ValueError("Cabeçalhos não reconhecidos. Esperado: Concurso, Data e Bola1 a Bola6 (ou Dezenas).")
    inserted = 0
    for row in reader:
        try:
            contest = int(str(row.get(contest_key, "")).strip())
            date = str(row.get(date_key, "")).strip() if date_key else ""
            values = []
            for key in number_keys:
                value = str(row.get(key, "")).strip()
                if value:
                    n = int(float(value.replace(",", ".")))
                    if 1 <= n <= 60:
                        values.append(n)
            values = sorted(set(values))
            if len(values) != 6:
                continue
            save_draw(contest, date, values, source)
            inserted += 1
        except (ValueError, TypeError):
            continue
    return inserted

@app.post("/api/import-history")
async def import_history():
    try:
        async with httpx.AsyncClient(timeout=45, headers=HEADERS, follow_redirects=True) as client:
            response = await client.get(HISTORY_CSV_URL)
            response.raise_for_status()
        raw = response.content.decode("utf-8-sig", errors="replace")
        imported = import_csv_text(raw, "Histórico CSV remoto")
        if imported == 0:
            raise ValueError("O arquivo foi baixado, mas nenhuma linha válida foi reconhecida.")
        log_sync("success", f"Histórico remoto: {imported} concursos processados.")
        return {"ok": True, "imported": imported, "total": count_draws(), "source": "LotoVer"}
    except Exception as exc:
        log_sync("error", f"Falha ao importar histórico remoto: {str(exc)[:400]}")
        raise HTTPException(502, f"Não foi possível conectar ao histórico CSV: {str(exc)[:250]}")

@app.post("/api/import-csv")
async def import_csv(file: UploadFile = File(...)):
    if not file.filename.lower().endswith((".csv", ".txt")):
        raise HTTPException(400, "Envie um arquivo CSV.")
    raw = (await file.read()).decode("utf-8-sig", errors="replace")
    try:
        inserted = import_csv_text(raw, "CSV importado")
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    return {"imported": inserted, "total": count_draws()}

@app.get("/api/stats")
def stats():
    all_draws = get_draws()
    freq, last_seen = [0] * 61, [None] * 61
    parity, sums = {"even": 0, "odd": 0}, []
    for idx, draw in enumerate(all_draws):
        sums.append(sum(draw["numbers"]))
        parity["even"] += sum(n % 2 == 0 for n in draw["numbers"])
        parity["odd"] += sum(n % 2 == 1 for n in draw["numbers"])
        for n in draw["numbers"]:
            freq[n] += 1
            if last_seen[n] is None: last_seen[n] = idx
    return {"draw_count": len(all_draws), "frequency": [{"number": n, "count": freq[n], "last_seen_draws_ago": last_seen[n]} for n in range(1, 61)], "parity": parity, "average_sum": round(statistics.mean(sums), 2) if sums else None, "latest": all_draws[0] if all_draws else None, "note": "Frequências históricas descrevem o passado; não tornam dezenas mais prováveis."}

def make_game(rng: random.Random, mode: str):
    if mode == "balanced":
        for _ in range(1000):
            game = sorted(rng.sample(range(1, 61), 6))
            if sum(n % 2 == 0 for n in game) in (2, 3, 4):
                return game
    return sorted(rng.sample(range(1, 61), 6))

@app.post("/api/generate")
def generate(req: GenerateRequest):
    rng, games, seen = random.Random(req.seed), [], set()
    while len(games) < req.count:
        game = make_game(rng, req.mode)
        if tuple(game) not in seen:
            seen.add(tuple(game))
            games.append(game)
    return {"games": games, "mode": req.mode, "warning": "Todas as combinações simples têm a mesma probabilidade em um sorteio justo."}

@app.post("/api/optimize")
def optimize(req: OptimizeRequest):
    rng = random.Random()
    candidates = [sorted(rng.sample(range(1, 61), 6)) for _ in range(req.pool_size)]
    chosen, keys = [], set()
    while len(chosen) < req.count:
        best, best_score = None, -1
        for game in candidates:
            key = tuple(game)
            if key in keys: continue
            score = min((6 - len(set(game) & set(old)) for old in chosen), default=6) + rng.random() * 0.01
            if score > best_score: best, best_score = game, score
        chosen.append(best)
        keys.add(tuple(best))
    return {"games": chosen, "method": "diversificação por baixa sobreposição", "warning": "Diversificar reduz repetição entre seus próprios jogos; não prevê o sorteio."}

@app.get("/")
def home():
    return FileResponse(BASE / "static" / "index.html")

app.mount("/static", StaticFiles(directory=BASE / "static"), name="static")

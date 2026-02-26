import os
import math
import time
import asyncio
import logging
import csv
import pandas as pd
from neo4j import AsyncGraphDatabase
from dotenv import load_dotenv

# ==========================
# CONFIG
# ==========================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger("ingest")
load_dotenv()

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
MUSIC_INFO_PATH = os.path.join(BASE_DIR, "archive", "Music Info.csv")
HISTORY_PATH = os.path.join(BASE_DIR, "archive", "User Listening History.csv")

BATCH_SIZE = 2000
CONCURRENCY = int(os.getenv("INGEST_CONCURRENCY", "8"))


# ==========================
# UTILS
# ==========================

def chunked(df, size):
    for i in range(0, len(df), size):
        yield df.iloc[i : i + size]


def _str_or_none(v):
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    s = str(v).strip()
    return s if s and s.lower() != "nan" else None


def parse_comma_separated(value):
    """
    Parseia campo do CSV que pode ter vários valores separados por vírgula ou ponto-e-vírgula.
    Ex.: "rock, alternative, indie" → ["rock", "alternative", "indie"]
         "RnB; Pop; Soul" → ["RnB", "Pop", "Soul"]
         "['rock','indie']" → ["rock", "indie"]
    Usado para tags e genre (uma música pode ter diversas tags ou diversos gêneros).
    """
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return []
    s = str(value).strip()
    if not s or s.lower() == "nan":
        return []
    if s.startswith("[") and s.endswith("]"):
        s = s[1:-1].strip().replace('"', "").replace("'", "")
        return [p.strip() for p in s.split(",") if p.strip()]
    # Vírgula ou ponto-e-vírgula (CSV usa vírgula entre itens dentro do campo entre aspas)
    sep = ";" if ";" in s else ","
    return [p.strip() for p in s.split(sep) if p.strip()]


def get_driver():
    return AsyncGraphDatabase.driver(
        os.getenv("NEO4J_URI"),
        auth=(os.getenv("NEO4J_USERNAME"), os.getenv("NEO4J_PASSWORD"))
    )


def get_db():
    return os.getenv("NEO4J_DATABASE", "neo4j")


# ==========================
# PASSO 1: CONSTRAINTS
# ==========================

async def setup_constraints(driver, db):
    """Cria constraints para User, Genre e Artist (sem duplicatas)."""
    logger.info("Passo 1: criando constraints...")
    async with driver.session(database=db) as session:
        await session.run("""
        CREATE CONSTRAINT user_id_unique IF NOT EXISTS
        FOR (u:User) REQUIRE u.user_id IS UNIQUE
        """)
        await session.run("""
        CREATE CONSTRAINT genre_name_unique IF NOT EXISTS
        FOR (g:Genre) REQUIRE g.name IS UNIQUE
        """)
        # Remove índice antigo em Artist(name) se existir (constraint não pode coexistir com index)
        await session.run("DROP INDEX artist_name_idx IF EXISTS")
        await session.run("""
        CREATE CONSTRAINT artist_name_unique IF NOT EXISTS
        FOR (a:Artist) REQUIRE a.name IS UNIQUE
        """)
        await session.run("""
        CREATE CONSTRAINT tag_name_unique IF NOT EXISTS
        FOR (t:Tag) REQUIRE t.name IS UNIQUE
        """)
        await session.run("""
        CREATE CONSTRAINT track_id_unique IF NOT EXISTS
        FOR (t:Track) REQUIRE t.track_id IS UNIQUE
        """)
    logger.info("Constraints criadas (User, Genre, Artist, Tag, Track).")


# ==========================
# PASSO 2: USUÁRIOS
# ==========================

def build_user_rows(df):
    return [{"user_id": str(r["user_id"])} for _, r in df.iterrows()]


CREATE_USERS = """
UNWIND $rows AS row
MERGE (u:User {user_id: row.user_id})
"""


async def ingest_users(driver, db, hist_df):
    """Cria nós User (sem duplicatas) a partir do histórico."""
    logger.info("Passo 2: criando nós User...")
    batches = list(chunked(hist_df, BATCH_SIZE))
    sem = asyncio.Semaphore(CONCURRENCY)

    async def run_batch(batch_df):
        async with sem:
            rows = build_user_rows(batch_df)
            if not rows:
                return
            async with driver.session(database=db) as session:
                await session.run(CREATE_USERS, rows=rows)

    tasks = [run_batch(b) for b in batches]
    await asyncio.gather(*tasks)
    logger.info("Usuários criados.")


# ==========================
# PASSO 3: GÊNEROS
# ==========================

def build_genre_rows(df):
    """Extrai nomes de gênero únicos por batch (MERGE cuida de duplicatas entre batches)."""
    rows = []
    for _, r in df.iterrows():
        g = _str_or_none(r.get("genre"))
        if g:
            rows.append({"name": g})
    return rows


CREATE_GENRES = """
UNWIND $rows AS row
MERGE (g:Genre {name: row.name})
"""


async def ingest_genres(driver, db, music_df):
    """Cria nós Genre (sem duplicatas). Sequencial para evitar deadlock no MERGE único."""
    logger.info("Passo 3: criando nós Genre...")
    batches = list(chunked(music_df, BATCH_SIZE))
    async with driver.session(database=db) as session:
        for batch_df in batches:
            rows = build_genre_rows(batch_df)
            if rows:
                await session.run(CREATE_GENRES, rows=rows)
    logger.info("Gêneros criados.")


# ==========================
# PASSO 4: ARTISTAS
# ==========================

def build_artist_rows(df):
    """Extrai nomes de artista por batch."""
    rows = []
    for _, r in df.iterrows():
        a = _str_or_none(r.get("artist"))
        if a:
            rows.append({"name": a})
    return rows


CREATE_ARTISTS = """
UNWIND $rows AS row
MERGE (a:Artist {name: row.name})
"""


async def ingest_artists(driver, db, music_df):
    """Cria nós Artist (sem duplicatas). Sequencial para evitar deadlock no MERGE único."""
    logger.info("Passo 4: criando nós Artist...")
    batches = list(chunked(music_df, BATCH_SIZE))
    async with driver.session(database=db) as session:
        for batch_df in batches:
            rows = build_artist_rows(batch_df)
            if rows:
                await session.run(CREATE_ARTISTS, rows=rows)
    logger.info("Artistas criados.")


# ==========================
# PASSO 5: TAGS
# ==========================

def build_tag_rows(df):
    """Extrai nomes de tag por batch; uma música pode ter diversas tags (campo separado por vírgula no CSV)."""
    rows = []
    for _, r in df.iterrows():
        for tag in parse_comma_separated(r.get("tags")):
            if tag:
                rows.append({"name": tag})
    return rows


CREATE_TAGS = """
UNWIND $rows AS row
MERGE (t:Tag {name: row.name})
"""


async def ingest_tags(driver, db, music_df):
    """Cria nós Tag (sem duplicatas). Sequencial para evitar deadlock no MERGE único."""
    logger.info("Passo 5: criando nós Tag...")
    batches = list(chunked(music_df, BATCH_SIZE))
    async with driver.session(database=db) as session:
        for batch_df in batches:
            rows = build_tag_rows(batch_df)
            if rows:
                await session.run(CREATE_TAGS, rows=rows)
    logger.info("Tags criadas.")


# ==========================
# PASSO 6: TRACK
# ==========================

def build_track_rows(df):
    """Uma linha do Music Info = um nó Track (track_id único)."""
    df = df.copy()
    numeric_int = ["year", "duration_ms", "key", "mode", "time_signature"]
    numeric_float = ["danceability", "energy", "loudness", "speechiness", "acousticness",
                    "instrumentalness", "liveness", "valence", "tempo"]
    for c in numeric_int:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0).astype(int)
    for c in numeric_float:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0.0).astype(float)

    rows = []
    for _, r in df.iterrows():
        rows.append({
            "track_id": str(r.get("track_id", "")),
            "name": _str_or_none(r.get("name")),
            "spotify_preview_url": _str_or_none(r.get("spotify_preview_url")),
            "spotify_id": _str_or_none(r.get("spotify_id")),
            "year": int(r.get("year", 0)),
            "duration_ms": int(r.get("duration_ms", 0)),
            "danceability": float(r.get("danceability", 0.0)),
            "energy": float(r.get("energy", 0.0)),
            "key": int(r.get("key", 0)),
            "loudness": float(r.get("loudness", 0.0)),
            "mode": int(r.get("mode", 0)),
            "speechiness": float(r.get("speechiness", 0.0)),
            "acousticness": float(r.get("acousticness", 0.0)),
            "instrumentalness": float(r.get("instrumentalness", 0.0)),
            "liveness": float(r.get("liveness", 0.0)),
            "valence": float(r.get("valence", 0.0)),
            "tempo": float(r.get("tempo", 0.0)),
            "time_signature": int(r.get("time_signature", 0)),
        })
    return rows


CREATE_TRACKS = """
UNWIND $rows AS row
MERGE (t:Track {track_id: row.track_id})
SET t.name = row.name,
    t.spotify_preview_url = row.spotify_preview_url,
    t.spotify_id = row.spotify_id,
    t.year = row.year,
    t.duration_ms = row.duration_ms,
    t.danceability = row.danceability,
    t.energy = row.energy,
    t.key = row.key,
    t.loudness = row.loudness,
    t.mode = row.mode,
    t.speechiness = row.speechiness,
    t.acousticness = row.acousticness,
    t.instrumentalness = row.instrumentalness,
    t.liveness = row.liveness,
    t.valence = row.valence,
    t.tempo = row.tempo,
    t.time_signature = row.time_signature
"""


async def ingest_tracks(driver, db, music_df):
    """Cria nós Track (track_id único). Batches em paralelo."""
    logger.info("Passo 6: criando nós Track...")
    batches = list(chunked(music_df, BATCH_SIZE))
    sem = asyncio.Semaphore(CONCURRENCY)

    async def run_batch(batch_df):
        async with sem:
            rows = build_track_rows(batch_df)
            if not rows:
                return
            async with driver.session(database=db) as session:
                await session.run(CREATE_TRACKS, rows=rows)

    tasks = [run_batch(b) for b in batches]
    await asyncio.gather(*tasks)
    logger.info("Tracks criados.")


# ==========================
# RELACIONAMENTOS: (Track)-[:HAS_TAG]->(Tag)
# Uma música pode ter VÁRIAS tags → vários relacionamentos HAS_TAG por track.
# ==========================

def build_track_tag_rows(df):
    """
    Lê o CSV: para cada track, o campo 'tags' pode ser "rock, alternative, indie" (várias tags).
    Gera uma linha (track_id, tag_name) por tag → cada linha vira um (t)-[:HAS_TAG]->(tag).
    """
    rows = []
    # Garante que temos a coluna tags (nome exato do CSV)
    if "tags" not in df.columns:
        logger.warning("Coluna 'tags' não encontrada no Music Info. Colunas: %s", list(df.columns))
        return rows
    for _, r in df.iterrows():
        track_id = str(r.get("track_id", "")).strip()
        if not track_id:
            continue
        raw_tags = r.get("tags")
        tag_list = parse_comma_separated(raw_tags)
        for tag_name in tag_list:
            tag_name = (tag_name or "").strip()
            if tag_name:
                rows.append({"track_id": track_id, "tag_name": tag_name})
    return rows


CREATE_TRACK_HAS_TAG = """
UNWIND $rows AS row
MATCH (t:Track {track_id: row.track_id})
MATCH (tag:Tag {name: row.tag_name})
MERGE (t)-[:HAS_TAG]->(tag)
"""


async def ingest_track_has_tag(driver, db, music_df):
    """Cria um (Track)-[:HAS_TAG]->(Tag) por tag de cada música (vários HAS_TAG por track)."""
    logger.info("Relacionamentos: (Track)-[:HAS_TAG]->(Tag) (várias tags por música)...")
    batches = list(chunked(music_df, BATCH_SIZE))
    total_rels = 0
    async with driver.session(database=db) as session:
        for batch_df in batches:
            rows = build_track_tag_rows(batch_df)
            if rows:
                await session.run(CREATE_TRACK_HAS_TAG, rows=rows)
                total_rels += len(rows)
    logger.info("HAS_TAG criados: %d relacionamentos.", total_rels)


# ==========================
# RELACIONAMENTOS: (Track)-[:IN_GENRE]->(Genre)
# Uma música pode ter vários gêneros → vários IN_GENRE por track.
# ==========================

def build_track_genre_rows(df):
    """
    Para cada track, o campo 'genre' pode ser "RnB, Pop" (vários gêneros).
    Gera uma linha (track_id, genre_name) por gênero → cada linha vira um (t)-[:IN_GENRE]->(g).
    """
    rows = []
    if "genre" not in df.columns:
        logger.warning("Coluna 'genre' não encontrada no Music Info.")
        return rows
    for _, r in df.iterrows():
        track_id = str(r.get("track_id", "")).strip()
        if not track_id:
            continue
        raw_genre = r.get("genre")
        genre_list = parse_comma_separated(raw_genre)
        for genre_name in genre_list:
            genre_name = (genre_name or "").strip()
            if genre_name:
                rows.append({"track_id": track_id, "genre_name": genre_name})
    return rows


CREATE_TRACK_IN_GENRE = """
UNWIND $rows AS row
MATCH (t:Track {track_id: row.track_id})
MATCH (g:Genre {name: row.genre_name})
MERGE (t)-[:IN_GENRE]->(g)
"""


async def ingest_track_in_genre(driver, db, music_df):
    """Cria um (Track)-[:IN_GENRE]->(Genre) por gênero de cada música (vários IN_GENRE por track)."""
    logger.info("Relacionamentos: (Track)-[:IN_GENRE]->(Genre) (vários gêneros por música)...")
    batches = list(chunked(music_df, BATCH_SIZE))
    total_rels = 0
    async with driver.session(database=db) as session:
        for batch_df in batches:
            rows = build_track_genre_rows(batch_df)
            if rows:
                await session.run(CREATE_TRACK_IN_GENRE, rows=rows)
                total_rels += len(rows)
    logger.info("IN_GENRE criados: %d relacionamentos.", total_rels)


# ==========================
# RELACIONAMENTOS: (Track)-[:BY]->(Artist)
# Uma música pode ter vários artistas (ex.: "Artist A, Artist B") → vários BY por track.
# ==========================

def build_track_artist_rows(df):
    """
    Para cada track, o campo 'artist' pode ser um ou mais (separados por vírgula).
    Gera uma linha (track_id, artist_name) por artista → cada linha vira um (t)-[:BY]->(a).
    """
    rows = []
    if "artist" not in df.columns:
        logger.warning("Coluna 'artist' não encontrada no Music Info.")
        return rows
    for _, r in df.iterrows():
        track_id = str(r.get("track_id", "")).strip()
        if not track_id:
            continue
        raw_artist = r.get("artist")
        artist_list = parse_comma_separated(raw_artist)
        for artist_name in artist_list:
            artist_name = (artist_name or "").strip()
            if artist_name:
                rows.append({"track_id": track_id, "artist_name": artist_name})
    return rows


CREATE_TRACK_BY = """
UNWIND $rows AS row
MATCH (t:Track {track_id: row.track_id})
MATCH (a:Artist {name: row.artist_name})
MERGE (t)-[:BY]->(a)
"""


async def ingest_track_by(driver, db, music_df):
    """Cria um (Track)-[:BY]->(Artist) por artista de cada música (vários BY por track se houver)."""
    logger.info("Relacionamentos: (Track)-[:BY]->(Artist)...")
    batches = list(chunked(music_df, BATCH_SIZE))
    total_rels = 0
    async with driver.session(database=db) as session:
        for batch_df in batches:
            rows = build_track_artist_rows(batch_df)
            if rows:
                await session.run(CREATE_TRACK_BY, rows=rows)
                total_rels += len(rows)
    logger.info("BY criados: %d relacionamentos.", total_rels)


# ==========================
# RELACIONAMENTOS: (User)-[:LISTENED {playcount}]->(Track)
# Histórico de escuta: user_id, track_id, playcount (User Listening History.csv).
# ==========================

def build_listened_rows(df):
    """
    User Listening History: colunas user_id, track_id, playcount.
    Uma linha = um (User)-[:LISTENED {playcount}]->(Track).
    """
    rows = []
    for col in ("user_id", "track_id", "playcount"):
        if col not in df.columns:
            logger.warning("Coluna '%s' não encontrada no User Listening History.", col)
            return rows
    df = df.copy()
    df["playcount"] = pd.to_numeric(df["playcount"], errors="coerce").fillna(0).astype(int)
    for _, r in df.iterrows():
        rows.append({
            "user_id": str(r["user_id"]).strip(),
            "track_id": str(r["track_id"]).strip(),
            "playcount": int(r["playcount"]),
        })
    return rows


CREATE_USER_LISTENED = """
UNWIND $rows AS row
MATCH (u:User {user_id: row.user_id})
MATCH (t:Track {track_id: row.track_id})
MERGE (u)-[r:LISTENED]->(t)
SET r.playcount = row.playcount
"""


async def ingest_user_listened(driver, db, hist_df):
    """Cria (User)-[:LISTENED {playcount}]->(Track) a partir do User Listening History."""
    logger.info("Relacionamentos: (User)-[:LISTENED {playcount}]->(Track)...")
    batches = list(chunked(hist_df, BATCH_SIZE))
    total_rels = 0
    async with driver.session(database=db) as session:
        for batch_df in batches:
            rows = build_listened_rows(batch_df)
            if rows:
                await session.run(CREATE_USER_LISTENED, rows=rows)
                total_rels += len(rows)
    logger.info("LISTENED criados: %d relacionamentos.", total_rels)


# ==========================
# MAIN
# ==========================

async def main():
    start_time = time.time()
    logger.info("Início da ingestão (constraints → depois User, Genre, Artist, Tag, Track em paralelo)")

    if not os.path.exists(HISTORY_PATH):
        raise FileNotFoundError(f"Arquivo não encontrado: {HISTORY_PATH}")
    if not os.path.exists(MUSIC_INFO_PATH):
        raise FileNotFoundError(f"Arquivo não encontrado: {MUSIC_INFO_PATH}")

    hist_df = pd.read_csv(HISTORY_PATH)
    # Music Info: coluna "tags" tem vírgulas dentro de aspas ("rock, indie, pop") → uma coluna só
    music_df = pd.read_csv(
        MUSIC_INFO_PATH,
        quoting=csv.QUOTE_MINIMAL,
        engine="python",
        doublequote=True,
    )

    driver = get_driver()
    db = get_db()

    try:
        await setup_constraints(driver, db)
        # User, Genre, Artist, Tag, Track em paralelo (um não atrapalha o outro)
        await asyncio.gather(
            ingest_users(driver, db, hist_df),
            ingest_genres(driver, db, music_df),
            ingest_artists(driver, db, music_df),
            ingest_tags(driver, db, music_df),
            ingest_tracks(driver, db, music_df),
        )

        # Relacionamentos Track (em paralelo entre si)
        await asyncio.gather(
            ingest_track_has_tag(driver, db, music_df),
            ingest_track_in_genre(driver, db, music_df),
            ingest_track_by(driver, db, music_df),
        )
        # LISTENED em sequência para evitar deadlock (muitos writes em User/Track ao mesmo tempo)
        await ingest_user_listened(driver, db, hist_df)

        async with driver.session(database=db) as session:
            res = await session.run("""
            RETURN
              (COUNT { MATCH (:User) }) AS users,
              (COUNT { MATCH (:Genre) }) AS genres,
              (COUNT { MATCH (:Artist) }) AS artists,
              (COUNT { MATCH (:Tag) }) AS tags,
              (COUNT { MATCH (:Track) }) AS tracks,
              (COUNT { MATCH ()-[r:HAS_TAG]->() }) AS has_tag_rels,
              (COUNT { MATCH ()-[r:IN_GENRE]->() }) AS in_genre_rels,
              (COUNT { MATCH ()-[r:BY]->() }) AS by_rels,
              (COUNT { MATCH ()-[r:LISTENED]->() }) AS listened_rels
            """)
            rec = await res.single()
            logger.info("Contagens: %s", dict(rec))
    finally:
        await driver.close()

    logger.info("Finalizado em %.2fs", time.time() - start_time)


if __name__ == "__main__":
    asyncio.run(main())

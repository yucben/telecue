from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import time
import uuid
from typing import Any, Literal

from pydantic import BaseModel, Field

from telecue_gateway.domain import AudioTrack, InsightCardEnvelope, Utterance

MemoryCategory = Literal[
    "client_project",
    "knowledge_insight",
    "media_insight",
    "preference_fact",
    "action_todo",
]
MemoryStatus = Literal["active", "revoked"]
MemoryTrustLevel = Literal["session_memory", "external_unverified"]

VALID_MEMORY_CATEGORIES: frozenset[str] = frozenset(
    {
        "client_project",
        "knowledge_insight",
        "media_insight",
        "preference_fact",
        "action_todo",
    }
)

_MEDIA_PREFIX = "[来源：耳机媒体] "
_CJK_RUN_RE = re.compile(r"[\u4e00-\u9fff]+")
_MIXED_BOUNDARY_RE = re.compile(r"(?:[a-z0-9]+[\u4e00-\u9fff]|[\u4e00-\u9fff][a-z0-9]+)")
_ASCII_WORD_RE = re.compile(r"[a-z0-9]{2,}")
_SAFE_FTS_TOKEN_RE = re.compile(r"^[a-z0-9\u4e00-\u9fff]{2,32}$")


class MemoryItem(BaseModel):
    memory_id: str
    cursor_seq: int = Field(ge=1)
    session_id: str
    contributing_session_ids: list[str] = Field(default_factory=list)
    category: MemoryCategory = "knowledge_insight"
    title: str = ""
    summary: str = ""
    tags: list[str] = Field(default_factory=list)
    source_track: AudioTrack = "mic"
    source_utterance_ids: list[str] = Field(default_factory=list)
    source_quote: str = ""
    trust_level: MemoryTrustLevel = "session_memory"
    status: MemoryStatus = "active"
    created_at_ms: int = Field(ge=0)
    updated_at_ms: int = Field(ge=0)


class SyncedInsightCard(BaseModel):
    card_id: str
    cursor_seq: int = Field(ge=1)
    trace_id: str = ""
    session_id: str
    trigger_turn_id: str = ""
    kind: str = "voice_answer"
    headline: str = ""
    summary: str = ""
    key_points: list[str] = Field(default_factory=list)
    suggested_action: str = ""
    context_version: int = Field(default=1, ge=0)
    channel: str = "slow"
    status: MemoryStatus = "active"
    created_at_ms: int = Field(ge=0)
    updated_at_ms: int = Field(ge=0)


class MemoryUpsertOutcome(BaseModel):
    action: Literal[
        "inserted",
        "merged",
        "noop_duplicate",
        "rejected_deleted_session",
        "rejected_empty",
        "rejected_missing_utterance",
        "rejected_invalid_quote",
        "rejected_playback_track_isolation",
    ]
    item: MemoryItem | None = None


class MemorySyncBatch(BaseModel):
    memories: list[MemoryItem] = Field(default_factory=list)
    cards: list[SyncedInsightCard] = Field(default_factory=list)
    next_cursor: int = Field(default=0, ge=0)
    has_more: bool = False


def build_cjk_fts_grams(text: str) -> list[str]:
    """Tokenize mixed Chinese + English text into safe CJK bigrams and alphanumeric terms for <5ms FTS5."""
    lowered = text.lower()
    tokens: list[str] = []
    for run in _CJK_RUN_RE.findall(lowered):
        if len(run) == 1:
            continue
        for idx in range(len(run) - 1):
            tokens.append(run[idx : idx + 2])
    for mixed in _MIXED_BOUNDARY_RE.findall(lowered):
        tokens.append(mixed)
    for word in _ASCII_WORD_RE.findall(lowered):
        tokens.append(word[:32])
    deduped: list[str] = []
    seen: set[str] = set()
    for tok in tokens:
        if _SAFE_FTS_TOKEN_RE.match(tok) and tok not in seen:
            seen.add(tok)
            deduped.append(tok)
    return deduped


def verify_utterance_quote(quote: str, utterance_text: str) -> bool:
    """Deterministic anti-hallucination check: require verbatim or punctuation-normalized substring."""
    norm_quote = re.sub(r"\s+", " ", quote).strip().lower()
    norm_text = re.sub(r"\s+", " ", utterance_text).strip().lower()
    if len(norm_quote) < 2 or not norm_text:
        return False
    if norm_quote in norm_text:
        return True
    stripped_quote = re.sub(r"[^\w\u4e00-\u9fff]+", "", norm_quote)
    stripped_text = re.sub(r"[^\w\u4e00-\u9fff]+", "", norm_text)
    if len(stripped_quote) >= 4 and stripped_quote in stripped_text:
        return True
    return False


def _single_line(text: str, max_len: int) -> str:
    return re.sub(r"\s+", " ", text).strip()[:max_len]


def _normalize_category(raw: str) -> MemoryCategory:
    cleaned = raw.strip().lower()
    if cleaned in VALID_MEMORY_CATEGORIES:
        return cleaned  # type: ignore[return-value]
    return "knowledge_insight"


class MemoryVault:
    """Authoritative Gateway Second Brain store (SQLite WAL + CJK-bigram FTS5 + local Markdown mirror)."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        vault_dir: str | Path | None = None,
    ) -> None:
        self._db_path = str(db_path)
        self._vault_dir = Path(vault_dir) if vault_dir else None
        self._lock = threading.RLock()
        if self._db_path != ":memory:":
            Path(self._db_path).expanduser().resolve().parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()
        if self._vault_dir is not None:
            self._vault_dir.mkdir(parents=True, exist_ok=True)
            self._sync_markdown_mirror_locked()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta_counters (
                    key TEXT PRIMARY KEY,
                    val INTEGER NOT NULL
                );
                INSERT OR IGNORE INTO meta_counters(key, val) VALUES ('sync_cursor', 0);

                CREATE TABLE IF NOT EXISTS deleted_sessions (
                    session_id TEXT PRIMARY KEY,
                    deleted_at_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS episodes (
                    episode_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    topic_epoch INTEGER NOT NULL,
                    started_at_ms INTEGER NOT NULL,
                    ended_at_ms INTEGER NOT NULL,
                    utterance_count INTEGER NOT NULL,
                    transcript_json TEXT NOT NULL DEFAULT '[]',
                    updated_at_ms INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_episodes_session_id ON episodes(session_id);

                CREATE TABLE IF NOT EXISTS memory_items (
                    memory_id TEXT PRIMARY KEY,
                    cursor_seq INTEGER NOT NULL UNIQUE,
                    session_id TEXT NOT NULL,
                    contributing_sessions_json TEXT NOT NULL DEFAULT '[]',
                    contributions_json TEXT NOT NULL DEFAULT '[]',
                    category TEXT NOT NULL,
                    title TEXT NOT NULL,
                    summary TEXT NOT NULL,
                    tags_json TEXT NOT NULL DEFAULT '[]',
                    source_track TEXT NOT NULL DEFAULT 'mic',
                    source_utterance_ids_json TEXT NOT NULL DEFAULT '[]',
                    source_quote TEXT NOT NULL DEFAULT '',
                    trust_level TEXT NOT NULL DEFAULT 'session_memory',
                    status TEXT NOT NULL DEFAULT 'active',
                    grams TEXT NOT NULL DEFAULT '',
                    created_at_ms INTEGER NOT NULL,
                    updated_at_ms INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_memory_items_cursor ON memory_items(cursor_seq);
                CREATE INDEX IF NOT EXISTS idx_memory_items_session ON memory_items(session_id);
                CREATE INDEX IF NOT EXISTS idx_memory_items_status ON memory_items(status);

                CREATE VIRTUAL TABLE IF NOT EXISTS memory_items_fts USING fts5(
                    memory_id UNINDEXED,
                    title,
                    summary,
                    tags,
                    grams
                );

                CREATE TABLE IF NOT EXISTS insight_cards (
                    card_id TEXT PRIMARY KEY,
                    cursor_seq INTEGER NOT NULL UNIQUE,
                    trace_id TEXT NOT NULL DEFAULT '',
                    session_id TEXT NOT NULL,
                    trigger_turn_id TEXT NOT NULL DEFAULT '',
                    kind TEXT NOT NULL DEFAULT 'voice_answer',
                    headline TEXT NOT NULL DEFAULT '',
                    summary TEXT NOT NULL DEFAULT '',
                    key_points_json TEXT NOT NULL DEFAULT '[]',
                    suggested_action TEXT NOT NULL DEFAULT '',
                    context_version INTEGER NOT NULL DEFAULT 1,
                    channel TEXT NOT NULL DEFAULT 'slow',
                    status TEXT NOT NULL DEFAULT 'active',
                    created_at_ms INTEGER NOT NULL,
                    updated_at_ms INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_insight_cards_cursor ON insight_cards(cursor_seq);
                CREATE INDEX IF NOT EXISTS idx_insight_cards_session ON insight_cards(session_id);
                """
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _next_cursor_locked(self) -> int:
        self._conn.execute("UPDATE meta_counters SET val = val + 1 WHERE key = 'sync_cursor'")
        row = self._conn.execute("SELECT val FROM meta_counters WHERE key = 'sync_cursor'").fetchone()
        return int(row["val"]) if row is not None else 1

    def is_session_deleted(self, session_id: str) -> bool:
        clean_sid = session_id.strip()
        if not clean_sid:
            return False
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM deleted_sessions WHERE session_id = ? LIMIT 1",
                (clean_sid,),
            ).fetchone()
            return row is not None

    def record_episode(
        self,
        *,
        episode_id: str,
        session_id: str,
        topic_epoch: int,
        utterances: list[Utterance],
        now_ms: int | None = None,
    ) -> bool:
        clean_sid = session_id.strip()
        if not clean_sid or not utterances:
            return False
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        with self._lock:
            if self.is_session_deleted(clean_sid):
                return False
            starts = [
                u.capture_start_wall_ms if u.capture_start_wall_ms > 0 else (u.capture_wall_ms or ts_ms)
                for u in utterances
            ]
            ends = [u.capture_wall_ms if u.capture_wall_ms > 0 else ts_ms for u in utterances]
            transcript_payload = [
                {
                    "utterance_id": u.utterance_id,
                    "track": u.track,
                    "speaker": u.speaker,
                    "text": u.text,
                    "wall_ms": u.capture_wall_ms,
                }
                for u in utterances
            ]
            self._conn.execute(
                """
                INSERT OR REPLACE INTO episodes(
                    episode_id, session_id, topic_epoch, started_at_ms, ended_at_ms,
                    utterance_count, transcript_json, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    episode_id,
                    clean_sid,
                    max(1, topic_epoch),
                    min(starts),
                    max(ends),
                    len(utterances),
                    json.dumps(transcript_payload, ensure_ascii=False),
                    ts_ms,
                ),
            )
            self._conn.commit()
            return True

    def search(
        self,
        query: str,
        *,
        limit: int = 3,
        category: MemoryCategory | None = None,
    ) -> tuple[list[MemoryItem], float]:
        """Sub-5ms zero-LLM-hop lexical + CJK-bigram FTS5 search over active Second Brain memories."""
        t0 = time.perf_counter()
        grams = build_cjk_fts_grams(query)
        query_tokens = grams[:24]
        if not query_tokens:
            return [], round((time.perf_counter() - t0) * 1000.0, 3)

        fts_expr = " OR ".join(f'"{tok}"' for tok in query_tokens)
        with self._lock:
            if category is not None:
                rows = self._conn.execute(
                    """
                    SELECT m.*
                    FROM memory_items_fts f
                    JOIN memory_items m ON m.rowid = f.rowid
                    WHERE memory_items_fts MATCH ?
                      AND m.status = 'active'
                      AND m.category = ?
                    ORDER BY bm25(memory_items_fts, 0.0, 3.0, 2.0, 2.5, 1.0) ASC, m.updated_at_ms DESC
                    LIMIT ?
                    """,
                    (fts_expr, category, max(1, limit)),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT m.*
                    FROM memory_items_fts f
                    JOIN memory_items m ON m.rowid = f.rowid
                    WHERE memory_items_fts MATCH ?
                      AND m.status = 'active'
                    ORDER BY bm25(memory_items_fts, 0.0, 3.0, 2.0, 2.5, 1.0) ASC, m.updated_at_ms DESC
                    LIMIT ?
                    """,
                    (fts_expr, max(1, limit)),
                ).fetchall()
            items = [self._row_to_memory_item(r) for r in rows]
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        return items, elapsed_ms

    def prefetch_for_fast_loop(self, query: str, *, limit: int = 3) -> list[dict[str, str]]:
        """Format <5ms FTS5 memory hits as non-authorizing background evidence for fast Cue / triage."""
        items, _elapsed_ms = self.search(query, limit=limit)
        out: list[dict[str, str]] = []
        for item in items:
            tag_suffix = f" [{'/'.join(item.tags[:3])}]" if item.tags else ""
            out.append(
                {
                    # Commercial safety invariant: NEVER emit 'approved_profile' from MemoryVault!
                    "trust_level": item.trust_level,
                    "summary": f"[{item.category}] {item.title}：{item.summary}{tag_suffix}"[:260],
                    "source": f"memory:{item.memory_id}",
                }
            )
        return out

    def list_active_memories(
        self,
        *,
        limit: int = 50,
        category: MemoryCategory | None = None,
    ) -> list[MemoryItem]:
        with self._lock:
            if category is not None:
                rows = self._conn.execute(
                    """
                    SELECT * FROM memory_items
                    WHERE status = 'active' AND category = ?
                    ORDER BY updated_at_ms DESC, cursor_seq DESC
                    LIMIT ?
                    """,
                    (category, max(1, limit)),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT * FROM memory_items
                    WHERE status = 'active'
                    ORDER BY updated_at_ms DESC, cursor_seq DESC
                    LIMIT ?
                    """,
                    (max(1, limit),),
                ).fetchall()
            return [self._row_to_memory_item(r) for r in rows]

    def upsert_from_agent(
        self,
        *,
        session_id: str,
        category: str,
        title: str,
        summary: str,
        tags: list[str] | None,
        source_utterance_id: str,
        source_quote: str,
        episode_utterances: dict[str, Utterance],
        now_ms: int | None = None,
    ) -> MemoryUpsertOutcome:
        """Validate 4 hard governance gates before inserting or merging an agent-extracted memory."""
        clean_sid = session_id.strip()
        clean_title = _single_line(title, 96)
        clean_summary = _single_line(summary, 360)
        clean_quote = _single_line(source_quote, 220)
        clean_utt_id = source_utterance_id.strip()
        if not clean_sid or not clean_title or not clean_summary:
            return MemoryUpsertOutcome(action="rejected_empty")

        src_utt = episode_utterances.get(clean_utt_id)
        if src_utt is None:
            return MemoryUpsertOutcome(action="rejected_missing_utterance")

        if not verify_utterance_quote(clean_quote, src_utt.text):
            return MemoryUpsertOutcome(action="rejected_invalid_quote")

        norm_cat = _normalize_category(category)
        is_playback_source = src_utt.track == "playback" or src_utt.speaker == "media"
        if is_playback_source:
            # Gate 1: Physical audio track firewall — PLAYBACK media NEVER writes client facts, preferences, or todos!
            if norm_cat in ("client_project", "preference_fact", "action_todo"):
                return MemoryUpsertOutcome(action="rejected_playback_track_isolation")
            has_owner_mic_engagement = any(
                u.track == "mic"
                and u.speaker != "media"
                and len(re.sub(r"[\s。，、！？,.!?…]+", "", u.text)) >= 4
                for u in episode_utterances.values()
            )
            if not has_owner_mic_engagement:
                return MemoryUpsertOutcome(action="rejected_playback_track_isolation")
            norm_cat = "media_insight"
            effective_track: AudioTrack = "playback"
            trust_level: MemoryTrustLevel = "external_unverified"
            if not clean_title.startswith(_MEDIA_PREFIX.strip()):
                clean_title = _single_line(f"{_MEDIA_PREFIX}{clean_title}", 96)
        else:
            effective_track = "mic"
            trust_level = "external_unverified" if norm_cat == "media_insight" else "session_memory"
            if norm_cat == "media_insight" and not clean_title.startswith(_MEDIA_PREFIX.strip()):
                clean_title = _single_line(f"{_MEDIA_PREFIX}{clean_title}", 96)

        clean_tags = [
            _single_line(str(t), 28)
            for t in (tags or [])
            if _single_line(str(t), 28)
        ][:6]

        return self._persist_validated_memory(
            session_id=clean_sid,
            category=norm_cat,
            title=clean_title,
            summary=clean_summary,
            tags=clean_tags,
            source_track=effective_track,
            source_utterance_id=clean_utt_id,
            source_quote=clean_quote,
            trust_level=trust_level,
            now_ms=now_ms,
        )

    def save_manual_knowledge_note(
        self,
        *,
        session_id: str,
        title: str,
        summary: str,
        key_points: list[str],
        tags: list[str],
        source_excerpt: str,
        recent_utterances: list[Utterance],
        now_ms: int | None = None,
    ) -> MemoryItem | None:
        """Persist explicit Owner-tapped '记为知识' card into unified FTS5 store & Markdown vault."""
        clean_sid = session_id.strip() or "knowledge_inbox"
        clean_title = _single_line(title, 96)
        full_summary = summary.strip()
        if key_points:
            joined_pts = "；".join(_single_line(pt, 120) for pt in key_points[:4] if pt.strip())
            if joined_pts:
                full_summary = f"{full_summary}（要点：{joined_pts}）"
        clean_summary = _single_line(full_summary, 420)
        if not clean_title or not clean_summary:
            return None

        non_empty_utts = [u for u in recent_utterances if u.text.strip()]
        all_playback = bool(non_empty_utts) and all(
            u.track == "playback" or u.speaker == "media" for u in non_empty_utts
        )
        effective_track: AudioTrack = "playback" if all_playback else "mic"
        category: MemoryCategory = "media_insight" if all_playback else "knowledge_insight"
        trust_level: MemoryTrustLevel = "external_unverified" if all_playback else "session_memory"
        if all_playback and not clean_title.startswith(_MEDIA_PREFIX.strip()):
            clean_title = _single_line(f"{_MEDIA_PREFIX}{clean_title}", 96)

        last_utt_id = non_empty_utts[-1].utterance_id if non_empty_utts else "manual_note"
        clean_tags = [_single_line(t, 28) for t in tags if _single_line(t, 28)][:6]
        outcome = self._persist_validated_memory(
            session_id=clean_sid,
            category=category,
            title=clean_title,
            summary=clean_summary,
            tags=clean_tags,
            source_track=effective_track,
            source_utterance_id=last_utt_id,
            source_quote=_single_line(source_excerpt, 220),
            trust_level=trust_level,
            now_ms=now_ms,
        )
        return outcome.item

    def _persist_validated_memory(
        self,
        *,
        session_id: str,
        category: MemoryCategory,
        title: str,
        summary: str,
        tags: list[str],
        source_track: AudioTrack,
        source_utterance_id: str,
        source_quote: str,
        trust_level: MemoryTrustLevel,
        now_ms: int | None,
    ) -> MemoryUpsertOutcome:
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        with self._lock:
            if self.is_session_deleted(session_id):
                return MemoryUpsertOutcome(action="rejected_deleted_session")

            candidates, _dt = self.search(f"{title} {summary}", limit=5, category=category)
            new_gram_set = set(build_cjk_fts_grams(f"{title} {summary}"))
            norm_new_title = re.sub(r"[^\w\u4e00-\u9fff]+", "", title.lower())
            norm_new_summary = re.sub(r"[^\w\u4e00-\u9fff]+", "", summary.lower())

            for cand in candidates:
                if cand.source_track != source_track or cand.status != "active":
                    continue
                cand_gram_set = set(build_cjk_fts_grams(f"{cand.title} {cand.summary}"))
                jaccard = len(new_gram_set & cand_gram_set) / max(1, len(new_gram_set | cand_gram_set))
                norm_cand_title = re.sub(r"[^\w\u4e00-\u9fff]+", "", cand.title.lower())
                norm_cand_summary = re.sub(r"[^\w\u4e00-\u9fff]+", "", cand.summary.lower())

                if norm_new_summary and (
                    norm_new_summary in norm_cand_summary or jaccard >= 0.84
                ):
                    return MemoryUpsertOutcome(action="noop_duplicate", item=cand)

                if (norm_new_title and norm_new_title == norm_cand_title) or jaccard >= 0.35:
                    row = self._conn.execute(
                        "SELECT rowid, * FROM memory_items WHERE memory_id = ?",
                        (cand.memory_id,),
                    ).fetchone()
                    if row is None:
                        break
                    rowid = int(row["rowid"])
                    contribs = json.loads(row["contributions_json"] or "[]")
                    contribs.append(
                        {
                            "session_id": session_id,
                            "title": title,
                            "summary": summary,
                            "tags": tags,
                            "source_utterance_id": source_utterance_id,
                            "source_quote": source_quote,
                            "ts_ms": ts_ms,
                        }
                    )
                    item = self._rebuild_and_update_memory_from_contributions_locked(
                        rowid=rowid,
                        memory_id=cand.memory_id,
                        category=category,
                        source_track=source_track,
                        trust_level=trust_level,
                        created_at_ms=int(row["created_at_ms"]),
                        updated_at_ms=ts_ms,
                        contributions=contribs,
                    )
                    self._conn.commit()
                    self._sync_markdown_mirror_locked()
                    return MemoryUpsertOutcome(action="merged", item=item)

            memory_id = f"mem_{uuid.uuid4().hex[:12]}"
            cursor_seq = self._next_cursor_locked()
            contributions = [
                {
                    "session_id": session_id,
                    "title": title,
                    "summary": summary,
                    "tags": tags,
                    "source_utterance_id": source_utterance_id,
                    "source_quote": source_quote,
                    "ts_ms": ts_ms,
                }
            ]
            grams_str = " ".join(build_cjk_fts_grams(f"{title} {summary} {' '.join(tags)}"))
            utt_ids = [source_utterance_id] if source_utterance_id else []
            cur = self._conn.execute(
                """
                INSERT INTO memory_items(
                    memory_id, cursor_seq, session_id, contributing_sessions_json, contributions_json,
                    category, title, summary, tags_json, source_track, source_utterance_ids_json,
                    source_quote, trust_level, status, grams, created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?, ?, ?)
                """,
                (
                    memory_id,
                    cursor_seq,
                    session_id,
                    json.dumps([session_id], ensure_ascii=False),
                    json.dumps(contributions, ensure_ascii=False),
                    category,
                    title,
                    summary,
                    json.dumps(tags, ensure_ascii=False),
                    source_track,
                    json.dumps(utt_ids, ensure_ascii=False),
                    source_quote,
                    trust_level,
                    grams_str,
                    ts_ms,
                    ts_ms,
                ),
            )
            rowid = int(cur.lastrowid or 0)
            self._conn.execute(
                """
                INSERT INTO memory_items_fts(rowid, memory_id, title, summary, tags, grams)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (rowid, memory_id, title, summary, " ".join(tags), grams_str),
            )
            self._conn.commit()
            self._sync_markdown_mirror_locked()
            inserted = MemoryItem(
                memory_id=memory_id,
                cursor_seq=cursor_seq,
                session_id=session_id,
                contributing_session_ids=[session_id],
                category=category,
                title=title,
                summary=summary,
                tags=tags,
                source_track=source_track,
                source_utterance_ids=utt_ids,
                source_quote=source_quote,
                trust_level=trust_level,
                status="active",
                created_at_ms=ts_ms,
                updated_at_ms=ts_ms,
            )
            return MemoryUpsertOutcome(action="inserted", item=inserted)

    def _rebuild_and_update_memory_from_contributions_locked(
        self,
        *,
        rowid: int,
        memory_id: str,
        category: MemoryCategory,
        source_track: AudioTrack,
        trust_level: MemoryTrustLevel,
        created_at_ms: int,
        updated_at_ms: int,
        contributions: list[dict[str, Any]],
    ) -> MemoryItem:
        primary_sid = str(contributions[0]["session_id"])
        session_ids = list(dict.fromkeys(str(c["session_id"]) for c in contributions if c.get("session_id")))
        primary_title = _single_line(str(contributions[0].get("title") or "第二大脑记忆"), 96)

        summaries: list[str] = []
        seen_norm: list[str] = []
        for c in contributions:
            s = _single_line(str(c.get("summary") or ""), 360)
            norm_s = re.sub(r"[^\w\u4e00-\u9fff]+", "", s.lower())
            if s and norm_s and not any(norm_s in prev for prev in seen_norm):
                summaries.append(s)
                seen_norm.append(norm_s)
        merged_summary = _single_line("；".join(summaries), 480)

        merged_tags: list[str] = []
        for c in contributions:
            for t in c.get("tags") or []:
                ct = _single_line(str(t), 28)
                if ct and ct not in merged_tags:
                    merged_tags.append(ct)
        merged_tags = merged_tags[:8]

        utt_ids = list(
            dict.fromkeys(
                str(c.get("source_utterance_id") or "").strip()
                for c in contributions
                if str(c.get("source_utterance_id") or "").strip()
            )
        )[:12]
        latest_quote = ""
        for c in reversed(contributions):
            q = _single_line(str(c.get("source_quote") or ""), 220)
            if q:
                latest_quote = q
                break

        cursor_seq = self._next_cursor_locked()
        grams_str = " ".join(build_cjk_fts_grams(f"{primary_title} {merged_summary} {' '.join(merged_tags)}"))
        self._conn.execute(
            """
            UPDATE memory_items
            SET cursor_seq = ?,
                session_id = ?,
                contributing_sessions_json = ?,
                contributions_json = ?,
                title = ?,
                summary = ?,
                tags_json = ?,
                source_utterance_ids_json = ?,
                source_quote = ?,
                grams = ?,
                status = 'active',
                updated_at_ms = ?
            WHERE memory_id = ?
            """,
            (
                cursor_seq,
                primary_sid,
                json.dumps(session_ids, ensure_ascii=False),
                json.dumps(contributions, ensure_ascii=False),
                primary_title,
                merged_summary,
                json.dumps(merged_tags, ensure_ascii=False),
                json.dumps(utt_ids, ensure_ascii=False),
                latest_quote,
                grams_str,
                updated_at_ms,
                memory_id,
            ),
        )
        self._conn.execute("DELETE FROM memory_items_fts WHERE rowid = ?", (rowid,))
        self._conn.execute(
            """
            INSERT INTO memory_items_fts(rowid, memory_id, title, summary, tags, grams)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (rowid, memory_id, primary_title, merged_summary, " ".join(merged_tags), grams_str),
        )
        return MemoryItem(
            memory_id=memory_id,
            cursor_seq=cursor_seq,
            session_id=primary_sid,
            contributing_session_ids=session_ids,
            category=category,
            title=primary_title,
            summary=merged_summary,
            tags=merged_tags,
            source_track=source_track,
            source_utterance_ids=utt_ids,
            source_quote=latest_quote,
            trust_level=trust_level,
            status="active",
            created_at_ms=created_at_ms,
            updated_at_ms=updated_at_ms,
        )

    def revoke_memory(self, memory_id: str, *, now_ms: int | None = None) -> MemoryItem | None:
        """One-tap undo/revoke: wipes text, drops from FTS5 recall, bumps sync cursor, and updates Markdown."""
        clean_id = memory_id.strip()
        if not clean_id:
            return None
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        with self._lock:
            row = self._conn.execute(
                "SELECT rowid, * FROM memory_items WHERE memory_id = ?",
                (clean_id,),
            ).fetchone()
            if row is None:
                return None
            if row["status"] == "revoked":
                return self._row_to_memory_item(row)
            rowid = int(row["rowid"])
            cursor_seq = self._next_cursor_locked()
            self._conn.execute("DELETE FROM memory_items_fts WHERE rowid = ?", (rowid,))
            self._conn.execute(
                """
                UPDATE memory_items
                SET cursor_seq = ?,
                    contributions_json = '[]',
                    title = '',
                    summary = '',
                    tags_json = '[]',
                    source_utterance_ids_json = '[]',
                    source_quote = '',
                    grams = '',
                    status = 'revoked',
                    updated_at_ms = ?
                WHERE memory_id = ?
                """,
                (cursor_seq, ts_ms, clean_id),
            )
            self._conn.commit()
            self._sync_markdown_mirror_locked()
            updated = self._conn.execute(
                "SELECT * FROM memory_items WHERE memory_id = ?",
                (clean_id,),
            ).fetchone()
            return self._row_to_memory_item(updated) if updated is not None else None

    def record_insight_card(
        self,
        card: InsightCardEnvelope,
        *,
        now_ms: int | None = None,
    ) -> SyncedInsightCard | None:
        clean_sid = card.session_id.strip()
        if not clean_sid or not card.card_id.strip():
            return None
        ts_ms = now_ms if now_ms is not None else (card.created_at_ms or int(time.time() * 1000))
        with self._lock:
            if self.is_session_deleted(clean_sid):
                return None
            cursor_seq = self._next_cursor_locked()
            created_ms = card.created_at_ms if card.created_at_ms > 0 else ts_ms
            self._conn.execute(
                """
                INSERT OR REPLACE INTO insight_cards(
                    card_id, cursor_seq, trace_id, session_id, trigger_turn_id, kind,
                    headline, summary, key_points_json, suggested_action, context_version,
                    channel, status, created_at_ms, updated_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?, ?)
                """,
                (
                    card.card_id,
                    cursor_seq,
                    card.trace_id,
                    clean_sid,
                    card.trigger_turn_id,
                    card.kind,
                    card.headline,
                    card.summary,
                    json.dumps(card.key_points, ensure_ascii=False),
                    card.suggested_action,
                    card.context_version,
                    card.channel,
                    created_ms,
                    ts_ms,
                ),
            )
            self._conn.commit()
            return SyncedInsightCard(
                card_id=card.card_id,
                cursor_seq=cursor_seq,
                trace_id=card.trace_id,
                session_id=clean_sid,
                trigger_turn_id=card.trigger_turn_id,
                kind=card.kind,
                headline=card.headline,
                summary=card.summary,
                key_points=list(card.key_points),
                suggested_action=card.suggested_action,
                context_version=card.context_version,
                channel=card.channel,
                status="active",
                created_at_ms=created_ms,
                updated_at_ms=ts_ms,
            )

    def delete_session(self, session_id: str, *, now_ms: int | None = None) -> dict[str, int]:
        """Cascade-purge a deleted session from episodes, FTS5, merged memories, cards, and Markdown vault."""
        clean_sid = session_id.strip()
        if not clean_sid:
            return {"revoked_memories": 0, "updated_memories": 0, "revoked_cards": 0}
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        revoked_memories = 0
        updated_memories = 0
        revoked_cards = 0
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO deleted_sessions(session_id, deleted_at_ms) VALUES (?, ?)",
                (clean_sid, ts_ms),
            )
            self._conn.execute("DELETE FROM episodes WHERE session_id = ?", (clean_sid,))

            rows = self._conn.execute(
                "SELECT rowid, * FROM memory_items WHERE status = 'active'"
            ).fetchall()
            for row in rows:
                sessions = set(json.loads(row["contributing_sessions_json"] or "[]"))
                if clean_sid not in sessions and row["session_id"] != clean_sid:
                    continue
                rowid = int(row["rowid"])
                memory_id = str(row["memory_id"])
                contribs = [
                    c
                    for c in json.loads(row["contributions_json"] or "[]")
                    if str(c.get("session_id") or "") != clean_sid
                ]
                if not contribs:
                    cursor_seq = self._next_cursor_locked()
                    self._conn.execute("DELETE FROM memory_items_fts WHERE rowid = ?", (rowid,))
                    self._conn.execute(
                        """
                        UPDATE memory_items
                        SET cursor_seq = ?,
                            contributing_sessions_json = '[]',
                            contributions_json = '[]',
                            title = '',
                            summary = '',
                            tags_json = '[]',
                            source_utterance_ids_json = '[]',
                            source_quote = '',
                            grams = '',
                            status = 'revoked',
                            updated_at_ms = ?
                        WHERE memory_id = ?
                        """,
                        (cursor_seq, ts_ms, memory_id),
                    )
                    revoked_memories += 1
                else:
                    self._rebuild_and_update_memory_from_contributions_locked(
                        rowid=rowid,
                        memory_id=memory_id,
                        category=_normalize_category(str(row["category"])),
                        source_track="playback" if row["source_track"] == "playback" else "mic",
                        trust_level=(
                            "external_unverified"
                            if row["trust_level"] == "external_unverified"
                            else "session_memory"
                        ),
                        created_at_ms=int(row["created_at_ms"]),
                        updated_at_ms=ts_ms,
                        contributions=contribs,
                    )
                    updated_memories += 1

            card_rows = self._conn.execute(
                "SELECT card_id FROM insight_cards WHERE session_id = ? AND status = 'active'",
                (clean_sid,),
            ).fetchall()
            for crow in card_rows:
                cid = str(crow["card_id"])
                cursor_seq = self._next_cursor_locked()
                self._conn.execute(
                    """
                    UPDATE insight_cards
                    SET cursor_seq = ?,
                        headline = '',
                        summary = '',
                        key_points_json = '[]',
                        suggested_action = '',
                        status = 'revoked',
                        updated_at_ms = ?
                    WHERE card_id = ?
                    """,
                    (cursor_seq, ts_ms, cid),
                )
                revoked_cards += 1

            self._conn.commit()
            self._sync_markdown_mirror_locked()
        return {
            "revoked_memories": revoked_memories,
            "updated_memories": updated_memories,
            "revoked_cards": revoked_cards,
        }

    def sync_changes(self, *, after_cursor: int = 0, limit: int = 100) -> MemorySyncBatch:
        """Return strictly ordered unified cursor page across memory_items and insight_cards."""
        safe_after = max(0, after_cursor)
        safe_limit = max(1, min(250, limit))
        with self._lock:
            mem_rows = self._conn.execute(
                """
                SELECT * FROM memory_items
                WHERE cursor_seq > ?
                ORDER BY cursor_seq ASC
                LIMIT ?
                """,
                (safe_after, safe_limit + 1),
            ).fetchall()
            card_rows = self._conn.execute(
                """
                SELECT * FROM insight_cards
                WHERE cursor_seq > ?
                ORDER BY cursor_seq ASC
                LIMIT ?
                """,
                (safe_after, safe_limit + 1),
            ).fetchall()

            tagged: list[tuple[int, str, Any]] = []
            for r in mem_rows:
                item = self._row_to_memory_item(r)
                tagged.append((item.cursor_seq, "memory", item))
            for r in card_rows:
                card = self._row_to_synced_card(r)
                tagged.append((card.cursor_seq, "card", card))

            tagged.sort(key=lambda x: x[0])
            has_more = len(tagged) > safe_limit
            page = tagged[:safe_limit]

            memories = [obj for _seq, kind, obj in page if kind == "memory"]
            cards = [obj for _seq, kind, obj in page if kind == "card"]
            next_cursor = page[-1][0] if page else safe_after
            return MemorySyncBatch(
                memories=memories,
                cards=cards,
                next_cursor=next_cursor,
                has_more=has_more,
            )

    def _row_to_memory_item(self, row: sqlite3.Row) -> MemoryItem:
        raw_track = str(row["source_track"] or "mic")
        raw_trust = str(row["trust_level"] or "session_memory")
        raw_status = str(row["status"] or "active")
        return MemoryItem(
            memory_id=str(row["memory_id"]),
            cursor_seq=int(row["cursor_seq"]),
            session_id=str(row["session_id"]),
            contributing_session_ids=list(json.loads(row["contributing_sessions_json"] or "[]")),
            category=_normalize_category(str(row["category"])),
            title=str(row["title"] or ""),
            summary=str(row["summary"] or ""),
            tags=list(json.loads(row["tags_json"] or "[]")),
            source_track="playback" if raw_track == "playback" else "mic",
            source_utterance_ids=list(json.loads(row["source_utterance_ids_json"] or "[]")),
            source_quote=str(row["source_quote"] or ""),
            trust_level="external_unverified" if raw_trust == "external_unverified" else "session_memory",
            status="revoked" if raw_status == "revoked" else "active",
            created_at_ms=int(row["created_at_ms"]),
            updated_at_ms=int(row["updated_at_ms"]),
        )

    def _row_to_synced_card(self, row: sqlite3.Row) -> SyncedInsightCard:
        raw_status = str(row["status"] or "active")
        return SyncedInsightCard(
            card_id=str(row["card_id"]),
            cursor_seq=int(row["cursor_seq"]),
            trace_id=str(row["trace_id"] or ""),
            session_id=str(row["session_id"]),
            trigger_turn_id=str(row["trigger_turn_id"] or ""),
            kind=str(row["kind"] or "voice_answer"),
            headline=str(row["headline"] or ""),
            summary=str(row["summary"] or ""),
            key_points=list(json.loads(row["key_points_json"] or "[]")),
            suggested_action=str(row["suggested_action"] or ""),
            context_version=int(row["context_version"]),
            channel=str(row["channel"] or "slow"),
            status="revoked" if raw_status == "revoked" else "active",
            created_at_ms=int(row["created_at_ms"]),
            updated_at_ms=int(row["updated_at_ms"]),
        )

    def _sync_markdown_mirror_locked(self) -> None:
        if self._vault_dir is None:
            return
        rows = self._conn.execute(
            """
            SELECT * FROM memory_items
            WHERE status = 'active'
            ORDER BY updated_at_ms DESC, cursor_seq DESC
            """
        ).fetchall()
        active_items = [self._row_to_memory_item(r) for r in rows]
        now_iso = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")

        daily_dir = self._vault_dir / "daily"
        daily_dir.mkdir(parents=True, exist_ok=True)

        by_date: dict[str, list[MemoryItem]] = {}
        for item in active_items:
            dt = datetime.fromtimestamp(max(0, item.updated_at_ms) / 1000.0, tz=timezone.utc).astimezone()
            date_key = dt.strftime("%Y-%m-%d")
            by_date.setdefault(date_key, []).append(item)

        # Remove stale daily markdown files whose memories were all revoked/deleted!
        for existing_md in daily_dir.glob("*.md"):
            if existing_md.stem not in by_date:
                try:
                    existing_md.unlink()
                except OSError:
                    pass

        for date_key, day_items in by_date.items():
            content = self._render_markdown_doc(
                vault_view=f"daily:{date_key}",
                heading=f"Telecue 第二大脑每日记忆 · {date_key}",
                updated_iso=now_iso,
                items=day_items,
            )
            self._atomic_write_text(daily_dir / f"{date_key}.md", content)

        thematic_views: list[tuple[str, str, tuple[MemoryCategory, ...]]] = [
            (
                "clients_and_projects.md",
                "客户与项目记忆（AI 改造 / 独立站 / GEO）",
                ("client_project",),
            ),
            (
                "knowledge_and_media.md",
                "行业新知与媒体认知提炼",
                ("knowledge_insight", "media_insight"),
            ),
            (
                "todos_and_preferences.md",
                "待跟进线索与个人方法论偏好",
                ("action_todo", "preference_fact"),
            ),
        ]
        for filename, heading, cats in thematic_views:
            subset = [m for m in active_items if m.category in cats]
            content = self._render_markdown_doc(
                vault_view=filename[:-3],
                heading=f"Telecue 第二大脑 · {heading}",
                updated_iso=now_iso,
                items=subset,
            )
            self._atomic_write_text(self._vault_dir / filename, content)

    @staticmethod
    def _render_markdown_doc(
        *,
        vault_view: str,
        heading: str,
        updated_iso: str,
        items: list[MemoryItem],
    ) -> str:
        lines = [
            "---",
            f'vault_view: "{vault_view}"',
            f'updated_at: "{updated_iso}"',
            f"active_memory_count: {len(items)}",
            "---",
            "",
            f"# {heading}",
            "",
        ]
        if not items:
            lines.append("- 暂无有效记忆条目。")
            return "\n".join(lines) + "\n"

        category_labels: dict[MemoryCategory, str] = {
            "client_project": "客户与项目上下文",
            "knowledge_insight": "硬核认知与方法论",
            "media_insight": "耳机媒体启发",
            "action_todo": "待跟进线索（未确认商务承诺）",
            "preference_fact": "机主偏好与工作原则",
        }
        for cat in (
            "client_project",
            "knowledge_insight",
            "media_insight",
            "action_todo",
            "preference_fact",
        ):
            cat_items = [m for m in items if m.category == cat]
            if not cat_items:
                continue
            lines.append(f"## {category_labels[cat]}")
            lines.append("")
            for m in cat_items:
                track_badge = "耳机媒体" if m.source_track == "playback" else "麦克风"
                tags_part = f" `{'` `'.join(m.tags)}`" if m.tags else ""
                lines.append(f"- **{m.title}** ({track_badge} · `{m.memory_id}`){tags_part}")
                lines.append(f"  - {m.summary}")
                if m.source_quote:
                    lines.append(f"  - > 原文证据 (`{','.join(m.source_utterance_ids[:3])}`): {m.source_quote}")
            lines.append("")
        return "\n".join(lines).rstrip() + "\n"

    @staticmethod
    def _atomic_write_text(target: Path, content: str) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = target.parent / f".{target.name}.{uuid.uuid4().hex[:8]}.tmp"
        tmp_path.write_text(content, encoding="utf-8")
        os.replace(tmp_path, target)

from __future__ import annotations

from collections import OrderedDict, deque
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import threading
import time
import unicodedata
import uuid
from typing import Any, Literal

from pydantic import BaseModel, Field

from telecue_gateway.ambient import is_trivial_utterance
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
_DAILY_FILENAME_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_QUERY_FILLER_RE = re.compile(r"(?:上次|这次|刚才|之前|请问|那个|这个|怎么|什么|为什么|是不是|能不能|帮我|一下)")
_MAX_CONTRIBUTIONS_PER_MEMORY = 12
_QUERY_STOP_GRAMS: frozenset[str] = frozenset(
    {
        "上次",
        "次那",
        "那个",
        "个客",
        "之前",
        "前聊",
        "怎么",
        "么回",
        "么跟",
        "什么",
        "可以",
        "一下",
        "我们",
        "这个",
        "刚才",
        "帮我",
    }
)


class MemoryItem(BaseModel):
    memory_id: str
    vault_id: str = ""
    cursor_seq: int = Field(ge=1)
    session_id: str
    trigger_session_id: str = ""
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
    vault_id: str = ""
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
        "rejected_revoked_utterance",
        "rejected_empty",
        "rejected_missing_utterance",
        "rejected_invalid_quote",
        "rejected_playback_track_isolation",
    ]
    item: MemoryItem | None = None


class MemorySyncBatch(BaseModel):
    vault_id: str = ""
    memories: list[MemoryItem] = Field(default_factory=list)
    cards: list[SyncedInsightCard] = Field(default_factory=list)
    next_cursor: int = Field(default=0, ge=0)
    has_more: bool = False


def build_cjk_fts_grams(text: str) -> list[str]:
    """Tokenize mixed Chinese + English text into safe CJK bigrams and alphanumeric terms for <5ms FTS5."""
    lowered = unicodedata.normalize("NFKC", text).lower()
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


_PROSE_STRIP_CHARS = r"\s，、；！？“”‘’（）【】《》()\[\]\"'!;?…"
_PROSE_BETWEEN_DIGITS_RE = re.compile(rf"(?<=\d)[{_PROSE_STRIP_CHARS}。]+(?=\d)")
_PROSE_PUNCT_ONLY_RE = re.compile(rf"[{_PROSE_STRIP_CHARS}]+")
_UNARY_SPACED_SIGN_RE = re.compile(r"(?:^|(?<=[^0-9%\s]))(\s*[+\-±¥$€])\s+(?=\d)")
_SIGNED_NUMERIC_RE = re.compile(r"(?<!\d)[+\-±¥$€]?\d+(?:[.,:/]\d+)*%?")
_CASE_SENSITIVE_NUMBER_UNIT_RE = re.compile(
    r"(\d+(?:\.\d+)?)\s*([KMGTPEZY]?i?(?:B/s|b/s|Bps|bps|B|b)|mW|MW|mA|MA|mV|MV|mHz|MHz|kHz|GHz|ms|MS|dBm|dB)(?![a-zA-Z])"
)
_CASE_SENSITIVE_STANDALONE_UNIT_RE = re.compile(
    r"(?<![a-zA-Z])([KMGTPEZY]i?(?:B/s|b/s|Bps|bps|B|b)|B/s|b/s|Bps|bps|mW|MW|mHz|MHz)(?![a-zA-Z])"
)
_EXCERPT_CLAUSE_SPLIT_RE = re.compile(
    r"(?:[\s\n/|；;，,。!！？?、~～（）()【】\[\]《》“”‘’\"'…—]+|(?<!\d)[:：](?!\d))+"
)


def _collapse_unary_spaced_signs(text: str) -> str:
    return _UNARY_SPACED_SIGN_RE.sub(lambda m: m.group(1), text)


def _encode_unit_case(unit: str) -> str:
    return "".join(f"_u{ch.lower()}_" if ch.isupper() else ch for ch in unit)


def _encode_case_sensitive_units_before_lower(raw_text: str) -> str:
    norm = unicodedata.normalize("NFKC", raw_text)
    norm = _CASE_SENSITIVE_NUMBER_UNIT_RE.sub(
        lambda m: f"{m.group(1)}{_encode_unit_case(m.group(2))}",
        norm,
    )
    norm = _CASE_SENSITIVE_STANDALONE_UNIT_RE.sub(
        lambda m: _encode_unit_case(m.group(1)),
        norm,
    )
    return norm


def _strip_prose_punctuation_preserving_numbers(text: str) -> str:
    """Strip prose punctuation while preserving all arithmetic/decimal/unit operators and never fusing separated digits ('12（34）' != '1234', '12 - 34' != '12 + 34', '12.5' != '125')."""
    norm = _collapse_unary_spaced_signs(unicodedata.normalize("NFKC", text)).lower()
    norm = _PROSE_BETWEEN_DIGITS_RE.sub("_", norm)
    norm = _PROSE_PUNCT_ONLY_RE.sub("", norm)
    norm = re.sub(r"(?<!\d)[。.,:]+(?!\d)", "", norm)
    return norm


def _sign_neutral_skeleton(text: str) -> str:
    return re.sub(r"(?<!\d)[+\-±]+(?=\d)", "", _strip_prose_punctuation_preserving_numbers(text))


def _extract_numeric_tokens(text: str) -> set[str]:
    norm = _collapse_unary_spaced_signs(unicodedata.normalize("NFKC", text)).lower()
    return set(_SIGNED_NUMERIC_RE.findall(norm))


def _extract_case_sensitive_units(raw_text: str) -> set[str]:
    norm = unicodedata.normalize("NFKC", raw_text)
    units = {f"{num}{unit}" for num, unit in _CASE_SENSITIVE_NUMBER_UNIT_RE.findall(norm)}
    units.update(_CASE_SENSITIVE_STANDALONE_UNIT_RE.findall(norm))
    return units


def _extract_firewall_tokens(text: str) -> set[str]:
    norm = _collapse_unary_spaced_signs(unicodedata.normalize("NFKC", text))
    return set(build_cjk_fts_grams(norm)) | _extract_numeric_tokens(norm) | _extract_case_sensitive_units(norm)


_GENERIC_PARAPHRASE_WORDS: tuple[str, ...] = tuple(
    (
        "客户 项目 方案 需求 记录 总结 要点 知识 笔记 待办 跟进 偏好 原则 "
        "目前 需要 进行 计划 准备 讨论 确认 提出 希望 要求 表示 提到 关于 以及 "
        "已经 正在 后续 使用 启动 推进 完成 沟通 安排 补充 说明 反馈 建议 目标 阶段 内容 问题 情况"
    ).split()
)
_GENERIC_PARAPHRASE_TOKENS: frozenset[str] = frozenset(
    build_cjk_fts_grams(" ".join(_GENERIC_PARAPHRASE_WORDS))
)


def _strip_unspoken_generic_words(raw_text: str, norm_surv_mic: str) -> str:
    cleaned = unicodedata.normalize("NFKC", raw_text)
    for gw in _GENERIC_PARAPHRASE_WORDS:
        if gw not in norm_surv_mic:
            cleaned = cleaned.replace(gw, " ")
    return cleaned


def verify_utterance_quote(quote: str, utterance_text: str, *, min_substantive_chars: int = 4) -> bool:
    """Deterministic anti-hallucination check preserving numeric decimals, separators, operators, and positional case-sensitive units (P1-1 / R7-P1-10 / R8-P1-7)."""
    enc_quote = _collapse_unary_spaced_signs(_encode_case_sensitive_units_before_lower(quote))
    enc_text = _collapse_unary_spaced_signs(_encode_case_sensitive_units_before_lower(utterance_text))
    norm_quote = re.sub(r"\s+", " ", enc_quote).strip().lower()
    norm_text = re.sub(r"\s+", " ", enc_text).strip().lower()
    if not norm_quote or not norm_text or is_trivial_utterance(quote):
        return False
    raw_norm_quote = unicodedata.normalize("NFKC", quote).strip().lower()
    alnum_quote = re.sub(r"[^\w\u4e00-\u9fff]+", "", raw_norm_quote)
    if len(alnum_quote) < max(1, min_substantive_chars):
        return False
    quote_nums = _extract_numeric_tokens(quote)
    if quote_nums and len(alnum_quote) < 2:
        if not quote_nums.issubset(_extract_numeric_tokens(utterance_text)):
            return False
    if norm_quote in norm_text:
        return True
    num_safe_quote = _strip_prose_punctuation_preserving_numbers(enc_quote)
    num_safe_text = _strip_prose_punctuation_preserving_numbers(enc_text)
    return bool(num_safe_quote) and (num_safe_quote in num_safe_text)


def _verify_manual_clause_quote(clause: str, utterance_text: str) -> bool:
    clause_nums = _extract_numeric_tokens(clause)
    min_chars = 1 if clause_nums else 2
    if clause_nums and not clause_nums.issubset(_extract_numeric_tokens(utterance_text)):
        return False
    return verify_utterance_quote(clause, utterance_text, min_substantive_chars=min_chars)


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
        self._read_lock = threading.RLock()
        self._mirror_lock = threading.Lock()
        self._mirror_hashes: OrderedDict[str, str] = OrderedDict()
        self._recent_revoked_guards: deque[tuple[str, str, frozenset[str], frozenset[str]]] = deque(maxlen=128)
        if self._db_path != ":memory:":
            Path(self._db_path).expanduser().resolve().parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._read_conn: sqlite3.Connection | None = None
        self._vault_id = ""
        self._init_schema()
        if self._db_path != ":memory:":
            self._read_conn = sqlite3.connect(self._db_path, check_same_thread=False)
            self._read_conn.row_factory = sqlite3.Row
            self._read_conn.execute("PRAGMA query_only=ON")
            self._read_conn.execute("PRAGMA busy_timeout=5000")
        if self._vault_dir is not None:
            self._vault_dir.mkdir(parents=True, exist_ok=True)
            self.sync_markdown_mirror()

    @property
    def vault_id(self) -> str:
        return self._vault_id

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.execute("PRAGMA secure_delete=ON")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta_counters (
                    key TEXT PRIMARY KEY,
                    val INTEGER NOT NULL
                );
                INSERT OR IGNORE INTO meta_counters(key, val) VALUES ('sync_cursor', 0);

                CREATE TABLE IF NOT EXISTS meta_kv (
                    key TEXT PRIMARY KEY,
                    val TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS deleted_sessions (
                    session_id TEXT PRIMARY KEY,
                    deleted_at_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS revoked_utterances (
                    session_id TEXT NOT NULL,
                    utterance_id TEXT NOT NULL,
                    revoked_at_ms INTEGER NOT NULL,
                    PRIMARY KEY (session_id, utterance_id)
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

                CREATE TABLE IF NOT EXISTS speaker_profiles (
                    profile_id TEXT PRIMARY KEY,
                    model_id TEXT NOT NULL,
                    embedding_json TEXT NOT NULL,
                    updated_at_ms INTEGER NOT NULL
                );
                """
            )
            generated_vid = f"vault_{uuid.uuid4().hex[:16]}"
            self._conn.execute(
                "INSERT OR IGNORE INTO meta_kv(key, val) VALUES ('vault_id', ?)",
                (generated_vid,),
            )
            row = self._conn.execute("SELECT val FROM meta_kv WHERE key = 'vault_id'").fetchone()
            self._vault_id = str(row["val"]) if row is not None else generated_vid
            self._conn.commit()

    def save_speaker_profile(
        self,
        *,
        embedding: list[float],
        model_id: str,
        profile_id: str = "owner_default",
        now_ms: int | None = None,
    ) -> None:
        ts = now_ms if now_ms is not None else int(time.time() * 1000)
        clean_emb = [round(float(x), 6) for x in embedding]
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO speaker_profiles(profile_id, model_id, embedding_json, updated_at_ms)
                VALUES (?, ?, ?, ?)
                """,
                (profile_id.strip() or "owner_default", model_id.strip(), json.dumps(clean_emb), ts),
            )
            self._conn.commit()
            self._checkpoint_wal_post_commit_locked()

    def load_speaker_profile(
        self,
        *,
        profile_id: str = "owner_default",
    ) -> tuple[list[float], str] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT model_id, embedding_json FROM speaker_profiles WHERE profile_id = ?",
                (profile_id.strip() or "owner_default",),
            ).fetchone()
        if row is None:
            return None
        try:
            raw_list = json.loads(str(row["embedding_json"]))
            if not isinstance(raw_list, list) or len(raw_list) < 8:
                return None
            emb = [float(x) for x in raw_list]
            return emb, str(row["model_id"])
        except (ValueError, TypeError):
            return None

    def clear_speaker_profile(self, *, profile_id: str = "owner_default") -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM speaker_profiles WHERE profile_id = ?",
                (profile_id.strip() or "owner_default",),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def close(self) -> None:
        with self._read_lock:
            if self._read_conn is not None:
                self._read_conn.close()
                self._read_conn = None
        with self._lock:
            self._conn.close()

    def _next_cursor_locked(self) -> int:
        self._conn.execute("UPDATE meta_counters SET val = val + 1 WHERE key = 'sync_cursor'")
        row = self._conn.execute("SELECT val FROM meta_counters WHERE key = 'sync_cursor'").fetchone()
        return int(row["val"]) if row is not None else 1

    def _optimize_fts_in_tx_locked(self) -> None:
        try:
            self._conn.execute("INSERT INTO memory_items_fts(memory_items_fts) VALUES('optimize')")
        except sqlite3.DatabaseError:
            pass

    def _checkpoint_wal_post_commit_locked(self) -> None:
        """Run PASSIVE WAL checkpoint strictly AFTER commit() so SQLite never fails with active-tx lock (R3-P2)."""
        if self._db_path != ":memory:":
            try:
                self._conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
            except sqlite3.DatabaseError:
                pass

    def _scrub_episode_utterances_locked(
        self,
        *,
        session_ids: set[str],
        utterance_ids: set[str],
        now_ms: int,
    ) -> None:
        clean_sids = {s.strip() for s in session_ids if s and s.strip()}
        clean_uids = {u.strip() for u in utterance_ids if u and u.strip() and u.strip() != "manual_note"}
        if not clean_sids or not clean_uids:
            return
        for sid in clean_sids:
            for uid in clean_uids:
                self._conn.execute(
                    "INSERT OR REPLACE INTO revoked_utterances(session_id, utterance_id, revoked_at_ms) VALUES (?, ?, ?)",
                    (sid, uid, now_ms),
                )
        placeholders = ",".join("?" for _ in clean_sids)
        rows = self._conn.execute(
            f"SELECT episode_id, transcript_json FROM episodes WHERE session_id IN ({placeholders})",
            tuple(clean_sids),
        ).fetchall()
        for erow in rows:
            ep_id = str(erow["episode_id"])
            entries = json.loads(erow["transcript_json"] or "[]")
            kept = [
                e for e in entries if str(e.get("utterance_id") or "") not in clean_uids
            ]
            if not kept:
                self._conn.execute("DELETE FROM episodes WHERE episode_id = ?", (ep_id,))
            elif len(kept) != len(entries):
                self._conn.execute(
                    "UPDATE episodes SET utterance_count = ?, transcript_json = ?, updated_at_ms = ? WHERE episode_id = ?",
                    (len(kept), json.dumps(kept, ensure_ascii=False), now_ms, ep_id),
                )

    def _get_revoked_utterance_ids_locked(self, session_id: str) -> set[str]:
        clean_sid = session_id.strip()
        if not clean_sid:
            return set()
        rows = self._conn.execute(
            "SELECT utterance_id FROM revoked_utterances WHERE session_id = ?",
            (clean_sid,),
        ).fetchall()
        return {str(r["utterance_id"]) for r in rows}

    def filter_non_revoked_utterances(self, session_id: str, utterances: list[Utterance]) -> list[Utterance]:
        clean_sid = session_id.strip()
        if not clean_sid or not utterances:
            return list(utterances)
        with self._lock:
            if self.is_session_deleted(clean_sid):
                return []
            revoked = self._get_revoked_utterance_ids_locked(clean_sid)
        if not revoked:
            return list(utterances)
        return [u for u in utterances if u.utterance_id not in revoked]

    def _record_revoked_guard_locked(
        self,
        *,
        memory_id: str = "",
        source_track: str,
        title: str,
        summary: str,
        tags: list[str],
    ) -> None:
        clean_title = title.replace(_MEDIA_PREFIX.strip(), "").strip()
        full_raw = f"{clean_title} {summary} {' '.join(tags)}".strip()
        topic_tokens = frozenset(_extract_firewall_tokens(full_raw))
        if topic_tokens and full_raw:
            self._recent_revoked_guards.append((memory_id.strip(), source_track, topic_tokens, frozenset([full_raw])))

    def is_session_deleted(self, session_id: str) -> bool:
        clean_sid = session_id.strip()
        if not clean_sid:
            return False
        read_lock = self._read_lock if self._read_conn is not None else self._lock
        conn = self._read_conn if self._read_conn is not None else self._conn
        with read_lock:
            row = conn.execute(
                "SELECT 1 FROM deleted_sessions WHERE session_id = ? LIMIT 1",
                (clean_sid,),
            ).fetchone()
            return row is not None

    def get_memory_revisions(self, memory_ids: list[str]) -> dict[str, tuple[str, int]]:
        clean_ids = [m.strip() for m in memory_ids if m and m.strip()]
        if not clean_ids:
            return {}
        read_lock = self._read_lock if self._read_conn is not None else self._lock
        conn = self._read_conn if self._read_conn is not None else self._conn
        placeholders = ",".join("?" for _ in clean_ids)
        with read_lock:
            rows = conn.execute(
                f"SELECT memory_id, status, cursor_seq FROM memory_items WHERE memory_id IN ({placeholders})",
                tuple(clean_ids),
            ).fetchall()
            return {str(r["memory_id"]): (str(r["status"]), int(r["cursor_seq"])) for r in rows}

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
            revoked = self._get_revoked_utterance_ids_locked(clean_sid)
            kept_utterances = [u for u in utterances if u.utterance_id not in revoked]
            if not kept_utterances:
                return False
            starts = [
                u.capture_start_wall_ms if u.capture_start_wall_ms > 0 else (u.capture_wall_ms or ts_ms)
                for u in kept_utterances
            ]
            ends = [u.capture_wall_ms if u.capture_wall_ms > 0 else ts_ms for u in kept_utterances]
            transcript_payload = [
                {
                    "utterance_id": u.utterance_id,
                    "track": u.track,
                    "speaker": u.speaker,
                    "text": u.text,
                    "wall_ms": u.capture_wall_ms,
                }
                for u in kept_utterances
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
                    len(kept_utterances),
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
        """Sub-millisecond reverse-rowid FTS5 streaming + IDF/field-weighted ranking (<0.5ms even on 5,000+ common-term rows, R3-P2)."""
        t0 = time.perf_counter()
        stripped_query = _QUERY_FILLER_RE.sub(" ", query)
        primary_grams = [g for g in build_cjk_fts_grams(stripped_query) if g not in _QUERY_STOP_GRAMS]
        raw_grams = build_cjk_fts_grams(query)
        merged_tokens = list(
            dict.fromkeys([*primary_grams, *(g for g in raw_grams if g not in _QUERY_STOP_GRAMS)])
        )
        query_tokens = (merged_tokens if merged_tokens else raw_grams)[:10]
        if not query_tokens:
            return [], round((time.perf_counter() - t0) * 1000.0, 3)

        safe_limit = max(1, limit)
        per_token_cap = max(16, min(48, safe_limit * 4))
        read_lock = self._read_lock if self._read_conn is not None else self._lock
        conn = self._read_conn if self._read_conn is not None else self._conn

        def _stream_fts_candidates(expr: str, cap: int) -> list[sqlite3.Row]:
            if category is not None:
                return conn.execute(
                    """
                    SELECT m.*
                    FROM memory_items_fts f
                    JOIN memory_items m ON m.rowid = f.rowid
                    WHERE memory_items_fts MATCH ?
                      AND m.status = 'active'
                      AND m.category = ?
                    ORDER BY f.rowid DESC
                    LIMIT ?
                    """,
                    (expr, category, cap),
                ).fetchall()
            return conn.execute(
                """
                SELECT m.*
                FROM memory_items_fts f
                JOIN memory_items m ON m.rowid = f.rowid
                WHERE memory_items_fts MATCH ?
                  AND m.status = 'active'
                ORDER BY f.rowid DESC
                LIMIT ?
                """,
                (expr, cap),
            ).fetchall()

        candidates_by_id: dict[str, sqlite3.Row] = {}
        tok_df: dict[str, int] = {}

        with read_lock:
            and_pool = primary_grams if len(primary_grams) >= 2 else query_tokens
            if len(and_pool) >= 2:
                and_tokens = sorted(and_pool, key=len, reverse=True)[:4]
                and_expr = " AND ".join(f'"{tok}"' for tok in and_tokens)
                for r in _stream_fts_candidates(and_expr, per_token_cap):
                    candidates_by_id[str(r["memory_id"])] = r

            for tok in query_tokens[:8]:
                rows = _stream_fts_candidates(f'"{tok}"', per_token_cap)
                tok_df[tok] = max(1, len(rows))
                for r in rows:
                    mid = str(r["memory_id"])
                    if mid not in candidates_by_id:
                        candidates_by_id[mid] = r

            scored: list[tuple[float, int, int, sqlite3.Row]] = []
            denom = float(per_token_cap + 2)
            for r in candidates_by_id.values():
                title_l = str(r["title"] or "").lower()
                summary_l = str(r["summary"] or "").lower()
                tags_l = str(r["tags_json"] or "").lower()
                grams_set = set(str(r["grams"] or "").split())
                score = 0.0
                for tok in query_tokens:
                    idf = math.log(1.0 + denom / float(tok_df.get(tok, 1)))
                    matched = False
                    if tok in title_l:
                        score += 3.0 * idf
                        matched = True
                    if tok in tags_l:
                        score += 2.5 * idf
                        matched = True
                    if tok in summary_l:
                        score += 2.0 * idf
                        matched = True
                    if not matched and tok in grams_set:
                        score += 1.0 * idf
                scored.append((score, int(r["updated_at_ms"]), int(r["cursor_seq"]), r))

            scored.sort(key=lambda x: (x[0], x[1], x[2]), reverse=True)
            items = [self._row_to_memory_item(entry[3]) for entry in scored[:safe_limit]]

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
                    "cursor_seq": str(item.cursor_seq),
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
        if self.is_session_deleted(clean_sid):
            return MemoryUpsertOutcome(action="rejected_deleted_session")

        src_utt = episode_utterances.get(clean_utt_id)
        if src_utt is None:
            return MemoryUpsertOutcome(action="rejected_missing_utterance")

        if is_trivial_utterance(src_utt.text) or not verify_utterance_quote(
            clean_quote,
            src_utt.text,
            min_substantive_chars=4,
        ):
            return MemoryUpsertOutcome(action="rejected_invalid_quote")

        # R5-P1-3: Block both direct revoked utterance citations AND content leaked from a concurrently
        # revoked utterance in the same episode snapshot!
        with self._lock:
            revoked_ep_ids = self._get_revoked_utterance_ids_locked(clean_sid)
        if clean_utt_id in revoked_ep_ids:
            return MemoryUpsertOutcome(action="rejected_revoked_utterance")
        revoked_in_snapshot = set(episode_utterances.keys()) & revoked_ep_ids
        if revoked_in_snapshot:
            rev_text = " ".join(episode_utterances[rid].text for rid in revoked_in_snapshot)
            surv_text = " ".join(
                u.text for uid, u in episode_utterances.items() if uid not in revoked_ep_ids
            )
            check_grams = _extract_firewall_tokens(f"{clean_title} {clean_summary} {' '.join(tags or [])}")
            rev_exclusive = (check_grams & _extract_firewall_tokens(rev_text)) - _extract_firewall_tokens(surv_text)
            if rev_exclusive:
                return MemoryUpsertOutcome(action="rejected_revoked_utterance")

        norm_cat = _normalize_category(category)
        is_playback_source = src_utt.track == "playback" or src_utt.speaker == "media"
        has_owner_mic_engagement = any(
            u.track == "mic"
            and u.speaker != "media"
            and not is_trivial_utterance(u.text)
            and len(re.sub(r"[^\w\u4e00-\u9fff]+", "", u.text)) >= 4
            for u in episode_utterances.values()
        )

        clean_tags = [
            _single_line(str(t), 28)
            for t in (tags or [])
            if _single_line(str(t), 28)
        ][:6]

        # P1-1 / R3-P1 / R4-P1: Content-level playback laundering firewall across title, summary, tags, AND numbers!
        combined_mem_text = f"{clean_title} {clean_summary} {' '.join(clean_tags)}"
        all_mic_text = " ".join(
            u.text
            for u in episode_utterances.values()
            if u.track == "mic" and u.speaker != "media" and not is_trivial_utterance(u.text)
        )
        all_pb_text = " ".join(
            u.text
            for u in episode_utterances.values()
            if u.track == "playback" or u.speaker == "media"
        )
        mem_grams = _extract_firewall_tokens(combined_mem_text)
        src_grams = _extract_firewall_tokens(src_utt.text)
        all_mic_grams = _extract_firewall_tokens(all_mic_text)
        all_pb_grams = _extract_firewall_tokens(all_pb_text)
        mem_nums = _extract_numeric_tokens(combined_mem_text)
        mic_nums = _extract_numeric_tokens(all_mic_text)
        pb_nums = _extract_numeric_tokens(all_pb_text)

        if is_playback_source:
            if norm_cat in ("client_project", "preference_fact", "action_todo"):
                return MemoryUpsertOutcome(action="rejected_playback_track_isolation")
            if not has_owner_mic_engagement:
                return MemoryUpsertOutcome(action="rejected_playback_track_isolation")
            norm_cat = "media_insight"
            effective_track: AudioTrack = "playback"
            trust_level: MemoryTrustLevel = "external_unverified"
            if not clean_title.startswith(_MEDIA_PREFIX.strip()):
                clean_title = _single_line(f"{_MEDIA_PREFIX}{clean_title}", 96)
        else:
            if all_pb_grams:
                pb_exclusive_overlap = len((mem_grams & all_pb_grams) - all_mic_grams)
                has_pb_exclusive_tag = any(
                    bool((_extract_firewall_tokens(t) & all_pb_grams) - all_mic_grams)
                    for t in clean_tags
                )
                has_pb_exclusive_num = bool((mem_nums & pb_nums) - mic_nums)
                # R6-P1-5: ANY playback-exclusive token (>=1 bigram or number/tag) spoken on playback and never
                # spoken on mic is strictly isolated from trusted mic project/preference/todo memories!
                if pb_exclusive_overlap >= 1 or has_pb_exclusive_tag or has_pb_exclusive_num:
                    if norm_cat in ("client_project", "preference_fact", "action_todo"):
                        return MemoryUpsertOutcome(action="rejected_playback_track_isolation")
                    norm_cat = "media_insight"
            if norm_cat != "media_insight" and mem_grams and not (mem_grams & src_grams):
                return MemoryUpsertOutcome(action="rejected_invalid_quote")
            effective_track = "playback" if norm_cat == "media_insight" else "mic"
            trust_level = "external_unverified" if norm_cat == "media_insight" else "session_memory"
            if norm_cat == "media_insight" and not clean_title.startswith(_MEDIA_PREFIX.strip()):
                clean_title = _single_line(f"{_MEDIA_PREFIX}{clean_title}", 96)

        return self._persist_validated_memory(
            session_id=clean_sid,
            category=norm_cat,
            title=clean_title,
            summary=clean_summary,
            tags=clean_tags,
            source_track=effective_track,
            source_utterance_id=clean_utt_id,
            source_utterance_ids=[clean_utt_id] if clean_utt_id else [],
            source_quote=clean_quote,
            trust_level=trust_level,
            allow_cross_session_merge=True,
            snapshot_utterances=episode_utterances,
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
        snapshot_utterances: dict[str, Utterance] | None = None,
        now_ms: int | None = None,
    ) -> MemoryItem | None:
        """Persist explicit Owner-tapped '记为知识' card isolated to its session with strict media tagging (P2-1/P2-3)."""
        clean_sid = session_id.strip() or "knowledge_inbox"
        clean_title = _single_line(title, 96)
        raw_summary = summary.strip()
        clean_key_points = [_single_line(pt, 160) for pt in key_points[:5] if _single_line(pt, 160)]
        full_summary = raw_summary
        if clean_key_points:
            joined_pts = "；".join(clean_key_points)
            if joined_pts:
                full_summary = f"{full_summary}（要点：{joined_pts}）" if full_summary else joined_pts
        clean_summary = _single_line(full_summary, 640)
        if not clean_title or not clean_summary:
            return None

        non_empty_utts = [u for u in recent_utterances if u.text.strip()]
        substantive_mic_utts = [
            u
            for u in non_empty_utts
            if u.track == "mic" and u.speaker != "media" and not is_trivial_utterance(u.text)
        ]
        pb_utts = [u for u in non_empty_utts if u.track == "playback" or u.speaker == "media"]

        clean_tags = [_single_line(t, 28) for t in tags if _single_line(t, 28)][:6]
        clean_excerpt = _single_line(source_excerpt, 220)

        # P2-1 / R4-P1 / R8-P1-9: Inspect ALL 5 key_points & full untruncated summary/tags/units in playback classification!
        combined_note_text = (
            f"{clean_title} {raw_summary} {' '.join(clean_key_points)} {clean_excerpt} {' '.join(clean_tags)}"
        )
        mic_text = " ".join(u.text for u in substantive_mic_utts)
        pb_text = " ".join(u.text for u in pb_utts)
        note_grams = _extract_firewall_tokens(combined_note_text)
        mic_grams = _extract_firewall_tokens(mic_text)
        pb_grams = _extract_firewall_tokens(pb_text)
        note_nums = _extract_numeric_tokens(combined_note_text)
        mic_nums = _extract_numeric_tokens(mic_text)
        pb_nums = _extract_numeric_tokens(pb_text)
        pb_exclusive = len((note_grams & pb_grams) - mic_grams)
        has_pb_exclusive_tag = any(
            bool((_extract_firewall_tokens(t) & pb_grams) - mic_grams)
            for t in clean_tags
        )
        has_pb_exclusive_num = bool((note_nums & pb_nums) - mic_nums)
        pb_dominated = bool(pb_utts) and (
            not substantive_mic_utts
            or pb_exclusive >= 1
            or has_pb_exclusive_tag
            or has_pb_exclusive_num
        )

        effective_track: AudioTrack = "playback" if pb_dominated else "mic"
        category: MemoryCategory = "media_insight" if pb_dominated else "knowledge_insight"
        trust_level: MemoryTrustLevel = "external_unverified" if pb_dominated else "session_memory"
        if pb_dominated and not clean_title.startswith(_MEDIA_PREFIX.strip()):
            clean_title = _single_line(f"{_MEDIA_PREFIX}{clean_title}", 96)

        # R7-P1-9 / R7-P1-10 / R8-P1-8: Split ALL clauses (including short numeric clauses like '9%'), attribute every
        # matching utterance across all tracks, and NEVER keep unverified clauses in source_quote!
        track_pool = pb_utts if pb_dominated else (substantive_mic_utts or non_empty_utts)
        utt_by_id = {u.utterance_id: u for u in non_empty_utts if u.utterance_id}
        matched_utt_ids: list[str] = []
        verified_clauses: list[str] = []
        full_excerpt_verified = False
        if clean_excerpt and non_empty_utts:
            all_raw_clauses = [
                seg.strip()
                for seg in _EXCERPT_CLAUSE_SPLIT_RE.split(clean_excerpt)
                if seg.strip()
            ]
            for u in non_empty_utts:
                if _verify_manual_clause_quote(clean_excerpt, u.text):
                    full_excerpt_verified = True
                    if u.utterance_id not in matched_utt_ids:
                        matched_utt_ids.append(u.utterance_id)
                elif _verify_manual_clause_quote(u.text, clean_excerpt):
                    if u.utterance_id not in matched_utt_ids:
                        matched_utt_ids.append(u.utterance_id)
                for seg in all_raw_clauses:
                    if _verify_manual_clause_quote(seg, u.text):
                        if u.utterance_id not in matched_utt_ids:
                            matched_utt_ids.append(u.utterance_id)
                        if seg not in verified_clauses:
                            verified_clauses.append(seg)
                    elif _verify_manual_clause_quote(u.text, seg):
                        if u.utterance_id not in matched_utt_ids:
                            matched_utt_ids.append(u.utterance_id)
                        u_single = _single_line(u.text, 220)
                        if u_single and u_single not in verified_clauses:
                            verified_clauses.append(u_single)
            all_clauses_verified = bool(all_raw_clauses) and all(
                any(_verify_manual_clause_quote(seg, u.text) for u in non_empty_utts)
                for seg in all_raw_clauses
            )
        else:
            all_clauses_verified = False
        if not matched_utt_ids and track_pool:
            best_score = 0
            best_id: str | None = None
            target_grams = _extract_firewall_tokens(f"{clean_excerpt} {clean_summary}")
            for u in reversed(track_pool):
                overlap = len(target_grams & _extract_firewall_tokens(u.text))
                if overlap > best_score:
                    best_score = overlap
                    best_id = u.utterance_id
            if best_id is not None:
                matched_utt_ids.append(best_id)
        if not matched_utt_ids:
            fallback_id = (
                (pb_utts[-1].utterance_id if pb_dominated and pb_utts else None)
                or (substantive_mic_utts[-1].utterance_id if substantive_mic_utts else None)
                or (non_empty_utts[-1].utterance_id if non_empty_utts else "manual_note")
            )
            matched_utt_ids = [fallback_id]

        if full_excerpt_verified or all_clauses_verified:
            grounded_quote = clean_excerpt
        elif verified_clauses:
            grounded_quote = _single_line("；".join(verified_clauses), 220)
        else:
            primary_utt = utt_by_id.get(matched_utt_ids[-1])
            grounded_quote = _single_line(primary_utt.text, 220) if primary_utt is not None else ""

        # P2-3: Manual knowledge cards only deduplicate within the SAME session_id so per-session
        # undo/delete on Android never revokes or orphans another session's memory!
        full_snapshot = dict(snapshot_utterances or {})
        for u in recent_utterances:
            if u.utterance_id and u.utterance_id not in full_snapshot:
                full_snapshot[u.utterance_id] = u
        outcome = self._persist_validated_memory(
            session_id=clean_sid,
            category=category,
            title=clean_title,
            summary=clean_summary,
            tags=clean_tags,
            source_track=effective_track,
            source_utterance_id=matched_utt_ids[-1],
            source_utterance_ids=matched_utt_ids,
            source_quote=grounded_quote,
            trust_level=trust_level,
            allow_cross_session_merge=False,
            snapshot_utterances=full_snapshot,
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
        source_utterance_ids: list[str] | None = None,
        source_quote: str,
        trust_level: MemoryTrustLevel,
        allow_cross_session_merge: bool,
        snapshot_utterances: dict[str, Utterance] | None = None,
        now_ms: int | None,
    ) -> MemoryUpsertOutcome:
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        needs_mirror = False
        result_outcome: MemoryUpsertOutcome
        effective_utt_ids = list(
            dict.fromkeys(
                u.strip()
                for u in (source_utterance_ids if source_utterance_ids is not None else [source_utterance_id])
                if u and u.strip()
            )
        )

        with self._lock:
            if self.is_session_deleted(session_id):
                return MemoryUpsertOutcome(action="rejected_deleted_session")
            revoked_utts = self._get_revoked_utterance_ids_locked(session_id)
            if any(uid != "manual_note" and uid in revoked_utts for uid in effective_utt_ids):
                return MemoryUpsertOutcome(action="rejected_revoked_utterance")
            # R6-P1-3 / R6-P1-4: Atomically re-check snapshot revocation INSIDE self._lock right before write!
            if snapshot_utterances:
                revoked_in_snap = set(snapshot_utterances.keys()) & revoked_utts
                if revoked_in_snap:
                    rev_text = " ".join(snapshot_utterances[rid].text for rid in revoked_in_snap)
                    surv_text = " ".join(
                        u.text for uid, u in snapshot_utterances.items() if uid not in revoked_utts
                    )
                    check_grams = _extract_firewall_tokens(f"{title} {summary} {source_quote} {' '.join(tags)}")
                    if (check_grams & _extract_firewall_tokens(rev_text)) - _extract_firewall_tokens(surv_text):
                        return MemoryUpsertOutcome(action="rejected_revoked_utterance")

            if allow_cross_session_merge:
                topic_candidates, _dt = self.search(f"{title} {summary}", limit=8)
                if snapshot_utterances:
                    surv_mic_text = " ".join(
                        u.text
                        for uid, u in snapshot_utterances.items()
                        if uid not in revoked_utts and u.track == "mic" and u.speaker != "media"
                    )
                    norm_surv_mic = _collapse_unary_spaced_signs(
                        unicodedata.normalize("NFKC", surv_mic_text)
                    ).lower()
                    raw_surv_mic = unicodedata.normalize("NFKC", surv_mic_text)
                    ep_mic_tokens = _extract_firewall_tokens(surv_mic_text)
                    mem_all_tokens = _extract_firewall_tokens(f"{title} {summary} {' '.join(tags)}")

                    def _is_condensation_bridge_in_mic(tok: str) -> bool:
                        if len(tok) != 2 or not ("\u4e00" <= tok[0] <= "\u9fff" and "\u4e00" <= tok[1] <= "\u9fff"):
                            return False
                        first_pos = norm_surv_mic.find(tok[0])
                        return first_pos != -1 and norm_surv_mic.find(tok[1], first_pos + 1) != -1

                    def _foreign_exclusive_from_text(
                        foreign_raw: str,
                        *,
                        allow_condensation_bridges: bool = False,
                    ) -> set[str]:
                        stripped_generic = _strip_unspoken_generic_words(foreign_raw, norm_surv_mic)
                        raw_tokens = _extract_firewall_tokens(stripped_generic)
                        out: set[str] = set()
                        for tok in (raw_tokens - ep_mic_tokens) - _GENERIC_PARAPHRASE_TOKENS:
                            if _SIGNED_NUMERIC_RE.fullmatch(tok) is not None:
                                out.add(tok)
                            elif any(ch.isupper() for ch in tok):
                                # Case-sensitive unit token (e.g. '100MB/s' vs '100Mb/s')
                                if tok not in ep_mic_tokens:
                                    out.add(tok)
                            elif tok not in norm_surv_mic and tok not in raw_surv_mic:
                                if allow_condensation_bridges and _is_condensation_bridge_in_mic(tok):
                                    continue
                                out.add(tok)
                        return out

                    # R7-P1-7 / R8-P1-5: Block historical playback memories (via uncapped FTS5 match + recent rows +
                    # in-RAM revoked guards) from ever being promoted into trusted microphone memories!
                    if source_track == "mic":
                        pb_candidate_rows: list[sqlite3.Row] = list(
                            self._conn.execute(
                                """
                                SELECT title, summary, tags_json
                                FROM memory_items
                                WHERE source_track = 'playback'
                                ORDER BY updated_at_ms DESC, cursor_seq DESC
                                LIMIT 64
                                """
                            ).fetchall()
                        )
                        fts_grams = build_cjk_fts_grams(f"{title} {summary} {' '.join(tags)}")[:24]
                        if fts_grams:
                            or_expr = " OR ".join(f'"{g}"' for g in fts_grams)
                            pb_fts_rows = self._conn.execute(
                                """
                                SELECT m.title, m.summary, m.tags_json
                                FROM memory_items_fts f
                                JOIN memory_items m ON m.rowid = f.rowid
                                WHERE memory_items_fts MATCH ?
                                  AND m.source_track = 'playback'
                                  AND m.status = 'active'
                                LIMIT 64
                                """,
                                (or_expr,),
                            ).fetchall()
                            pb_candidate_rows.extend(pb_fts_rows)
                        for pb_r in pb_candidate_rows:
                            pb_clean_title = str(pb_r["title"] or "").replace(_MEDIA_PREFIX.strip(), "").strip()
                            pb_tags = json.loads(pb_r["tags_json"] or "[]")
                            pb_raw = f"{pb_clean_title} {pb_r['summary'] or ''} {' '.join(str(t) for t in pb_tags)}"
                            pb_tokens = _extract_firewall_tokens(pb_raw)
                            if pb_tokens & (ep_mic_tokens | mem_all_tokens):
                                pb_untrusted = _foreign_exclusive_from_text(pb_raw)
                                if mem_all_tokens & pb_untrusted:
                                    if category in ("client_project", "preference_fact", "action_todo"):
                                        return MemoryUpsertOutcome(action="rejected_playback_track_isolation")
                                    category = "media_insight"
                                    source_track = "playback"
                                    trust_level = "external_unverified"
                                    if not title.startswith(_MEDIA_PREFIX.strip()):
                                        title = _single_line(f"{_MEDIA_PREFIX}{title}", 96)
                                    break
                        if source_track == "mic":
                            for _g_mid, g_track, g_topic, g_raw_set in self._recent_revoked_guards:
                                if g_track == "playback" and (g_topic & (ep_mic_tokens | mem_all_tokens)):
                                    g_raw = next(iter(g_raw_set), "")
                                    pb_untrusted = _foreign_exclusive_from_text(g_raw)
                                    if mem_all_tokens & pb_untrusted:
                                        if category in ("client_project", "preference_fact", "action_todo"):
                                            return MemoryUpsertOutcome(action="rejected_playback_track_isolation")
                                        category = "media_insight"
                                        source_track = "playback"
                                        trust_level = "external_unverified"
                                        if not title.startswith(_MEDIA_PREFIX.strip()):
                                            title = _single_line(f"{_MEDIA_PREFIX}{title}", 96)
                                        break

                    # R7-P1-8 / R8-P1-4: Prevent mid-flight-revoked historical memories OR other sessions' ungrounded
                    # title/summary/tag facts from being copied into THIS session's own contribution (including title)!
                    for _g_mid, _g_track, g_topic, g_raw_set in self._recent_revoked_guards:
                        if g_topic & (ep_mic_tokens | mem_all_tokens):
                            g_raw = next(iter(g_raw_set), "")
                            rev_exclusive = _foreign_exclusive_from_text(g_raw)
                            if mem_all_tokens & rev_exclusive:
                                return MemoryUpsertOutcome(action="rejected_revoked_utterance")

                    for t_cand in topic_candidates:
                        if any(s != session_id for s in t_cand.contributing_session_ids):
                            c_row = self._conn.execute(
                                "SELECT title, contributions_json FROM memory_items WHERE memory_id = ?",
                                (t_cand.memory_id,),
                            ).fetchone()
                            if c_row is not None:
                                for foreign_c in json.loads(c_row["contributions_json"] or "[]"):
                                    if str(foreign_c.get("session_id") or "") == session_id:
                                        continue
                                    f_title = str(foreign_c.get("title") or c_row["title"] or "")
                                    f_sum = str(foreign_c.get("summary") or "")
                                    f_tags = [str(t) for t in (foreign_c.get("tags") or [])]
                                    foreign_exclusive = _foreign_exclusive_from_text(
                                        f"{f_title} {f_sum} {' '.join(f_tags)}",
                                        allow_condensation_bridges=True,
                                    )
                                    if mem_all_tokens & foreign_exclusive:
                                        return MemoryUpsertOutcome(action="rejected_invalid_quote")

                candidates = [c for c in topic_candidates if c.category == category][:6]
            else:
                # R4-P2-4: Query same-session rows directly so >6 other sessions with identical notes never hide same-session dedup!
                same_sess_rows = self._conn.execute(
                    """
                    SELECT * FROM memory_items
                    WHERE session_id = ? AND status = 'active' AND category = ?
                    ORDER BY updated_at_ms DESC, cursor_seq DESC
                    LIMIT 32
                    """,
                    (session_id, category),
                ).fetchall()
                candidates = [self._row_to_memory_item(r) for r in same_sess_rows]
            new_gram_set = set(build_cjk_fts_grams(f"{title} {summary}"))
            norm_new_title = _strip_prose_punctuation_preserving_numbers(title)
            norm_new_summary = _strip_prose_punctuation_preserving_numbers(summary)

            matched_outcome: MemoryUpsertOutcome | None = None
            for cand in candidates:
                if cand.source_track != source_track or cand.status != "active":
                    continue
                if not allow_cross_session_merge and cand.contributing_session_ids != [session_id]:
                    continue
                cand_gram_set = set(build_cjk_fts_grams(f"{cand.title} {cand.summary}"))
                jaccard = len(new_gram_set & cand_gram_set) / max(1, len(new_gram_set | cand_gram_set))
                norm_cand_title = _strip_prose_punctuation_preserving_numbers(cand.title)
                norm_cand_summary = _strip_prose_punctuation_preserving_numbers(cand.summary)

                is_duplicate_text = bool(norm_new_summary) and (
                    norm_new_summary in norm_cand_summary or jaccard >= 0.84
                )
                is_same_topic = (norm_new_title and norm_new_title == norm_cand_title) or jaccard >= 0.35

                if is_duplicate_text or is_same_topic:
                    row = self._conn.execute(
                        "SELECT rowid, * FROM memory_items WHERE memory_id = ?",
                        (cand.memory_id,),
                    ).fetchone()
                    if row is None:
                        break
                    rowid = int(row["rowid"])
                    contribs = list(json.loads(row["contributions_json"] or "[]"))

                    # P1-2 / R3-P2 / R7-P2-2 / R8-P2-2: Only return zero-write noop_duplicate when THIS session's
                    # LATEST contribution AND the currently published summary cover the new summary, signed numbers, AND exact units!
                    new_sum_grams = set(build_cjk_fts_grams(summary))
                    new_numbers = _extract_numeric_tokens(summary)
                    cand_numbers = _extract_numeric_tokens(cand.summary)
                    new_units = _extract_case_sensitive_units(summary)
                    cand_units = _extract_case_sensitive_units(cand.summary)
                    latest_own = next(
                        (
                            prev_c
                            for prev_c in reversed(contribs)
                            if str(prev_c.get("session_id") or "") == session_id
                        ),
                        None,
                    )
                    is_own_dup = False
                    if (
                        latest_own is not None
                        and new_numbers.issubset(cand_numbers)
                        and new_units.issubset(cand_units)
                    ):
                        prev_s = str(latest_own.get("summary") or "")
                        norm_prev_s = _strip_prose_punctuation_preserving_numbers(prev_s)
                        prev_numbers = _extract_numeric_tokens(prev_s)
                        prev_units = _extract_case_sensitive_units(prev_s)
                        if new_numbers.issubset(prev_numbers) and new_units.issubset(prev_units):
                            if norm_new_summary and norm_new_summary in norm_prev_s:
                                is_own_dup = True
                            else:
                                prev_sum_grams = set(build_cjk_fts_grams(prev_s))
                                if new_sum_grams and prev_sum_grams:
                                    sum_jaccard = len(new_sum_grams & prev_sum_grams) / max(
                                        1, len(new_sum_grams | prev_sum_grams)
                                    )
                                    if sum_jaccard >= 0.90:
                                        is_own_dup = True
                    if is_own_dup:
                        # R5-P1-4: Even when text is a duplicate, record any newly quoted utterance IDs so
                        # revoking the deduplicated item scrubs ALL quoted utterances!
                        existing_row_utts = list(json.loads(row["source_utterance_ids_json"] or "[]"))
                        new_extra_utts = [
                            uid
                            for uid in effective_utt_ids
                            if uid != "manual_note" and uid not in existing_row_utts
                        ]
                        if new_extra_utts:
                            for prev_c in reversed(contribs):
                                if str(prev_c.get("session_id") or "") == session_id:
                                    prev_c["source_utterance_ids"] = list(
                                        dict.fromkeys(
                                            [
                                                *self._extract_contrib_utterance_ids(prev_c),
                                                *new_extra_utts,
                                            ]
                                        )
                                    )
                                    break
                            merged_utts = list(dict.fromkeys([*existing_row_utts, *new_extra_utts]))
                            self._conn.execute(
                                """
                                UPDATE memory_items
                                SET contributions_json = ?,
                                    source_utterance_ids_json = ?
                                WHERE memory_id = ?
                                """,
                                (
                                    json.dumps(contribs, ensure_ascii=False),
                                    json.dumps(merged_utts, ensure_ascii=False),
                                    cand.memory_id,
                                ),
                            )
                            self._conn.commit()
                            cand = cand.model_copy(update={"source_utterance_ids": merged_utts})
                        matched_outcome = MemoryUpsertOutcome(action="noop_duplicate", item=cand)
                        break

                    contribs.append(
                        {
                            "session_id": session_id,
                            "title": title,
                            "summary": summary,
                            "tags": tags,
                            "source_utterance_id": source_utterance_id,
                            "source_utterance_ids": list(effective_utt_ids),
                            "source_quote": source_quote,
                            "ts_ms": ts_ms,
                        }
                    )
                    contribs = self._compact_contributions_preserving_sessions(contribs)
                    monotonic_updated_ms = max(int(row["updated_at_ms"]), ts_ms)
                    item = self._rebuild_and_update_memory_from_contributions_locked(
                        rowid=rowid,
                        memory_id=cand.memory_id,
                        category=category,
                        source_track=source_track,
                        trust_level=trust_level,
                        created_at_ms=int(row["created_at_ms"]),
                        updated_at_ms=monotonic_updated_ms,
                        contributions=contribs,
                        trigger_session_id=session_id,
                    )
                    self._conn.commit()
                    needs_mirror = True
                    matched_outcome = MemoryUpsertOutcome(action="merged", item=item)
                    break

            if matched_outcome is not None:
                result_outcome = matched_outcome
            else:
                memory_id = f"mem_{uuid.uuid4().hex[:12]}"
                cursor_seq = self._next_cursor_locked()
                contributions = [
                    {
                        "session_id": session_id,
                        "title": title,
                        "summary": summary,
                        "tags": tags,
                        "source_utterance_id": source_utterance_id,
                        "source_utterance_ids": list(effective_utt_ids),
                        "source_quote": source_quote,
                        "ts_ms": ts_ms,
                    }
                ]
                grams_str = " ".join(build_cjk_fts_grams(f"{title} {summary} {' '.join(tags)}"))
                utt_ids = list(effective_utt_ids)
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
                needs_mirror = True
                result_outcome = MemoryUpsertOutcome(
                    action="inserted",
                    item=MemoryItem(
                        memory_id=memory_id,
                        vault_id=self._vault_id,
                        cursor_seq=cursor_seq,
                        session_id=session_id,
                        trigger_session_id=session_id,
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
                    ),
                )

        if needs_mirror:
            self.sync_markdown_mirror()
        return result_outcome

    @staticmethod
    def _extract_contrib_utterance_ids(contrib: dict[str, Any]) -> list[str]:
        ids: list[str] = []
        for raw_u in contrib.get("source_utterance_ids") or []:
            cu = str(raw_u or "").strip()
            if cu and cu not in ids:
                ids.append(cu)
        single = str(contrib.get("source_utterance_id") or "").strip()
        if single and single not in ids:
            ids.append(single)
        return ids

    @staticmethod
    def _compact_contributions_preserving_sessions(
        contributions: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """Consolidate repeated updates from the same session in latest-update chronological order while preserving creator metadata & newest facts (R2-P3 / R3-P1 / R4-P2)."""
        if len(contributions) <= _MAX_CONTRIBUTIONS_PER_MEMORY:
            return contributions
        # R2-P2-04: Preserve original _first_idx creator metadata, then compact in chronological ts_ms order
        # so older historical backfill contributions never overwrite newer quotes/facts during compaction!
        indexed = [
            (orig_idx, int(c.get("_first_idx", orig_idx)), c)
            for orig_idx, c in enumerate(contributions)
        ]
        indexed.sort(key=lambda item: (int(item[2].get("ts_ms") or 0), item[0]))
        by_sid: dict[str, dict[str, Any]] = {}
        parts_by_sid: dict[str, list[str]] = {}
        order: list[str] = []
        for _orig_idx, first_idx, c in indexed:
            sid = str(c.get("session_id") or "")
            new_sum = _single_line(str(c.get("summary") or ""), 360)
            if sid not in by_sid:
                order.append(sid)
                copied = dict(c)
                copied["_first_idx"] = first_idx
                copied["source_utterance_ids"] = MemoryVault._extract_contrib_utterance_ids(c)
                by_sid[sid] = copied
                existing_parts = [p.strip() for p in new_sum.split("；") if p.strip()]
                parts_by_sid[sid] = existing_parts
            else:
                order.remove(sid)
                order.append(sid)
                prev = by_sid[sid]
                prev["_first_idx"] = min(int(prev.get("_first_idx", first_idx)), first_idx)
                prev_parts = parts_by_sid[sid]
                for part in [p.strip() for p in new_sum.split("；") if p.strip()]:
                    part_skel = _sign_neutral_skeleton(part)
                    prev_parts[:] = [
                        ep
                        for ep in prev_parts
                        if ep != part and (not part_skel or _sign_neutral_skeleton(ep) != part_skel)
                    ]
                    if not any(part in existing for existing in prev_parts):
                        prev_parts.append(part)
                # Tail-budget parts so the newest facts are NEVER truncated off by prefix slicing!
                chosen_parts: list[str] = []
                budget = 0
                for part in reversed(prev_parts):
                    extra = len(part) + (1 if chosen_parts else 0)
                    if chosen_parts and (budget + extra) > 360:
                        continue
                    chosen_parts.append(part)
                    budget += extra
                prev["summary"] = _single_line("；".join(reversed(chosen_parts)), 360)
                merged_tags = list(
                    dict.fromkeys([*(prev.get("tags") or []), *(c.get("tags") or [])])
                )[:8]
                prev["tags"] = merged_tags
                prev["source_utterance_ids"] = list(
                    dict.fromkeys(
                        [
                            *MemoryVault._extract_contrib_utterance_ids(prev),
                            *MemoryVault._extract_contrib_utterance_ids(c),
                        ]
                    )
                )
                if c.get("source_utterance_id"):
                    prev["source_utterance_id"] = c["source_utterance_id"]
                if c.get("source_quote"):
                    prev["source_quote"] = c["source_quote"]
                prev["ts_ms"] = c.get("ts_ms", prev.get("ts_ms", 0))
        consolidated = [by_sid[s] for s in order]
        return consolidated[-max(_MAX_CONTRIBUTIONS_PER_MEMORY, len(consolidated)):]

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
        trigger_session_id: str = "",
    ) -> MemoryItem:
        bounded = self._compact_contributions_preserving_sessions(contributions)
        creator = min(
            enumerate(bounded),
            key=lambda pair: int(pair[1].get("_first_idx", pair[0])),
        )[1]
        primary_sid = str(creator["session_id"])
        ordered_by_first = sorted(
            enumerate(bounded),
            key=lambda pair: int(pair[1].get("_first_idx", pair[0])),
        )
        session_ids = list(
            dict.fromkeys(str(c["session_id"]) for _i, c in ordered_by_first if c.get("session_id"))
        )
        primary_title = _single_line(str(creator.get("title") or "第二大脑记忆"), 96)

        # R1-P2-13: Order contributions by capture/upsert timestamp (with insertion index tiebreaker)
        # so delayed historical backfill merges never overwrite newer facts or newer quotes!
        chronological_bounded = [
            c
            for _idx, c in sorted(
                enumerate(bounded),
                key=lambda pair: (int(pair[1].get("ts_ms") or 0), pair[0]),
            )
        ]

        # P3-4 / R4-P2-1 / R7-P2-2: Build summary preserving latest distinct contributions and replacing older sign variants!
        distinct_recent: list[str] = []
        seen_norm: list[str] = []
        for c in reversed(chronological_bounded):
            s = _single_line(str(c.get("summary") or ""), 360)
            norm_s = _sign_neutral_skeleton(s)
            if s and norm_s and not any(norm_s in prev for prev in seen_norm):
                distinct_recent.append(s)
                seen_norm.append(norm_s)
        distinct_chronological = list(reversed(distinct_recent))
        chosen: list[str] = []
        char_budget = 0
        for s in reversed(distinct_chronological):
            extra = len(s) + (1 if chosen else 0)
            if chosen and (char_budget + extra) > 480:
                continue
            chosen.append(s)
            char_budget += extra
        merged_summary = _single_line("；".join(reversed(chosen)), 480)

        merged_tags: list[str] = []
        for c in reversed(chronological_bounded):
            for t in c.get("tags") or []:
                ct = _single_line(str(t), 28)
                if ct and ct not in merged_tags:
                    merged_tags.append(ct)
        merged_tags = list(reversed(merged_tags[:8]))

        latest_quote = ""
        latest_quote_utt_id = ""
        for c in reversed(chronological_bounded):
            q = _single_line(str(c.get("source_quote") or ""), 220)
            if q:
                latest_quote = q
                latest_quote_utt_id = str(c.get("source_utterance_id") or "").strip()
                break

        all_utts: list[str] = []
        for c in bounded:
            for uid in self._extract_contrib_utterance_ids(c):
                if uid not in all_utts:
                    all_utts.append(uid)
        if latest_quote_utt_id:
            all_utts = [u for u in all_utts if u != latest_quote_utt_id] + [latest_quote_utt_id]
        utt_ids = all_utts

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
                json.dumps(bounded, ensure_ascii=False),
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
            vault_id=self._vault_id,
            cursor_seq=cursor_seq,
            session_id=primary_sid,
            trigger_session_id=trigger_session_id or primary_sid,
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

    def revoke_memory(
        self,
        memory_id: str,
        *,
        session_id: str | None = None,
        now_ms: int | None = None,
    ) -> MemoryItem | None:
        """Undo/revoke a memory: when `session_id` is supplied, strips ONLY that session's contribution (R2-P1 / R3-P1)."""
        clean_id = memory_id.strip()
        if not clean_id:
            return None
        if session_id is not None and not session_id.strip():
            return None
        clean_scope_sid = session_id.strip() if session_id is not None else ""
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        needs_mirror = False
        result: MemoryItem | None = None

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
            all_contribs = list(json.loads(row["contributions_json"] or "[]"))

            if clean_scope_sid:
                removed_contribs = [
                    c for c in all_contribs if str(c.get("session_id") or "") == clean_scope_sid
                ]
                remaining_contribs = [
                    c for c in all_contribs if str(c.get("session_id") or "") != clean_scope_sid
                ]
                if not removed_contribs and str(row["session_id"] or "") != clean_scope_sid:
                    return self._row_to_memory_item(row)
                row_track = "playback" if row["source_track"] == "playback" else "mic"
                for rc in removed_contribs:
                    self._record_revoked_guard_locked(
                        memory_id=clean_id,
                        source_track=row_track,
                        title=str(rc.get("title") or row["title"] or ""),
                        summary=str(rc.get("summary") or ""),
                        tags=[str(t) for t in (rc.get("tags") or [])],
                    )
                if not removed_contribs:
                    self._record_revoked_guard_locked(
                        memory_id=clean_id,
                        source_track=row_track,
                        title=str(row["title"] or ""),
                        summary=str(row["summary"] or ""),
                        tags=[str(t) for t in json.loads(row["tags_json"] or "[]")],
                    )
                removed_utts = {
                    uid
                    for c in removed_contribs
                    for uid in self._extract_contrib_utterance_ids(c)
                }
                if not removed_contribs:
                    removed_utts |= {
                        str(u).strip()
                        for u in json.loads(row["source_utterance_ids_json"] or "[]")
                        if str(u).strip()
                    }
                self._scrub_episode_utterances_locked(
                    session_ids={clean_scope_sid},
                    utterance_ids=removed_utts,
                    now_ms=ts_ms,
                )
                if remaining_contribs:
                    result = self._rebuild_and_update_memory_from_contributions_locked(
                        rowid=rowid,
                        memory_id=clean_id,
                        category=_normalize_category(str(row["category"])),
                        source_track="playback" if row["source_track"] == "playback" else "mic",
                        trust_level=(
                            "external_unverified"
                            if row["trust_level"] == "external_unverified"
                            else "session_memory"
                        ),
                        created_at_ms=int(row["created_at_ms"]),
                        updated_at_ms=ts_ms,
                        contributions=remaining_contribs,
                    )
                    self._optimize_fts_in_tx_locked()
                    self._conn.commit()
                    self._checkpoint_wal_post_commit_locked()
                    needs_mirror = True
                else:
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
                        (cursor_seq, ts_ms, clean_id),
                    )
                    self._optimize_fts_in_tx_locked()
                    self._conn.commit()
                    self._checkpoint_wal_post_commit_locked()
                    needs_mirror = True
                    updated = self._conn.execute(
                        "SELECT * FROM memory_items WHERE memory_id = ?",
                        (clean_id,),
                    ).fetchone()
                    result = self._row_to_memory_item(updated) if updated is not None else None
            else:
                sids = set(json.loads(row["contributing_sessions_json"] or "[]"))
                if row["session_id"]:
                    sids.add(str(row["session_id"]))
                for c in all_contribs:
                    csid = str(c.get("session_id") or "").strip()
                    if csid:
                        sids.add(csid)
                utt_ids = {
                    str(u).strip()
                    for u in json.loads(row["source_utterance_ids_json"] or "[]")
                    if str(u).strip()
                }
                for c in all_contribs:
                    for uid in self._extract_contrib_utterance_ids(c):
                        utt_ids.add(uid)
                self._scrub_episode_utterances_locked(session_ids=sids, utterance_ids=utt_ids, now_ms=ts_ms)
                row_track = "playback" if row["source_track"] == "playback" else "mic"
                self._record_revoked_guard_locked(
                    memory_id=clean_id,
                    source_track=row_track,
                    title=str(row["title"] or ""),
                    summary=str(row["summary"] or ""),
                    tags=[str(t) for t in json.loads(row["tags_json"] or "[]")],
                )
                for rc in all_contribs:
                    self._record_revoked_guard_locked(
                        memory_id=clean_id,
                        source_track=row_track,
                        title=str(rc.get("title") or row["title"] or ""),
                        summary=str(rc.get("summary") or ""),
                        tags=[str(t) for t in (rc.get("tags") or [])],
                    )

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
                    (cursor_seq, ts_ms, clean_id),
                )
                self._optimize_fts_in_tx_locked()
                self._conn.commit()
                self._checkpoint_wal_post_commit_locked()
                needs_mirror = True
                updated = self._conn.execute(
                    "SELECT * FROM memory_items WHERE memory_id = ?",
                    (clean_id,),
                ).fetchone()
                result = self._row_to_memory_item(updated) if updated is not None else None

        if needs_mirror:
            self.sync_markdown_mirror()
        return result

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
            # R8-P1-10 / R9-P2-A / R9-P2-B: Reject persistent insight card if any cited historical memory was
            # revoked (or had a revoked contribution overlapping the card), without penalizing unrelated revocations
            # or benign same-topic additive merges!
            if card.source_memory_revisions:
                placeholders = ",".join("?" for _ in card.source_memory_revisions)
                mem_rows = self._conn.execute(
                    f"SELECT memory_id, status, cursor_seq FROM memory_items WHERE memory_id IN ({placeholders})",
                    tuple(card.source_memory_revisions.keys()),
                ).fetchall()
                actual_revs = {
                    str(r["memory_id"]): (str(r["status"]), int(r["cursor_seq"])) for r in mem_rows
                }
                mutated_cited_ids: set[str] = set()
                for mid, expected_seq in card.source_memory_revisions.items():
                    cur_state = actual_revs.get(mid)
                    if cur_state is None or cur_state[0] != "active":
                        return None
                    if cur_state[1] != int(expected_seq):
                        mutated_cited_ids.add(mid)
                if mutated_cited_ids and self._recent_revoked_guards:
                    card_tokens = _extract_firewall_tokens(
                        f"{card.headline} {card.summary} {' '.join(card.key_points)} {card.suggested_action}"
                    )
                    ctx_norm = _collapse_unary_spaced_signs(
                        unicodedata.normalize("NFKC", card.turn_context_text)
                    ).lower()
                    ctx_tokens = _extract_firewall_tokens(card.turn_context_text)
                    for g_mid, _g_track, _g_topic, g_raw_set in self._recent_revoked_guards:
                        if g_mid not in mutated_cited_ids:
                            continue
                        g_raw = next(iter(g_raw_set), "")
                        stripped = _strip_unspoken_generic_words(g_raw, ctx_norm)
                        rev_only = (
                            _extract_firewall_tokens(stripped) - ctx_tokens
                        ) - _GENERIC_PARAPHRASE_TOKENS
                        if card_tokens & rev_only:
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
                vault_id=self._vault_id,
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
                raw_row_contribs = list(json.loads(row["contributions_json"] or "[]"))
                row_track = "playback" if row["source_track"] == "playback" else "mic"
                for rc in raw_row_contribs:
                    if str(rc.get("session_id") or "") == clean_sid:
                        self._record_revoked_guard_locked(
                            memory_id=memory_id,
                            source_track=row_track,
                            title=str(rc.get("title") or row["title"] or ""),
                            summary=str(rc.get("summary") or ""),
                            tags=[str(t) for t in (rc.get("tags") or [])],
                        )
                contribs = [
                    c
                    for c in raw_row_contribs
                    if str(c.get("session_id") or "") != clean_sid
                ]
                if not contribs:
                    self._record_revoked_guard_locked(
                        memory_id=memory_id,
                        source_track=row_track,
                        title=str(row["title"] or ""),
                        summary=str(row["summary"] or ""),
                        tags=[str(t) for t in json.loads(row["tags_json"] or "[]")],
                    )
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

            self._optimize_fts_in_tx_locked()
            self._conn.commit()
            self._checkpoint_wal_post_commit_locked()

        self.sync_markdown_mirror()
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
                vault_id=self._vault_id,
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
            vault_id=self._vault_id,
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
            vault_id=self._vault_id,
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

    def sync_markdown_mirror(self) -> None:
        """Snapshot active memories under DB lock, then perform content-diffed disk writes outside DB lock (P2-4)."""
        if self._vault_dir is None:
            return
        with self._mirror_lock:
            # R2-P1-09: Page through the complete active dataset in bounded batches so DB lock stays brief
            # while NEVER truncating older active memories or deleting valid historical daily Markdown files!
            active_items: list[MemoryItem] = []
            last_rowid = 0
            page_size = 2000
            while True:
                with self._lock:
                    rows = self._conn.execute(
                        """
                        SELECT rowid AS _rid, * FROM memory_items
                        WHERE status = 'active' AND rowid > ?
                        ORDER BY rowid ASC
                        LIMIT ?
                        """,
                        (last_rowid, page_size),
                    ).fetchall()
                if not rows:
                    break
                active_items.extend(self._row_to_memory_item(r) for r in rows)
                last_rowid = int(rows[-1]["_rid"])
                if len(rows) < page_size:
                    break
            active_items.sort(key=lambda m: (m.updated_at_ms, m.cursor_seq), reverse=True)

            daily_dir = self._vault_dir / "daily"
            daily_dir.mkdir(parents=True, exist_ok=True)

            by_date: dict[str, list[MemoryItem]] = {}
            for item in active_items:
                dt = datetime.fromtimestamp(max(0, item.updated_at_ms) / 1000.0, tz=timezone.utc).astimezone()
                date_key = dt.strftime("%Y-%m-%d")
                by_date.setdefault(date_key, []).append(item)

            active_daily_paths: set[Path] = set()
            for date_key, day_items in by_date.items():
                latest_ts = max((m.updated_at_ms for m in day_items), default=0)
                ts_iso = datetime.fromtimestamp(max(0, latest_ts) / 1000.0, tz=timezone.utc).astimezone().isoformat(
                    timespec="seconds"
                )
                content = self._render_markdown_doc(
                    vault_view=f"daily:{date_key}",
                    heading=f"Telecue 第二大脑每日记忆 · {date_key}",
                    updated_iso=ts_iso,
                    items=day_items,
                )
                written = self._write_if_changed(
                    daily_dir / f"{date_key}.md",
                    content,
                    expected_view=f"daily:{date_key}",
                )
                if written is not None:
                    active_daily_paths.add(written)

            # R4-P1-1: Unlink stale Telecue-managed daily files including `telecue_YYYY-MM-DD.md` fallbacks!
            for existing_md in daily_dir.glob("*.md"):
                raw_stem = existing_md.stem
                date_stem = raw_stem[len("telecue_"):] if raw_stem.startswith("telecue_") else raw_stem
                if (
                    existing_md not in active_daily_paths
                    and _DAILY_FILENAME_RE.match(date_stem)
                    and self._is_telecue_managed_markdown(existing_md, expected_view_prefix="daily:")
                ):
                    self._mirror_hashes.pop(str(existing_md), None)
                    try:
                        existing_md.unlink()
                    except OSError:
                        pass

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
                latest_ts = max((m.updated_at_ms for m in subset), default=0)
                ts_iso = datetime.fromtimestamp(max(0, latest_ts) / 1000.0, tz=timezone.utc).astimezone().isoformat(
                    timespec="seconds"
                )
                view_name = filename[:-3]
                content = self._render_markdown_doc(
                    vault_view=view_name,
                    heading=f"Telecue 第二大脑 · {heading}",
                    updated_iso=ts_iso,
                    items=subset,
                )
                primary_thematic = self._vault_dir / filename
                written_thematic = self._write_if_changed(primary_thematic, content, expected_view=view_name)
                if written_thematic == primary_thematic:
                    stale_fb = self._vault_dir / f"telecue_{filename}"
                    if stale_fb.exists() and self._is_telecue_managed_markdown(
                        stale_fb, expected_view_prefix=view_name
                    ):
                        self._mirror_hashes.pop(str(stale_fb), None)
                        try:
                            stale_fb.unlink()
                        except OSError:
                            pass

    @staticmethod
    def _is_telecue_managed_markdown(path: Path, expected_view_prefix: str = "") -> bool:
        """Verify Telecue frontmatter before unlinking or overwriting existing user documents (R3-P1)."""
        try:
            with path.open("r", encoding="utf-8") as fh:
                head = fh.read(256)
        except OSError:
            return False
        if not head.startswith('---\nvault_view: "'):
            return False
        if expected_view_prefix:
            return head.startswith(f'---\nvault_view: "{expected_view_prefix}')
        return True

    def _write_if_changed(self, target: Path, content: str, *, expected_view: str = "") -> Path | None:
        effective_target = target
        if effective_target.exists() and not self._is_telecue_managed_markdown(
            effective_target, expected_view_prefix=expected_view
        ):
            fallback = effective_target.with_name(f"telecue_{effective_target.name}")
            if fallback.exists() and not self._is_telecue_managed_markdown(
                fallback, expected_view_prefix=expected_view
            ):
                return None
            effective_target = fallback
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        key = str(effective_target)
        if self._mirror_hashes.get(key) == digest and effective_target.exists():
            self._mirror_hashes.move_to_end(key)
            return effective_target
        self._atomic_write_text(effective_target, content)
        self._mirror_hashes[key] = digest
        self._mirror_hashes.move_to_end(key)
        while len(self._mirror_hashes) > 256:
            self._mirror_hashes.popitem(last=False)
        return effective_target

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
                    lines.append(f"  - > 原文证据 (`{','.join(m.source_utterance_ids[-3:])}`): {m.source_quote}")
            lines.append("")
        return "\n".join(lines).rstrip() + "\n"

    @staticmethod
    def _atomic_write_text(target: Path, content: str) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = target.parent / f".{target.name}.{uuid.uuid4().hex[:8]}.tmp"
        tmp_path.write_text(content, encoding="utf-8")
        os.replace(tmp_path, target)

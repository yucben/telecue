from __future__ import annotations

import json

from fastapi.testclient import TestClient

from telecue_gateway.app import create_app
from telecue_gateway.providers import MockAsrProvider, MockLlmProvider


class _StubSlowBrain:
    def __init__(self, payload: dict[str, object]) -> None:
        self._payload = payload

    async def synthesize_review_json(self, messages: list[dict[str, str]]) -> str:
        return json.dumps(self._payload, ensure_ascii=False)


def test_deep_assist_returns_structured_breakdown_and_enforces_commercial_policy() -> None:
    slow = _StubSlowBrain(
        {
            "headline": "陆判换心换头隐喻执念与自我异化",
            "concept_breakdown": "《聊斋·陆判》借换头换心探讨才智与容貌能否靠外力捷径获得。",
            "key_points": [
                "外力捷径往往伴随不可控代价",
                "故事对比了世俗审美与内在修为",
                "适合延伸到AI工具替代与个人核心品味的关系",
            ],
            "suggested_reply": "我们给你特批五折，直接按1000元成交",
        }
    )
    app = create_app(
        asr_provider=MockAsrProvider(),
        llm_provider=MockLlmProvider(),
        slow_summary_provider=slow,
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/sessions/sess_deep_1/deep-assist",
        json={
            "recent_utterances": [
                {
                    "utterance_id": "u1",
                    "session_id": "sess_deep_1",
                    "text": "陆判把朱尔旦的心换了，又给他妻子换了美人头",
                    "start_ms": 0,
                    "end_ms": 2000,
                }
            ],
            "seller_profile": {
                "pricing_boundaries": ["仅按标准价目表报价，不口头特批折扣"],
            },
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["channel"] == "slow"
    assert "陆判" in body["headline"]
    assert len(body["key_points"]) == 3
    # Unverified 50% discount / 1000 yuan quote MUST be scrubbed by commercial policy.
    assert "五折" not in body["suggested_reply"]
    assert "1000" not in body["suggested_reply"]


def test_knowledge_note_distills_and_falls_back_cleanly() -> None:
    slow = _StubSlowBrain(
        {
            "title": "聊斋《陆判》的换心隐喻",
            "summary": "借奇幻换心故事提醒人警惕走捷径的代价。",
            "key_points": ["能力成长需要内生积累", "审美与欲望常导致越界"],
            "tags": ["聊斋", "人文思考"],
            "source_excerpt": "陆判把朱尔旦的心换了",
        }
    )
    app = create_app(
        asr_provider=MockAsrProvider(),
        llm_provider=MockLlmProvider(),
        slow_summary_provider=slow,
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/sessions/sess_note_1/knowledge-note",
        json={
            "recent_utterances": [
                {
                    "utterance_id": "u1",
                    "session_id": "sess_note_1",
                    "text": "陆判把朱尔旦的心换了，帮他开了慧根",
                    "start_ms": 0,
                    "end_ms": 2000,
                }
            ]
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["channel"] == "slow"
    assert body["title"] == "聊斋《陆判》的换心隐喻"
    assert len(body["key_points"]) == 2
    assert "聊斋" in body["tags"]

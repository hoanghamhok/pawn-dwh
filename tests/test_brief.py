"""The daily brief: what is sent to Claude, and what happens when the answer cannot be used."""

import json

import anthropic
import httpx2
import pytest

from pipeline.brief import Brief, BriefError, ask_claude, from_template, numbers

FACTS = {
    "dư nợ gốc": "521,8 tỷ đồng",
    "giải ngân": "3,7 tỷ đồng, 99 hợp đồng mới",
    "thu hồi": "4,1 tỷ đồng",
    "kênh app": "4.254 lượt truy cập, 731 hồ sơ, 24 được duyệt",
    "tỷ lệ quá hạn trên 30 ngày": "2,72%",
    "tỷ lệ nợ xấu (nhóm 3-5)": "1,00%",
    "chất lượng dữ liệu": "0 trên 13 kiểm tra không đạt, 40 bản ghi bị cách ly",
    "chi nhánh có tỷ lệ quá hạn tăng nhanh nhất trong 7 ngày": ["Hà Nội 7: từ 3,09% lên 7,63%"],
}
ANSWER = {
    "headline": "Quá hạn trên 30 ngày ở Hà Nội 7 tăng từ 3,09% lên 7,63%",
    "highlights": ["Dư nợ gốc 521,8 tỷ đồng"],
    "risks": ["Nợ xấu 1,00%"],
    "actions": ["Rà soát Hà Nội 7"],
}


def claude(status=200, *, text=None, stop_reason="end_turn", requests=None) -> anthropic.Anthropic:
    """The real SDK, with its network connection replaced by a fixed answer."""

    def answer(request: httpx2.Request) -> httpx2.Response:
        if requests is not None:
            requests.append(request)
        if status != 200:
            return httpx2.Response(status, json={"type": "error", "error": {"type": "error", "message": "no"}})
        content = [{"type": "text", "text": json.dumps(ANSWER) if text is None else text}] if text != "" else []
        return httpx2.Response(200, json={
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-opus-5-6", "content": content,
            "stop_reason": stop_reason, "stop_sequence": None, "usage": {"input_tokens": 900, "output_tokens": 210}})

    return anthropic.Anthropic(api_key="test", max_retries=0,
                               http_client=httpx2.Client(transport=httpx2.MockTransport(answer)))


def test_a_good_answer_is_used():
    requests = []
    written = ask_claude(FACTS, claude(requests=requests))
    assert written.brief == Brief(**ANSWER)
    assert (written.by, written.input_tokens, written.output_tokens) == ("claude-opus-5-6", 900, 210)

    [request] = requests
    body = json.loads(request.content)
    assert body["model"] == "claude-opus-5-6"
    assert json.loads(body["messages"][0]["content"]) == FACTS  # only the totals leave the warehouse
    assert body["output_config"]["format"]["type"] == "json_schema"
    assert body["fallbacks"] == "default"
    assert "server-side-fallback-2026-07-01" in request.headers["anthropic-beta"]


def test_an_answer_with_an_invented_number_is_refused():
    invented = ANSWER | {"risks": ["Nợ xấu có thể lên 1,50% trong tháng tới"]}
    with pytest.raises(BriefError, match="1,50"):
        ask_claude(FACTS, claude(text=json.dumps(invented)))


@pytest.mark.parametrize(
    ("client", "reason"),
    [
        (claude(401), "API key"),
        (claude(429), "rate limited"),
        (claude(529), "529"),
        (claude(text="", stop_reason="refusal"), "refusal"),
        (claude(text='{"headline": "Dư nợ', stop_reason="max_tokens"), "not complete|max_tokens"),
        (claude(text="{}", stop_reason="schema_enforcement_failed"), "not complete|schema_enforcement_failed"),
    ],
)
def test_every_failure_becomes_a_reason_to_fall_back(client, reason):
    with pytest.raises(BriefError, match=reason):
        ask_claude(FACTS, client)


def test_the_template_only_repeats_the_facts():
    brief = from_template(FACTS)
    text = json.dumps(brief.model_dump(), ensure_ascii=False)
    assert numbers(text) <= numbers(json.dumps(FACTS, ensure_ascii=False)) | {"30"}


def test_numbers_are_recognised_the_way_they_are_written():
    assert numbers("Dư nợ 1.521,8 tỷ, 99 hợp đồng (2,72%).") == {"1.521,8", "99", "2,72"}

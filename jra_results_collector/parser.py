"""Parse and verify the result displayed by JRA."""
import re
import unicodedata
from collections import Counter
from datetime import date

from bs4 import BeautifulSoup


VENUES = "札幌 函館 福島 新潟 東京 中山 中京 京都 阪神 小倉".split()
STATUS = {
    "取消": "scratched", "出走取消": "scratched",
    "除外": "excluded", "競走除外": "excluded", "発走除外": "excluded",
    "中止": "did_not_finish", "競走中止": "did_not_finish",
    "失格": "disqualified",
}
HEADING = re.compile(
    r"(\d{4})年\s*(\d{1,2})月\s*(\d{1,2})日\s*(?:\([^)]*\))?\s*"
    r"\d+回(" + "|".join(VENUES) + r")\d+日\s*(\d{1,2})\s*(?:レース|R)"
)


class ParseError(ValueError):
    pass


class OutOfScope(ValueError):
    pass


def normalize(value):
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", value)).strip()


def cell_text(cell):
    return normalize(cell.get_text(" ", strip=True))


def compact(cell):
    return cell_text(cell).replace(" ", "")


def result_identity(document):
    for heading in document.select("h1, h2"):
        match = HEADING.search(cell_text(heading))
        if match:
            year, month, day, venue, race_no = match.groups()
            return date(int(year), int(month), int(day)).isoformat(), venue, int(race_no)
    raise ParseError("結果ページの開催日・競馬場・レース番号が見つかりません")


def optional_number(value, pattern, cast):
    match = re.fullmatch(pattern, value)
    return cast(match[1]) if match else None


def parse_finishes(document):
    for table in document.select("table"):
        for header in table.select("tr"):
            labels = [compact(cell) for cell in header.find_all("th", recursive=False)]
            if {"着順", "馬番"} <= set(labels):
                break
        else:
            continue
        break
    else:
        raise ParseError("着順表が見つかりません")

    finishes = []
    for row in table.select("tr"):
        cells = row.find_all("td", recursive=False)
        if not cells:
            continue
        values = {}
        column = 0
        for cell in cells:
            if column < len(labels):
                values[labels[column]] = compact(cell)
            column += int(cell.get("colspan", 1))
        horse = optional_number(values.get("馬番", ""), r"([1-9]\d*)", int)
        raw_rank = values.get("着順", "")
        rank = optional_number(raw_rank, r"([1-9]\d*)(?:着)?(?:\(同着\)|同着)?", int)
        status = "finished" if rank is not None else STATUS.get(raw_rank)
        if horse is None or status is None or column != len(labels):
            raise ParseError(f"着順行の形式が不明です（馬番={horse}, 着順={raw_rank!r}）")
        finishes.append({
            "horse_no": horse,
            "finish_rank": rank,
            "status": status,
            "dead_heat": "同着" in raw_rank,
            "final_popularity": optional_number(
                values.get("単勝人気", ""), r"([1-9]\d*)(?:番人気)?", int
            ),
            "final_win_odds": optional_number(
                values.get("単勝オッズ", ""), r"(\d+(?:\.\d+)?)", str
            ),
        })
    if not finishes or len({row["horse_no"] for row in finishes}) != len(finishes):
        raise ParseError("着順表が空、または馬番が重複しています")
    ranks = Counter(row["finish_rank"] for row in finishes if row["finish_rank"] is not None)
    for row in finishes:
        row["dead_heat"] = row["dead_heat"] or ranks[row["finish_rank"]] > 1
    return finishes


def parse_payouts(document, horses):
    for label in document.select("th, dt, li, span, div"):
        if compact(label) != "3連複":
            continue
        if label.name == "dt":
            section = label.find_next_sibling("dd")
        else:
            section = label.find_parent("tr") or label.find_parent("li") or label.parent
        if section is None:
            continue
        value = cell_text(section)
        combinations = re.findall(r"(?<!\d)(\d+\s*[-‐−–]\s*\d+\s*[-‐−–]\s*\d+)(?!\d)", value)
        amounts = re.findall(r"(?<!\d)([\d,]+)\s*円", value)
        if not combinations and not amounts:
            continue
        if not combinations and re.search(r"特払[い戻]|特払", value):
            if len(amounts) == 1:
                return [{"combination": None, "payout_yen": int(amounts[0].replace(",", "")),
                         "payout_status": "special_payout"}]
        if not combinations or len(combinations) != len(amounts):
            raise ParseError("3連複の組合せ数と払戻件数が一致しません")
        payouts = []
        seen = set()
        for numbers, amount in zip(combinations, amounts, strict=True):
            group = tuple(sorted(map(int, re.findall(r"\d+", numbers))))
            if len(set(group)) != 3 or not set(group) <= horses or group in seen:
                raise ParseError("3連複の組合せに不明な馬番または重複があります")
            seen.add(group)
            payouts.append({"combination": "-".join(map(str, group)),
                            "payout_yen": int(amount.replace(",", "")),
                            "payout_status": "paid"})
        return payouts
    raise ParseError("確定3連複払戻が見つかりません")


def parse_result(html, expected):
    document = BeautifulSoup(html, "html.parser")
    identity = result_identity(document)
    if identity != expected:
        raise OutOfScope(f"表示結果 {identity!r} が対象 {expected!r} と一致しません")
    finishes = parse_finishes(document)
    return finishes, parse_payouts(document, {
        row["horse_no"] for row in finishes if row["status"] == "finished"
    })

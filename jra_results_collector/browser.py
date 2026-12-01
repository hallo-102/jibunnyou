"""Follow JRA's visible result navigation using an ordinary Chromium session."""
import re
from urllib.parse import urlparse

from bs4 import BeautifulSoup
from playwright.sync_api import Error as BrowserError

from .parser import OutOfScope, ParseError, result_identity

MENU = "https://www.jra.go.jp/keiba/"
OFFICIAL_HOSTS = {"www.jra.go.jp", "jra.go.jp"}
VENUE_LABEL = r"(?:\d+\s*回\s*)?{venue}(?:競馬場)?(?:\s*\d+\s*日)?"


class FetchError(RuntimeError):
    pass


class AccessDenied(FetchError):
    pass


class ConnectionUnavailable(FetchError):
    pass


def official(url):
    parts = urlparse(url)
    return parts.scheme == "https" and parts.hostname in OFFICIAL_HOSTS


class Browser:
    def __init__(self, page):
        self.page = page
        self.response = None
        page.on("response", self.record_document)
        page.set_default_timeout(12000)
        page.route("**/*", self.limit_documents)

    def limit_documents(self, route):
        request = route.request
        if request.is_navigation_request() and not official(request.url):
            route.abort()
        else:
            route.continue_()

    def record_document(self, response):
        request = response.request
        if request.is_navigation_request() and request.frame == self.page.main_frame:
            self.response = response

    def check(self):
        page = self.page
        if not official(page.url):
            raise FetchError(f"JRA公式ページへ遷移できませんでした（{page.url}）")
        status = self.response.status if self.response else None
        marker = page.title() + " " + page.locator("body").inner_text()[:400]
        if status in {403, 429} or re.search(
            r"access denied|verify (?:that )?you are human|request blocked|"
            r"too many requests|just a moment|アクセスが拒否", marker, re.I
        ):
            raise AccessDenied(f"アクセス拒否または制限（HTTP {status}、{page.url}）")
        if status is not None and status >= 400:
            raise FetchError(f"HTTP {status}（{page.url}）")
        if "/error/" in urlparse(page.url).path:
            raise FetchError(f"JRAのエラーページ（{page.url}）")

    def click(self, locator):
        self.response = None
        locator.click()
        self.page.wait_for_load_state("domcontentloaded")
        self.check()

    def visible_controls(self, pattern, scope=None):
        scope = self.page if scope is None else scope
        return scope.locator("a:visible, button:visible, input[type=submit]:visible").filter(
            has_text=pattern
        ).or_(scope.locator("input[type=submit]:visible").and_(
            scope.get_by_role("button", name=pattern)
        ))

    def choose(self, pattern, label, scope=None):
        links = self.visible_controls(pattern, scope)
        if links.count() != 1:
            raise FetchError(f"{label}のリンクを一意に特定できません（{links.count()}件）")
        self.click(links.first)

    def venue_link_for_day(self, day, venue):
        day_text = rf"(?<!\d)0?{day.month}月\s*0?{day.day}日"
        venue_text = VENUE_LABEL.format(venue=venue)
        links = self.visible_controls(re.compile(rf"^\s*{venue_text}\s*$"))
        matches = []
        for link in links.all():
            same_day = link.evaluate(
                r"""(link, pattern) => {
                    for (let node = link; node && node !== document.body; node = node.parentElement) {
                        const text = (node.innerText || '').normalize('NFKC');
                        const dates = text.match(/\d{1,2}月\s*\d{1,2}日/g) || [];
                        if (new Set(dates.map(x => x.replace(/\s/g, ''))).size > 1) return false;
                        if (new RegExp(pattern).test(text)) return true;
                    }
                    return false;
                }""", day_text
            )
            if same_day:
                matches.append(link)
        if len(matches) > 1:
            raise FetchError("同じ開催日の競馬場リンクが複数あります")
        return matches[0] if matches else None

    def archive(self, day):
        self.choose(re.compile(r"^\s*(?:過去(?:の)?レース結果検索|過去のレース結果はこちらをご覧ください.*)\s*$"),
                    "過去レース結果検索")
        form = self.page.locator("form:visible").filter(
            has=self.page.locator("select:visible")
        )
        for unit, number in (("年", day.year), ("月", day.month)):
            selectors = self.page.locator("select:visible").filter(
                has=self.page.locator("option").filter(
                    has_text=re.compile(rf"^\s*0?{number}(?:\s*{unit})?\s*$")
                )
            )
            if selectors.count() != 1:
                raise FetchError(f"過去レース結果検索の{unit}選択欄が見つかりません")
            option = selectors.locator("option").filter(
                has_text=re.compile(rf"^\s*0?{number}(?:\s*{unit})?\s*$")
            ).first
            selectors.select_option(label=option.inner_text())
        if form.count() != 1:
            raise FetchError("過去レース結果検索フォームを一意に特定できません")
        self.choose(re.compile(r"^\s*(?:検索|表示|開催日を検索)\s*$"), "検索", form)

    def fetch(self, target):
        try:
            self.response = None
            self.page.goto(MENU, wait_until="domcontentloaded")
            self.check()
            # JRA also lists a result control in the global menu. Scope to the
            # main content where available.
            main = self.page.locator("main:visible, #main:visible").first
            pattern = re.compile(r"^\s*レース結果\s*$")
            links = self.visible_controls(pattern, main) if main.count() else self.visible_controls(pattern)
            if not links.count():
                links = self.visible_controls(pattern)
            if not links.count():
                raise FetchError("レース結果メニューが見つかりません")
            self.click(links.first)
            day = target.day
            venue = self.venue_link_for_day(day, target.venue)
            day_pattern = re.compile(
                rf"^\s*(?:{day.year}年\s*)?0?{day.month}月\s*0?{day.day}日(?:\s*[（(][^）)]*[）)])?\s*$"
            )
            if venue is None and not self.visible_controls(day_pattern).count():
                self.archive(day)
                venue = self.venue_link_for_day(day, target.venue)
            if venue is None:
                day_links = self.visible_controls(day_pattern)
                if day_links.count() != 1:
                    raise FetchError(f"開催日 {day.isoformat()} の結果リンクが見つかりません")
                self.click(day_links.first)
                self.choose(re.compile(r"^\s*" + VENUE_LABEL.format(venue=target.venue) + r"\s*$"),
                            target.venue)
            else:
                self.click(venue)
            self.reject_unrequested_result(target)
            if not self.has_result():
                race_pattern = re.compile(rf"^\s*0?{target.race_no}\s*(?:レース|R)\s*$")
                links = self.visible_controls(race_pattern).or_(
                    self.page.locator("a:visible, button:visible").filter(
                        has=self.page.get_by_role("img", name=race_pattern)
                    )
                )
                if links.count() != 1:
                    raise FetchError(f"{target.race_no}レースのリンクを一意に特定できません")
                self.click(links.first)
            self.reject_unrequested_result(target)
            return self.page.url, self.page.content()
        except BrowserError as exc:
            if "ERR_TUNNEL_CONNECTION_FAILED" in str(exc):
                raise ConnectionUnavailable(str(exc)) from exc
            raise FetchError(str(exc)) from exc

    def has_result(self):
        try:
            result_identity(BeautifulSoup(self.page.content(), "html.parser"))
        except ParseError:
            return False
        return True

    def reject_unrequested_result(self, target):
        document = BeautifulSoup(self.page.content(), "html.parser")
        try:
            identity = result_identity(document)
        except ParseError:
            return
        if identity != target.identity:
            raise OutOfScope(f"遷移先の結果 {identity!r} は対象 {target.identity!r} と異なります")

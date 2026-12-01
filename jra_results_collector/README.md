# JRA公式確定結果の収集

Python 3.11 以上で、リポジトリのルートから実行します。収集用の仮想環境に依存関係と Chromium を用意します。既存の Chromium を使う場合は、ブラウザのインストール手順を省き、実行時に `--chromium` でパスを指定できます。

```sh
python -m pip install -r jra_results_collector/requirements.txt
python -m playwright install chromium
python -m jra_results_collector targets.csv --output ./official-results
```

入力は Muse が用意する UTF-8 の CSV です。列名は `race_id,day,venue,race_no` です。開催日には `2026-11-29` のような日付、競馬場には `京都` のような場名、レース番号には 1〜12 を指定します。レース ID は開催日の8桁で始まる12桁の文字列です。同一の入力行は1件として扱います。

JRA公式の競馬メニューからレース結果を開き、開催日・競馬場・レースを選択します。過去の開催は画面の年月検索を利用します。既定のレース間隔は4秒です。`--delay` の下限は3秒です。アクセス拒否が連続した場合は停止し、接続トンネルが利用できない場合はその時点で停止します。

入力や発走前の予想データと別に、確定結果専用の出力フォルダを指定します。同じ入力と出力先で再実行すると、保存済みのレースを再利用し、未取得分を処理します。出力先を変えると独立したキャッシュになります。

| 出力 | 内容 |
| --- | --- |
| `races/<race_id>.json` | レースの開催情報、着順、3連複払戻、URL、UTC取得日時、ブラウザで取得したHTMLとそのUTF-8 SHA-256 |
| `finishes.csv` | 馬ごとの着順、馬番、状態、同着、掲載されている最終人気と単勝オッズ。未掲載項目は空欄 |
| `payouts.csv` | 3連複の確定払戻を組合せごとに1行。組合せは馬番の昇順、金額は円 |
| `events.jsonl` | 取得、取得失敗、解析失敗、対象外の記録と理由 |
| `state.json` | 実行状態、対象件数、保存済み件数、失敗件数、停止理由 |

CSV は実行時の対象一覧に対応します。全件処理できた場合は終了コード0、失敗または停止があった場合は2を返します。

## テスト

```sh
python -m unittest discover -s jra_results_collector/tests -v
JRA_TEST_CHROMIUM=/usr/bin/chromium python -m unittest discover -s jra_results_collector/tests -v
```

`JRA_TEST_CHROMIUM` を指定すると、固定ページで Chromium の遷移も検証します。京都12RのフィクスチャはJRA公式の公開表示から必要な項目を再構成したHTMLです。公式ページのHTML保存コピーによる検証と、2026年11月29日の東京・京都24レースを Muse の確定結果と照合する受入確認は保留です。

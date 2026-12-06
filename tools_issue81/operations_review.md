# Issue #81 正式開始前の運用手順とレビュー票

起点は `548a0b7375f0d9ce946584fcf5ff45117cdb0e90`。対象は `tools_issue81/`。実行開始は統括責任者の別途承認後。評価基準v1.0、固定モデル、判断条件、既存DLと来歴照合は維持する。

| 順序 | 担当案と手順 | 停止・保留条件 |
|---|---|---|
| 1. 範囲と入力 | Muse／資料担当がJRA番組、確定出馬表、時刻・回・日・全馬番、公式変更資料を照合。統括が日別結果範囲、マスター・race_levels・元入力・学習締切、正式対象外を承認し、独立週台帳を追記。 | 新馬・未勝利・障害だけを根拠付きで対象外。取得・計算・保存失敗、証跡不足はHOLD。競走取りやめは別状態。結果判明後に対象外を書き換えない。 |
| 2. 取得と学習 | 既存取得担当が承認済みJRA単複閲覧を使い `formal.record_market_response` で生バイト、抽出馬番・公式人気・単勝、実完了時刻、ログを保存。DL担当は `python -m tools_issue81.dl_capture ADAPTER MASTER INPUT OUTPUT MARKET_DIR... --cutoff ISO_TIMESTAMP` で同じ市場・元入力を用いる。 | 取得時刻や人気を推定しない。日、ID、全馬、母数、原本SHA、モデル・学習マスター・元入力・DL実行ソースを照合。元入力と市場が異なれば同じ市場から再生成。 |
| 3. 採点・固定 | 開始承認後、Codex／独立運用担当が既存Linux隔離ワークスペースとは別の承認済みルートの `formal.FormalStore` を使用し、`publish_predictions(archive_manifest, files, adapter, day, captures, training_master=...)` を実行。入力はマニフェスト、元Excel・証跡Excel・旧添付CSV・race_levels・馬場基準、固定アダプター、各Rの原本／抽出／ログ／DLとSHA。共有採点を実行し、V00/V01共通SHA、7戦略、実時計で各Rの締切を確認。 | `authorization`、`scope_lock`、`evidence`、`captures`、`records` を同じ承認済みルートに保全。失敗RはHOLD、残存時間内に正常Rを救済し、締切後に固定しない。資料の所在または正式実行者が未承認なら開始保留。 |
| 4. 結果・累積 | 結果担当がJRA公式結果・払戻・版・取得時刻・原資料を `publish_result` に渡し、返還3状態を保持。集計担当が `report(index)` と `weekly.report_weeks` を実行。 | 公式返還不明は未精算。旧版・週承認SHAは保持し、週やIDが欠落すれば暫定。試験レーンを正式入口に渡さない。 |

独立レビューで確認する証跡は、固定コミット、No.34のDL差替え・36R隔離報告、No.35の混在失敗試験と翌週鮮度試験、公式予定台帳、両日結果の更新版マスター／race_levelsとそのSHA。実行環境・正式保存先・実名担当、12/13に12/12結果を追加するかと日別学習締切は別途統括承認欄。結論の先取りや実開催の試験固定は行わない。

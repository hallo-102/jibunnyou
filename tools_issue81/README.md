# Issue #81 検証用プログラム

検証用のローカルCLI。予想実行側が供給した発走前資料を固定し、取得済み結果と仮想購入分を照合する。ファイルの保存・報告の入口は以下のとおり。

```bash
python -m tools_issue81 save-pre STORE PRE_INPUT
python -m tools_issue81 save-post STORE POST_INPUT
python -m tools_issue81 report STORE INDEX.json
python -m unittest tools_issue81.test_validation
```

## 発走前

`PRE_INPUT` は1レース分の実行出力を含む。時刻はタイムゾーン付きISO 8601。公開単位は `STORE/YYYYMMDD/レースID/pre_race/スナップショットID/`。初回保存は発走予定時刻以前に行い、既存の同一原本・同一証跡は同じIDで再送できる。異なる内容には別IDが必要。買い目の生成に着順や確定人気は使わない。

- `original.xlsx` は発走前のExcel。SHA256をメタデータと照合する。
- `meta.json` は `day` (YYYYMMDD)、`race_id`、`id`、`generated_at`、`decision_at`、`fixed_at`、`scheduled_start_at`、`original_excel_sha256`、`race_class`、`eligible`、`feature_columns`、`grades`、`models` を持つ。後者2項目は V00/V01 をキーにする。
- 各モデルは `configured_model_name`、`actual_model_name`、`configured_weight_sha256`、`actual_weight_file_sha256`、`actual_effective_weight_sha256`、`runtime_config_sha256`、`runtime_source_sha256`（ファイル名→SHA256）、`feature_code_commit`、`scoring_code_commit` を持つ。値は実行側から渡す。設定と使用重みの相違を検知すると該当方式を保留する。
- `predictions.csv` は `model_id,horse_no,predicted_rank,selection_rank,pre_popularity,odds_observed_at` を含む。スコア、丸め前スコア、発走前オッズ等の追加列も保持する。選定順位は1始まりの一意順位。人気や観測時刻の空欄は判断材料の欠落として記録する。
- `features.csv` は `model_id,horse_no`、101特徴量の各列と、`missing_features,imputation_status,total_raw,score_raw,extra_penalty,favorite_risk,rest_dist_risk,dl_score,dl_bonus,best_weight_total,five_block_rank,data_confidence` を含む。欠損の値はそのまま保持する。
- `decisions.csv` は T00〜T03 と F01〜F03 の判定・理由・買い目・仮想投資額を記録する。T03が優先候補、T00が基準。F01〜F03はT03の人気重複ルールの補助比較。

実使用情報と入力一式を本番ランタイムから供給する箇所は第2段階の作業。現段階のCLIは受け取った証跡を保存する。予想実行環境とライブ連携は未検証。

## 発走後・報告

`POST_INPUT` は `meta.json`（`day,race_id,id,race_state,source,acquired_at`）、`results.csv`（`horse_no,finish`）、`payouts.csv`（`kind,combo,amount`）を含む。公開単位は `post_race/結果リビジョンID/`。`race_state` は `completed`、`cancelled`、`not_held`、`unacquired`、`held` のいずれか。中止・不開催で全額返還を精算するには対象レースの `full_refund_confirmed` と `official_refund_evidence` が必要。結果未取得のレースは結果版IDを指定せず報告できる。

`payouts.csv` は的中組合せの `trio` と、公式に確認した券別返還の `official_refund` を扱う。組合せは `1-2-3` 形式、払戻は100円券当たり。確定した公式返還にはメタデータの `official_refund_evidence` を付す。公式返還を取得できた場合はその情報を使い、取消・除外から算出した場合は `derived_refund` を付す。的中組合せ不足、結果未取得、レース取りやめの根拠不足を未精算として表示する。保存失敗はCLIのJSONと終了コード1で返す。

`INDEX.json` は `day,race_id,snapshot_id` および任意の `revision_id` を持つオブジェクトの配列。1レースにつき1組の保存版を明示する。報告には BUY/SKIP/HOLD、未精算の理由、日次・累積利益、実質・総額回収率、最大DD、精算済み購入30・100・300件の評価点を出力する。

## 8日分の過去受入

```bash
git fetch origin 0ffded1605f8d413f790ab226be83cbe600ca443
git worktree add --detach REPRO 0ffded1605f8d413f790ab226be83cbe600ca443
python -m tools_issue81.acceptance DATA REPRO issue77_purchases.csv
```

`DATA` に受領した6ファイルと `SHA256SUMS.txt`、通常版8日分を `YYYYMMDD.xlsx` として配置する。3着以内に同着がある日は原本の結果版を `YYYYMMDD_result.xlsx` として配置する。11月22日の対象だけを読み取り、的中組合せを照合する。SHA256検証済みの `manifest.json` を保持し、ワークブックは manifest のMD5で照合する。元資料と報告は作業領域に保存する。

`issue77_purchases.csv` は Issue #77 の購入表を `day,race_id,strategy`（`P02` または `V00`）に転記した比較用資料。CLIはパイロットの108件を通常版の予想・クラスから復元した開催日とレースIDで照合し、P02原票、Issue #77掲載購入表との双方向差分を出す。PR #68・#71とIssue #74・#75由来の採点、特徴量再計算、買い目照合を固定コミットから再利用する。旧パイロットコードはP02の条件の出典に用いる。同コードの着順非数値を一律に返還する処理は採用しない。このコマンドの集計は過去検証専用で、発走前・発走後の保存領域や前向き検証の評価点には加算しない。

# Issue #81 検証用プログラム

検証用のローカルCLI。予想実行側が供給した発走前資料を固定し、取得済み結果と仮想購入分を照合する。ファイルの保存・報告の入口は以下のとおり。

```bash
python -m tools_issue81 save-pre STORE PRE_INPUT
python -m tools_issue81 freeze-pre STORE SELECTION.json
python -m tools_issue81 save-post STORE POST_INPUT
python -m tools_issue81 report STORE INDEX.json
python -m unittest tools_issue81.test_validation
```

## 発走前

`PRE_INPUT` は1レース分の実行出力を含む。時刻はタイムゾーン付きISO 8601。公開単位は `STORE/YYYYMMDD/レースID/pre_race/スナップショットID/`。初回保存は発走予定時刻より前に行い、既存の同一原本・同一証跡は同じIDで再送できる。異なる内容には別の候補IDを使用する。初回の予定時刻をレース単位で固定する。買い目の生成に着順や確定人気は使わない。

- `original.xlsx` は発走前のExcel。SHA256をメタデータと照合する。
- `meta.json` は `day` (YYYYMMDD)、`race_id`、`id`、`generated_at`、`decision_at`、`fixed_at`、`scheduled_start_at`、`original_excel_sha256`、`race_class`、`eligible`、`feature_columns`、`grades`、`models` を持つ。後者2項目は V00/V01 をキーにする。
- 各モデルは `configured_model_name`、`actual_model_name`、`configured_weight_sha256`、`actual_weight_file_sha256`、`actual_effective_weight_sha256`、`runtime_config_sha256`、`runtime_source_sha256`（ファイル名→SHA256）、`feature_code_commit`、`scoring_code_commit` を持つ。値は実行側で `connection.capture_model` により取得できる。実使用採点コミット、実行ソースSHA256、重み実体と実効重みを固定世代と照合する。違反した保存版は評価対象にできない。
- `predictions.csv` は `model_id,horse_no,predicted_rank,selection_rank,pre_popularity,pre_win_odds,odds_observed_at,score,display_rank_method,target_rating_percentile,target_recent3_time_idx` を含む。スコア、丸め前スコア、発走前オッズ等の追加列も保持する。選定順位は1始まりの一意順位。人気や観測時刻の空欄は判断材料の欠落として記録する。
- `features.csv` は `model_id,horse_no`、101特徴量の各列と、`missing_features,imputation_status,total_raw,score_raw,extra_penalty,favorite_risk,rest_dist_risk,dl_score,dl_bonus,best_weight_total,five_block_rank,data_confidence,risk_score` を含む。正式な101項目名を照合する。 `missing_features` はJSON配列、 `imputation_status` は欠損特徴名をキーとするJSONオブジェクト（`imputed/unfilled/unknown`）。数値や欠損状態が不整合の場合は拒否する。
- `decisions.csv` は T00〜T03 と F01〜F03 の判定・理由・買い目・仮想投資額を記録する。T03が優先候補、T00が基準。F01〜F03はT03の人気重複ルールの補助比較。

`meta.json` の `versions` は `policy.VERSIONS` に固定する。馬番で突合し、人気・単勝オッズ・取得時刻がV00/V01で一致することを確認する。S判定と一意順位の根拠を保存前に再確認する。F03は5頭を識別でき、オッズが有効で人気順との逆転や5位境界同値がない場合に下位人気の重複を許容する。

`SELECTION.json` は `day,race_id,snapshot_id`。 `freeze-pre` は信頼するシステム時計で発走前に一度だけ、選択ID・選択時刻・候補manifestのSHAを同じレースの固定先に原子的に公開する。同じIDは再確認でき、別IDは拒否する。保存先と時計の管理は運用側の責務。ファイルシステムへ直接書き込む権限者による改変まで保証する仕組みではない。第2-Bの接続案は [接続調査](connection_plan.md) に記載する。

V00/V01の共通入力として、同じ開催日・レース・馬番の正式101特徴量の採点前値、欠損名・補完状態、`dl_score`・`dl_bonus`、TARGETのS判定原指標2項目、人気・オッズ・観測時刻を照合する。数値は精度を落とさず、時刻はUTCに正規化し、馬番・特徴名の順序に依存しない `common_input_sha256` をメタデータと評価版の固定記録に保存する。明示補完済みの値は扱える。未補完・不明・必須原指標欠落は固定できない。重みに依存するスコア・順位・仮想購入判定は比較ハッシュに含めない。以前の固定版に共通入力の証跡が欠けていれば保留とする。

## 発走後・報告

`POST_INPUT` は `meta.json`（`day,race_id,id,race_state,source,acquired_at`）、`results.csv`（`horse_no,finish`）、`payouts.csv`（`kind,combo,amount`）を含む。公開単位は `post_race/結果リビジョンID/`。`race_state` は `completed`、`cancelled`、`not_held`、`unacquired`、`held` のいずれか。中止・不開催で全額返還を精算するには公式返還記録と `full_refund_confirmed: true` が必要。結果未取得のレースは結果版IDを指定せず報告できる。

`meta.json` の `official_refund` に `status`（`CONFIRMED_REFUND`、`CONFIRMED_NO_REFUND`、`UNKNOWN`）、公式返還対象の `horse_numbers`、出典 `source`、時差付き取得時刻 `acquired_at`、資料の `source_sha256` を記録する。開催日、レースID、結果版は親メタデータの `day`、`race_id`、`id`。確認済みの2状態では出典、取得時刻、SHA256が必須。選択された結果版に記録が無ければ `UNKNOWN` として日次・累積を暫定にする。訂正は新しい `id` で保存してINDEXの `revision_id` に明示する。

`payouts.csv` は的中組合せの `trio` と、任意の券別公式返還確認行 `official_refund` を扱う。組合せは `1-2-3` 形式、払戻は100円券当たり。取消・除外からの導出額は `derived_refund_yen` に補助情報として記録する。不明・矛盾の公式返還、的中組合せ不足、結果未取得、レース取りやめの根拠不足は未精算にする。過去検証の導出返還は従来の精算関数を使う。保存失敗はCLIのJSONと終了コード1で返す。

`INDEX.json` は `day,race_id` および任意の結果 `revision_id` を持つオブジェクトの配列。予想版IDの指定は拒否する。固定済みレースは一覧から省略しても未取得として集計する。完走等の結果は、予想時の全馬に対する馬番集合が一致する場合に精算する。報告には BUY/SKIP/HOLD、未精算の理由、日次・累積利益、実質・総額回収率、最大DD、純損失の最大連敗、的中払戻1件・上位3件除外、T00との差、未精算による暫定表示、精算済み購入30・100・300件の評価点を出力する。

## 8日分の過去受入

```bash
git fetch origin 0ffded1605f8d413f790ab226be83cbe600ca443
git worktree add --detach REPRO 0ffded1605f8d413f790ab226be83cbe600ca443
python -m tools_issue81.acceptance DATA REPRO issue77_purchases.csv
```

`DATA` に受領した6ファイルと `SHA256SUMS.txt`、通常版8日分を `YYYYMMDD.xlsx` として配置する。3着以内に同着がある日は原本の結果版を `YYYYMMDD_result.xlsx` として配置する。11月22日の対象だけを読み取り、的中組合せを照合する。SHA256検証済みの `manifest.json` を保持し、ワークブックは manifest のMD5で照合する。元資料と報告は作業領域に保存する。

`issue77_purchases.csv` は Issue #77 の購入表を `day,race_id,strategy`（`P02` または `V00`）に転記した比較用資料。CLIはパイロットの108件を通常版の予想・クラスから復元した開催日とレースIDで照合し、P02原票、Issue #77掲載購入表との双方向差分を出す。PR #68・#71とIssue #74・#75由来の採点、特徴量再計算、買い目照合を固定コミットから再利用する。旧パイロットコードはP02の条件の出典に用いる。同コードの着順非数値を一律に返還する処理は採用しない。このコマンドの集計は過去検証専用で、発走前・発走後の保存領域や前向き検証の評価点には加算しない。


報告の `settled_gross`、`unsettled_gross`、`total_gross` は順に精算済み・未精算・既知の仮想購入総額。既存の `gross` は精算済み総額を表す。利益・回収率は精算済み分で算出し、カバー範囲の欠落や未精算があれば `provisional` を表示する。`coverage` と `daily_coverage` は対象件数、固定件数、未精算購入のあるレース数、欠落理由を示す。対象一覧には固定・保存に失敗した予定レースも含め、判明した発走前保存失敗には `pre_save_failed: true` を指定する。まだ購入判定がないレースの金額は不明のため、既知の購入総額に含めない。

### 保存済み元入力からの隔離再計算

`python -m tools_issue81.independent MANIFEST ADAPTER OUTPUT --input INPUT --prediction PREDICTION --odds ODDS --levels LEVELS --base-time BASE_TIME`

`MANIFEST` は発走前に既存経路で保存されたアーカイブのマニフェスト、`ADAPTER` は固定の Issue #75 再現アダプター、`OUTPUT` は存在しない隔離ディレクトリ。5入力の資料SHAを照合する。12月5日の再計算では Python 3.12 と pandas 2.2.3 を使用した。固定アダプターのマスター読込は実測上 pandas 3 では失敗する。

正式101特徴量を元入力から生成し、保存済み予想から共通DL・人気・オッズを馬単位で照合・接続する。採点入口で両モデルが受け取った共通入力を比較し、生値、欠損、重み付き和でのゼロ扱い、共通DL、採点コードと重みの証跡を保存する。旧score/rankはアダプターが要求する列で、V00/V01の再採点には使わない。取得時刻のないオッズは時刻不明として判定に渡す。

隔離出力は `isolated_replay` として保存する。発走前固定、正式評価INDEXへの登録、精算や配信を呼び出さない。正式経路には別途、時刻付きの実入力、予定集合、承認済み採点実行世代をそろえ、発走前に既存保存ゲートを通す必要がある。

### 隔離統合と入出力の境界

`integration.trial_snapshot` は固定アダプターの採点直前の共通入力、生値、欠損時の重み付き和でのゼロ扱い、各モデルの中間採点値を第2-Aの入力形式に変換する。生値を `raw_features_json` に保持し、既存の列には重み付き和へ渡る値と欠損・処理状態を保存する。DL順位と補正は採点側の既存処理を使う。監査用の採点経路や補完状態を、別方式に置き換えない。

オッズ取得証跡は `day`、`race_id`、取得資料の `source_sha256`、供給元 `source_url`、取得完了ログの `acquisition_log_sha256`、各馬の `horse_no`、`popularity`、`odds`、時差付き `observed_at` を一緒に保存する。観測取込用の `lane=observed` と試験用の `lane=test_clock` は別。承認済み経路で取得した応答の生バイト、供給元、取得完了時刻を同じ処理で保存し、抽出行を原資料のSHAで結び付ける。Driveの到着時刻、ファイルのmtime、アーカイブ保存時刻はオッズ観測時刻に使わない。

`publish_trial` と `report_trial` は試験専用。既存の保存・選択・精算を使い、通常入口は `isolated_integration` の予想と結果を拒否する。C01〜C04の受入済みゲートを同梱した。相対インポート1行を除いてゲート本文は同一。予定、公式範囲、詳細期待表は独立資料を用い、予想失敗と承認済み対象外を分ける。実データの時刻付きオッズ／共通DL入力を採点プロセスへ届ける運用は未接続。

公式結果は予定集合を基準に、JRA `JRADB/accessS.html` の開催・R見出し、着順、3連複、払戻欄終端までを公式閲覧経路で照合する。抽出資料の版、出典URL、取得時刻、SHA256を結果メタデータに保存する。未公開・取得不全・返還不明は保留し、訂正を観測した場合は旧版を残して新しい結果版を保存する。Drive結果マスターと独立結果入力の到着を別々に記録する。

### 承認後の正式入口（未稼働）

`formal.FormalStore` は隔離から分離した `formal/` を使用する。通常のCLIには正式化・開始の操作を設けていない。別途承認された範囲を `authorization/` の検証済みバンドルとして用意し、期間、独立公式開催範囲、詳細期待表、予定台帳の各資料SHAと承認参照を指定する。正式入口は初回起動時に最早発走前に範囲を保全し、以降は同一の承認・範囲を要求する。開催内容の変更は台帳に出典・取得時刻・版・SHAを残す。締切後の範囲更新は許可しない。競走取りやめ等の事後結果は公式結果版に残す。新馬・未勝利・障害だけが番組上の対象外となり、取得、DL、特徴量、保存の失敗はHOLDとして予定集合に残る。

承認後の担当と順序の案

1. 既存取得担当が承認済み取得経路を使い、`record_market_response` に同期取得関数と抽出関数を渡す。応答返却直後の実システム時刻、原本、抽出行、取得ログを同じバンドルに保存する。時計が無い既存CSVには時刻を補わない。
2. DL担当が同一のオッズ・元入力・承認済みDL世代で順位と確率を作り、取得時刻、モデル生成時に使ったファイルとハッシュを添える。オッズが変わればDLから再実行する。実運用の取得・DL出力の供給経路は未接続。
3. 正式固定担当は独立レビュー後の承認を受けてから、全馬の実取得証跡を `publish_prediction` に渡す。既存の独立採点を両モデルで実行し、共通入力、7戦略、実時計境界を検証後に保存と選択を行う。過去の隔離出力を受け取る引数はなく、歴史検証日は除外される。既存アーカイブを使った12/5・6隔離再計算は1日分約1分だった。実取得・DL再計算の所要時間と連続開催日の締切余裕は未測定。
4. 結果担当が公式閲覧で得た結果・払戻・返還を、版・出典・取得時刻と取得物SHA付きで `publish_result` へ渡す。集計担当は `report` からC01〜C04の照合を通す。正式確定はこの入口の `formal_confirmed` のみで判断し、通常の集計や隔離試験は正式確定を出さない。

### 独立DLと週別集計

`python -m tools_issue81.dl_capture ADAPTER TRAINING_MASTER INFERENCE_WORKBOOK OUTPUT MARKET_DIR... --cutoff TIMEZONE_TIMESTAMP` は固定Issue #75のDL関数を再利用する。学習は1回、取得済み各レースを一括推論し、学習資料・対象期間・締切・条件・実行コード・モデルと標準化係数・元入力・オッズ原本の抽出SHA・取得ログSHAを保存する。各レースの生順位・確率と学習／推論完了時刻も同梱する。`--trial` は試験データ専用で、正式入口は試験のDLを拒否する。

取得担当は承認済み `etc_py/1_02_scrape_jra_odds_2.py` と同じ単勝・複勝閲覧の応答に `record_market_response` を接続する。対象開催・投票種別・日付を既存の検査に続けて照合し、応答生バイト、抽出行、取得完了ログを同じバンドルに保存する。既存CSV抽出に人気欄が無いため、正式入力は公式画面で確認できた人気を使用し、欠落時はHOLD。人気をオッズ順で補完しない。新しい接続先や実際の自動取得は今回追加していない。Muse／既存取得担当が取得、統括が承認範囲を作成、Codexが既存権限で隔離検証を担当する案。正式開始・保存先の運用権限は別途判断する。

更新前後の比較には、既存マスターと同じ結果粒度が必要。DLは開催日・レースID・馬番・馬名・数値着順と、人気、単勝オッズ、枠、斤量、性齢、馬体重・増減を使用する。race_levelsは日付シート、ID、競走名・競走情報（発走、場、芝ダ、距離、クラス、馬場）、馬名、着順、厩舎、タイム、着差、上がり3F、枠、馬番、騎手、斤量、単勝オッズ、人気、通過順、馬場タイム基準表を読む。既取得72R正規化抽出はID、馬番、着順、3連複・返還を保持するが、これらすべてを供給できない。必要資料が揃うまでマスターを作成しない。

`weekly.report_weeks` は承認済み週ごとの正式ストアと明示INDEXを読み、週別承認SHAを保持して既存の収益集計と30・100・300件到達判定を使う。開催日、レースID、精算キーの重複を拒否し、いずれかの週が暫定なら累積も暫定になる。旧週の承認を変更せず別の独立ストアを追加する。

`schedule_20261212_13.csv` は12/12・13の公開競馬番組から作成した72Rの暫定台帳。出走馬集合と正式対象外IDは未固定で、新馬・未勝利・障害の既定条件を適用する。予定時刻はJST。取得・計算・保存の失敗はHOLDで残す。

### No.34 正式一括入口と承認済み週の完全性

`FormalStore.publish_predictions` は同一日・複数レースの市場資料と実DLを検証し、共通の元入力読込・特徴量生成・採点を一度実行する。保存・固定は発走順に実時計で個別実行し、取得・検査・計算・保存失敗や締切超過はHOLDで返す。HOLDのIDは承認台帳から除かない。`publish_prediction` は同じ処理の単一レース入口。開催当日の実取得は別承認に従う。

累積確認は `weekly.publish_registry` で承認週と承認SHAを追記専用の新リビジョンとして保全し、`weekly.report_weeks(weeks, registry_path, first=..., through=...)` に独立台帳と外部指定の期間を渡す。中間週を含め、対象週の報告が無い場合は `missing_weeks`、台帳自体から漏れた週は `unregistered_weeks` に出る。いずれも累積確定を妨げる。過去の台帳承認を置換しない。

固定V00/V01のDL寄与対照は、12/6の30R・403頭について他入力を固定し、保存DL対隔離再生成DLで判定を比較した。DL生順位・確率は隔離証跡として保持する。評価基準v1.0やDLの運用上の要件は変更していない。

12/12・13の正式承認には日別の `input_refresh` に、学習マスターSHA、race_levelsのSHA、事前に承認された学習締切を指定する。両マスターの12/5・6の実レース集合を確認し、11/30で止まったファイルを拒否する。12/13に12/12結果を使う判断は日別承認に記録する。

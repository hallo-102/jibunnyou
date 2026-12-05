# 第2-A段階の接続調査と第2-B段階の導入案

## 追跡済みソースで確認した境界

| 工程 | 確認位置 |
| --- | --- |
| 実行入口 | `1_keibayosou_best_import_roi_runner.py` の `main`。1回目の特徴量出力を使ってDL順位を作り、DL順位を渡して2回目の `run_pipeline` を実行 |
| 特徴量・共通入力 | `1_keibayosou_pipeline.py` の `run_pipeline` 内。 `build_features_from_excel`、予想対象外除外、DL合流と正規化後、 `scoring_input_df = feat_df.copy(deep=True)` で採点前の入力を確保 |
| 実使用モデル | `1_keibayosou_config.py` の `_load_feature_weights_from_explicit_path` と `PRODUCTION_MODEL_VALIDATION`。実ファイルをロードし、結合・制約適用後のマップを照合。検証側のV00/V01は別プロセス内の固定世代・明示重みを使う |
| 順位・買い目 | `compute_scores_with_pipeline_logic` 内の `create_unique_rank_series`。 `write_features_to_excel` 内の `_build_bet_sheet` で上位馬を反映。ランナーは2回目の出力後も買い目等を更新 |
| Excel原本 | ランナーの `append_pace_prediction_sheet_to_excel` 終了後の `actual_final_out`。最初の `run_pipeline` から戻った時点では後続書き込みがある |
| READY | NAS既存資料と `nas_agent/acceptance_host.py` で `data/output/status/READY_YYYYMMDD.json` の参照を確認。実際の本番READY生成関数・呼出し元は今回の追跡ソースと資料からは未特定 |
| Drive転送 | 既存のNAS資料でrcloneとDrive転送への言及を確認。実運用の転送スクリプト、実行順、マウント先と現行設定は未確認。今回のコードから呼び出さない |

READY参照の根拠は [NAS preflight](https://github.com/hallo-102/jibunnyou/blob/9de5c2d4cf11bb193d94163e385bb4e15aa1a84f/docs/nas_agent/preflight.md) と [既存の保護対象確認](https://github.com/hallo-102/jibunnyou/blob/9de5c2d4cf11bb193d94163e385bb4e15aa1a84f/nas_agent/acceptance_host.py) にある。

## 独立接続コード

`connection.capture_model` に、固定世代の検証プロセスが実行時に解決したソースパス、実際のロード元設定と重みパス、採点に渡した重みマップを渡す。ソースの実測SHA256を承認世代と比較し、重み実ファイルとメモリ上の実効重みを別々に測定する。呼び出し側が実行時に採取し、ソースと重みが途中で変更されない固定作業領域を使用する。外部から渡された証跡については、CLIで世代・ハッシュ値を照合する。実本番プロセスでの採取や本番実行実体の同一性は第2-Aでは未確認。

`connection.publish_pre` は完成Excelの読み取り、呼び出し側の完成時SHAと実物の照合、候補予想と中間値の保存、発走前の評価ID固定を行う。候補計算は共通の発走前データを固定した別実行側が供給する。既存予想、買い目、READY、配信先、Drive、定期処理を書き換える機能はない。

## 第2-B段階の手順案

1. 別途承認後、Windows・NASの実際の入口、Excel確定シグナル、READY作成と転送の順序、時計、読取ファイル一覧を確認する。12月5日・6日の候補運用は、この確認と受入が揃った場合に限る。
2. 本番予想から読み取り可能な出走馬、人気・単勝オッズ・取得時刻、採点前101特徴量、DL等を同一断面で捕捉し、隔離した計算領域で固定世代のV00/V01を計算する。各モデルのソース・重みは実行側で計測する。
3. Excelの最終編集が完了し、発走前であることを確認した時点で独立プロセスから保存し、評価対象IDを固定する。READYは既存処理に任せ、完成通知に使えることが確認できた場合は読み取りに限る。証跡または時間が不足するレースは保留にする。
4. 暫定運用では隔離領域で保存と精算だけを受け入れる。既存予想ファイル・READY・配信結果のSHA、ファイル書込、既存ジョブ時間を前後で確認する。負荷と失敗を測定し、既存処理の成功条件や出力に依存を追加しない。停止は独立プロセスを止めることで行う。
5. 最新の結果マスターが日ごとに取得できることを確認し、別の結果リビジョンへ変換する。正式な前向き集計の開始は別承認と初回実開催日の受入を要する。

本段階ではローカル作業コピーのみ。既存処理への実測負荷、運用上の実行順序、保存先の書込権限と保全は第2-Bの確認事項。

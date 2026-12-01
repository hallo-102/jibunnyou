# Drive版の特徴量除外（Issue #70）

今走レース情報のCSVをPR #68の再現処理に渡し、PR #58の重み生成で作った116バリアントを採点する。M00は本番の実効重みを使用する。個別101件、グループ11件、上位10・20・30件の実験では重みだけを変える。上位N件は重みグループごとに絶対値順で選び、同値はPR #58と同じ特徴量順で決める。場・芝ダ、入力特徴量、DL設定、リスク、追加ペナルティ、順位決定規則はM00と共通。

## 実行

このブランチのリポジトリルートから実行する。PR #58は固定コミット `bd42bca63ff72a1f50f4c8b362c1b02f1108a59e` を別worktreeに用意する。現在のリポジトリを先に検索する `python -m` で起動し、補助モジュールだけを `PYTHONPATH` から読み込む。

```bash
git fetch origin refs/pull/58/head
git worktree add --detach ../jibunnyou-pr58 bd42bca63ff72a1f50f4c8b362c1b02f1108a59e

PYTHONPATH=../jibunnyou-pr58 python -m tools_baseline_repro.adapter \
  /path/to/今走レース情報.csv \
  --contributions /path/to/特徴量スコア寄与.csv \
  --output /path/to/new-report-directory \
  --accept-20261129
```

CSVはヘッダー付きUTF-8（BOM可）で、セルの値を表示桁数に丸めずに書き出す。入力列はPR #68の再現CLIと同じで、保存済み `five_block_rank` も必要。`rank` がない場合は `予想順位` を使う。採点時の人気を使うデータでは `--scoring-popularity-column 列名` を指定する。2026-11-29の対象ブックでは省略する。Driveの重みファイルを使う場合は `--weights` で指定し、ロード前に本番設定のファイルSHAと照合する。省略時はGitHub版を使う。

`--contributions` は任意。指定すると `rid_str`・`馬番`・`特徴量` で結合し、保存済みの `正規化後の値` と比較する。今走レース情報に `<特徴量>_pct` 列がある場合も比較できる。

M00の表示score、最終rank、5ブロック順位が全頭一致し、保存済みrankから求めたTOP5・TOP6の馬番集合が全レースで一致すると終了コード0を返す。`--accept-20261129` は対象日のCSVに指定し、18レース・253頭も検証する。照合条件を満たさない場合は照合結果を出力して終了コード1を返す。

## 出力

| ファイル | 内容 |
| --- | --- |
| `horses.csv` | バリアント・レースID・馬番別の表示score、丸め前score、最終rank、M00との差。順位差が正のときは順位が下がったことを示す。 |
| `races.csv` | レースごとのscore・rank変化頭数と差の集計、TOP5・TOP6に加わった馬番と外れた馬番。 |
| `overall.csv` | バリアントごとの全体集計。TOP5・TOP6は構成が変わったレース数と新しく加わった頭数を集計する。 |
| `m00_comparison.csv` | M00の段階別再計算値・保存値・一致判定。5ブロックの合計、正規化後、表示値の差も記録する。 |
| `m00_percentiles.csv` | 馬・特徴量別の再計算百分位、照合元がある場合の保存値と一致判定。 |
| `summary.json` | 受入判定、照合数と差異件数、除外対象、実効重みのSHA-256。 |

```bash
PYTHONPATH=../jibunnyou-pr58 python -m pytest -q tools_baseline_repro/adapter/test_adapter.py
```

通常実行はM00が受入条件を満たした場合に除外バリアントへ進む。不合格時は `m00_comparison.csv`、`m00_percentiles.csv`、`summary.json` を保存して停止する。`--m00-only` を指定すると、合否にかかわらず同じ照合診断だけを書き出す。終了コードはどちらの実行でも受入判定に従う。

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

## 通常版ワークブックの世代照合と特徴量除外（Issue #74）

PR #71 のアダプターを含むチェックアウトから、上記と同じ PR #58 の固定
worktree を `PYTHONPATH` に設定して実行する。Git 履歴に記載した固定コミットが
含まれていることと、Python に `openpyxl` があることが必要。

```bash
PYTHONPATH=../jibunnyou-pr58 python -m tools_baseline_repro.adapter.generations \
  /path/to/20260801_plain.xlsx /path/to/20260829_plain.xlsx \
  --output /path/to/new-batch-directory
```

ファイル名の YYYYMMDD は過去走の抽出基準日。世代の判定には使わない。
各ブックのレースID別明細から、開催日より前の行に限定して Issue #73 の6特徴量を
再計算する。馬場分類修正の直前 `9051a5f` と直後 `2f0295e` の特徴量コードを使う。
保存されている同名特徴量は欠損位置を含めて照合し、その他の採点入力は今走シートから
読み込む。入力列が不足する場合は不足列を記録する。

Git の本番設定が指定する `20260730` と `20260817` の重みをそれぞれファイルと
実効重みの SHA-256 で検証する。特徴量コード、重み、表示5ブロックscoreの
デンス順位と丸め前score等による既存の一意順位を組み合わせ、計8候補を照合する。
5ブロック順位方式は参照列に適用し、legacy 採点の最終rankは既存処理で求める。

保存score・最終rank・5ブロック順位の全頭一致と、買い目シートのTOP5/TOP6の
全レース一致が必要。今走とTARGETの保存score・最終rankも事前に照合する。
買い目にだけ存在するレースは、予想状態が `NO_PREDICTION` で上位馬番が
全て空欄の場合に限り集計対象から外す。採点時人気は Issue #73 と同じく指定しない。

- `batch.json` と日別の `generation.json` に候補ごとの一致状況、欠落列、
  確定可否と除外バリアント数を記録する。
- 採点できた候補では `m00_comparison.csv` と `m00_top.csv` に馬別段階差・
  レース別の保存上位馬番との照合を出力する。
- 完全一致が1候補の日のみ、`exclusions/` にM00を含む116バリアントの
  馬別・レース別・日別集計を出力する。複数一致は `ambiguous`、
  照合に必要なデータが不足する日は `unverifiable`、一致候補がない日は
  `no_match`。全日確定時のみ終了コード0を返す。

### 最終rankの追加候補

通常の8候補を照合し、特徴量・score・TOP5・TOP6・5ブロック順位が一致して
最終rankだけが異なる候補では、再計算した表示scoreの降順デンス順位を追加照合する。
追加候補は `final_rank_mode: dense` として記録し、行別の診断を
`m00_final_rank_dense.csv` に保存する。通常候補の `final_rank_mode` は `unique`。

最終rankの表示方式と買い目の上位馬の選出は別々に照合する。TOP5/TOP6には
既存の採点処理の一意順位を使い、買い目シートの固定頭数の馬番集合と照合する。
デンス順位の候補で116バリアントを実行する場合も、各バリアントの表示scoreから
最終rankを計算し、TOP5/TOP6は同じ一意順位の方式で選出する。
出力の `portfolio_rank` が上位馬の選出に使用した順位を示す。

### M00で2候補が一致した日の実験比較

`--compare-ambiguous` を指定すると、M00で2候補が一致した日も、両候補の
世代条件で各116バリアントを実行する。各候補の集計は別々の `exclusions-*`
ディレクトリに保存する。`experiment_comparison.csv` にはバリアントごとの
表示scoreと最終rankの差異頭数、TOP5・TOP6の構成が異なるレース数を出力する。
`generation.json` の `experiment_comparison.status` が `common` の日は全116件の
比較結果が一致する。`different` の日は候補別の出力を参照する。世代の判定は
どちらの場合も `ambiguous` となる。このオプションでは、世代確定か2候補の実験比較を
全日で完了した場合に終了コード0を返す。

# 確定結果の生成経路

- `etc_py/10_kekka_scraper_20260102.py` の `main` は開催日を入力とし、既存資格情報でEdgeのnetkeibaセッションを作る。モバイル版レース一覧からレースIDを取り、`scrape_one_race` が着順・出馬表をブラウザ、払戻を同じ結果URLへのHTTP取得で読む。着順・払戻・出馬表を列方向に結合して `racedata_results.xlsx` の開催日シートへ保存する。
- `etc_py/11_2_kekka_hanei_payout_260322 copy.py` の `main` は取得済みの `racedata_results.xlsx` の開催日シートと予想Excelを読む。TARGET、買い目、危険馬等へ結果を反映し、`_with_result.xlsx` を保存する。処理はローカルで完結する。確認したこの版には「確定結果_原本」シートを生成するコードがない。
- 11月22日のDrive結果版の「確定結果_原本」は、取得コードが作る着順・払戻・出馬表・レースメタデータの結合列構成と一致した。上流候補は `racedata_results.xlsx` の開催日シート。今回確認した追跡済みソースから、当該シートの転記・追加を実行した本番Pythonファイルと実行版までは特定できなかった。
- 結果取得とExcel反映は別工程。既存の正規運用で取得済みの結果シートはオフライン入力として再利用できる。既存取得処理の稼働状況、運用上の利用可否、同着・返還を含めた網羅性は未確認。接続試験や定期処理の実行は実施していない。PR #69は保留。

JRAでは発売後の出走取消・競走除外の対象券を返還する。競走自体の取りやめや不成立は対象レースについて公式決定を確認する。個々の馬の競走中止は、通常は競走全体の不成立や返還の根拠にならない。[JRA 馬券のルール](https://www.jra.go.jp/kouza/baken/) · [JRA 開催・競走取りやめのFAQ](https://www.jra.go.jp/faq/pop03/1_15.html)

## 第2-A段階で確認した結果マスター

Driveで同名13ファイルを確認し、各実物の日付シートを比較した。最新の収録開催日は2026年11月28日。165日付シートを持つ2本の内容は同じSHA256 `f1244f654604a79bab3b3a3bf605fc7b2173789fc0eba49442e2fa4579071cd9`。いずれも親フォルダ名は `masters`。[Driveコピー1](https://drive.google.com/file/d/1pfr4oZGsAaCTylE09y3Vm7XAOZBUaaZB/view) · [Driveコピー2](https://drive.google.com/file/d/1myMfkd6VeNlE05g0PjkEnc5x2EdlFuiJ/view)

11月14・15・21・22・23・28日は収録され、11月29・30日はこの版にない。Driveコピーのメタデータと収録日から毎開催日の更新成功は確認できない。NAS受入コードが参照する相対位置は `data/master/racedata_results.xlsx`。旧NAS運用資料にある本番ルートは `/volume1/docker/keiba_yosou_2026_nas`。Windows・NASの現在の実ファイル、更新履歴、上記コピーより新しい本番版は未確認。

`python -m tools_issue81.result_master WORKBOOK YYYYMMDD STORE REVISION --acquired-at ISO8601 --source SOURCE` は取得済みマスターの開催日シートから馬別結果と3連複払戻を直接変換する。実物で6日・168レース・2,399頭・168組を比較し、前回受入資料との着順と3連複の双方差は0件。これ以外の159日付シートの全馬・全払戻の網羅性は未検証。結果版Excel生成工程はこの変換に不要。原本の出典とバイトSHAを保存し、3連複組合せ不足等は保留にする。レースの公式返還はこのExcelにある情報から推定で確定せず、取消・除外に基づく導出返還と分ける。

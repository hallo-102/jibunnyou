# 2026年12月の限定診断

管理者のみ。既存稼働版と差分を照合し、未取り込みの稼働変更があれば置換を中止する。
本番や Docker ソケットを新規に公開しない。読取専用の管理者管理スナップショット
/volume1/keiba_nas_agent/morning-20261213 を worker から参照可能にする。
D は 20261206, 20261210, 20261211, 20261212, 20261213 のみ。
各日 06:40:00 以上 09:00:00 未満 JST に限定した次の実記録だけを置く。
1ファイル4 MiB以下、UTF-8、通常ファイル、リンク不可。原本は変更しない。

* data/output/status/SCHEDULED_ATTEMPT_D.json の初回保存版と
  data/output/continuous_improvement/morning_recovery_D.json を同名で配置。
  JSONの at（なければ updated_at, finished_at の順）は実記録のISO日時。
  日時の裏付けがなければ補わない。
* initial_D.log は初回、review_D.log は keiba-review。1行ごとにISO日時と空白。
  例外の継続行は同一イベントであることが記録で分かる場合のみその日時を付す。
  タイムゾーン省略はJST。生ログは交換領域に置かない。
* runtime_D.json は当時の実測 at、task、image_digest、code_sha、deployed_at、
  workspace_mounted、workspace_ro、code_mounted、config_present（真偽値）、
  odds_bytes、xlsx_bytes（OZZU CSVと競走成績Excel）。現時点の値で代用しない。
  設定内容・鍵・認証情報は入れない。未確認項目は省略。未保存ファイルは置かない。

管理者が確認した同一SHAでpollerとworkerのコード及び両設定のagent_commitを揃える。
既存policy.jsonのjob_typesにmorning_evidence、approved_commitsにそのSHA、
artifact_exchange.jobs.morning_evidence に ["morning.json","nas-agent-status.json"] を追加。
既存のrequester_idsと交換先を確認。稼働ジョブがない時に既存手順でAgentだけを再起動。
新規Issueのタイトルは [NAS-JOB] morning_20261213_01、本文は以下のJSONのみ。
SHAと有効期限は実値に置換。既存Issueを編集しない。

    {"schema_version":1,"job_id":"morning_20261213_01","job_type":"morning_evidence","input_id":"jst-dec-v1","raceday":"20261213","scope":"offline","commit_sha":"SHA","expires_at":"ISO8601_WITH_OFFSET"}

管理者が配備先コード直下で実行。SHA、ISSUE、TOKEN_FILE は承認版、当該番号、既存の管理者読取専用トークンファイルの絶対パス。
inspectで依頼全文と依頼者を確認し、出力のrequest_hashをHASHとする。

    python3.11 -m nas_agent inspect --policy-file /volume1/keiba_nas_agent/admin/policy.json --agent-commit "$SHA" --issue "$ISSUE" --token-file "$TOKEN_FILE"
    python3.11 -m nas_agent approve --policy-file /volume1/keiba_nas_agent/admin/policy.json --agent-commit "$SHA" --issue "$ISSUE" --token-file "$TOKEN_FILE" --expected-hash "$HASH"

results/morning_20261213_01--succeeded/ で sha256sum -c SHA256SUMS。
成功は少なくとも1件の日時付き記録またはログ信号を抽出した意味に限る。
exit_contextは最初の該当終了の前後各3件の許可済み信号。例外は既知の型のみ。
欠落、未対応書式、無日時行、期間外の配備時刻は原因判断に使わない。
